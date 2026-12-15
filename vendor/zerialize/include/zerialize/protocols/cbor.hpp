// CBOR protocol implemented directly against RFC 8949 (reader and writer)
#pragma once

#include <bit>
#include <cstdint>
#include <cstddef>
#include <string>
#include <string_view>
#include <vector>
#include <span>
#include <memory>
#include <stdexcept>
#include <sstream>
#include <cstring>
#include <limits>
#include <cmath>

#include <zerialize/zbuffer.hpp>
#include <zerialize/errors.hpp>
#include <zerialize/limits.hpp>

namespace zerialize {
namespace cborjc {

// ========================== Writer (Serializer) ===============================
// Direct byte-level CBOR encoder producing definite-length major types only.
// pg_zerialize's own encoder avoids depending on an external library (mirrors
// msgpack.hpp's hand-rolled writer for the same reason).

class RootSerializer {
    std::vector<uint8_t> out_;
    bool wrote_root_ = false;

public:
    void put(uint8_t b) { out_.push_back(b); }
    void put(const uint8_t* data, std::size_t len) { out_.insert(out_.end(), data, data + len); }
    void mark_wrote_root() { wrote_root_ = true; }

    ZBuffer finish() {
        if (!wrote_root_) {
            out_.push_back(0xf6); // null
            wrote_root_ = true;
        }
        return ZBuffer(std::move(out_));
    }
};

class Serializer {
    RootSerializer* r;

    static void store_be16(uint8_t* out, uint16_t value) {
        out[0] = static_cast<uint8_t>(value >> 8);
        out[1] = static_cast<uint8_t>(value);
    }
    static void store_be32(uint8_t* out, uint32_t value) {
        out[0] = static_cast<uint8_t>(value >> 24);
        out[1] = static_cast<uint8_t>(value >> 16);
        out[2] = static_cast<uint8_t>(value >> 8);
        out[3] = static_cast<uint8_t>(value);
    }
    static void store_be64(uint8_t* out, uint64_t value) {
        store_be32(out, static_cast<uint32_t>(value >> 32));
        store_be32(out + 4, static_cast<uint32_t>(value));
    }

    // Writes a major-type/length header per RFC 8949 3.1 (definite-length form).
    void write_head(uint8_t major, std::uint64_t n) {
        const uint8_t m = static_cast<uint8_t>(major << 5);
        if (n < 24) {
            r->put(static_cast<uint8_t>(m | n));
        } else if (n <= 0xFF) {
            r->put(static_cast<uint8_t>(m | 24));
            r->put(static_cast<uint8_t>(n));
        } else if (n <= 0xFFFF) {
            r->put(static_cast<uint8_t>(m | 25));
            uint8_t buf[2]; store_be16(buf, static_cast<uint16_t>(n)); r->put(buf, 2);
        } else if (n <= 0xFFFFFFFFULL) {
            r->put(static_cast<uint8_t>(m | 26));
            uint8_t buf[4]; store_be32(buf, static_cast<uint32_t>(n)); r->put(buf, 4);
        } else {
            r->put(static_cast<uint8_t>(m | 27));
            uint8_t buf[8]; store_be64(buf, n); r->put(buf, 8);
        }
    }

public:
    explicit Serializer(RootSerializer& rs) : r(&rs) {}

    // primitives
    void null()          { r->put(0xf6); r->mark_wrote_root(); }
    void boolean(bool v) { r->put(v ? 0xf5 : 0xf4); r->mark_wrote_root(); }
    void int64(std::int64_t v) {
        // RFC 8949 3.1: major type 1 encodes -1-n, computed as -(v+1) so
        // v == INT64_MIN (where -v would overflow) stays in range.
        if (v >= 0) write_head(0, static_cast<std::uint64_t>(v));
        else        write_head(1, static_cast<std::uint64_t>(-(v + 1)));
        r->mark_wrote_root();
    }
    void uint64(std::uint64_t v) { write_head(0, v); r->mark_wrote_root(); }
    void double_(double v) {
        r->put(0xfb);
        uint8_t buf[8]; store_be64(buf, std::bit_cast<std::uint64_t>(v)); r->put(buf, 8);
        r->mark_wrote_root();
    }
    void string(std::string_view sv) {
        write_head(3, sv.size());
        r->put(reinterpret_cast<const uint8_t*>(sv.data()), sv.size());
        r->mark_wrote_root();
    }
    void binary(std::span<const std::byte> b) {
        write_head(2, b.size());
        r->put(reinterpret_cast<const uint8_t*>(b.data()), b.size());
        r->mark_wrote_root();
    }

    // containers (definite-length only)
    void begin_array(std::size_t n) { write_head(4, n); r->mark_wrote_root(); }
    void end_array()                { /* no-op: length was written up front */ }
    void begin_map(std::size_t n)   { write_head(5, n); r->mark_wrote_root(); }
    void end_map()                  { /* no-op: length was written up front */ }
    void key(std::string_view k)    { string(k); }
};

// ========================== Reader (Deserializer) =============================

class CborDeserializer {
    std::span<const uint8_t> buf_{};
    std::vector<uint8_t> owned_; // if non-empty, buf_ points into this
    std::size_t pos_ = 0; // start of this view's value

    static void ensure(bool cond, const char* msg) {
        if (!cond) throw DeserializationError(msg);
    }

    static uint64_t get_be(const uint8_t* p, std::size_t n) {
        uint64_t v = 0;
        for (std::size_t i = 0; i < n; ++i) v = (v << 8) | p[i];
        return v;
    }

    struct Head {
        uint8_t major;
        uint8_t addl;
        uint64_t val;   // length/value for definite forms
        std::size_t hlen; // header length in bytes
        bool indefinite;
    };

    // True when n more bytes exist at offset q. Written so that neither
    // q + n nor the comparison can wrap, whatever 64-bit n the input claims.
    static bool avail(std::span<const uint8_t> b, std::size_t q, uint64_t n) {
        return q <= b.size() && n <= uint64_t(b.size() - q);
    }

    static Head read_head(std::span<const uint8_t> b, std::size_t p) {
        ensure(p < b.size(), "CBOR: truncated");
        uint8_t byte = b[p];
        Head h{}; h.major = byte >> 5; h.addl = byte & 0x1F; h.indefinite = false; h.hlen = 1; h.val = 0;
        if (h.major == 7) {
            // simple/float encoding: header is 1 byte for floats; body size depends on addl.
            // The payload bytes must be validated here (not just at read time in asDouble/
            // asFloat), otherwise a truncated float marker with no payload lets those
            // accessors read past the end of the buffer.
            if (h.addl == 25) { ensure(avail(b, p, 3), "CBOR: truncated f16"); h.val = 2; }       // half (2 bytes)
            else if (h.addl == 26) { ensure(avail(b, p, 5), "CBOR: truncated f32"); h.val = 4; }  // float32
            else if (h.addl == 27) { ensure(avail(b, p, 9), "CBOR: truncated f64"); h.val = 8; }  // float64
            else if (h.addl == 24) {                   // simple value (next 1 byte)
                ensure(avail(b, p, 2), "CBOR: truncated simple(24)");
                h.hlen = 2; h.val = 0;
            } else if (h.addl == 31) {
                h.indefinite = true;                   // "break" (or a stray one)
            } else if (h.addl >= 28) {
                throw DeserializationError("CBOR: reserved additional info");
            } else {
                // null/true/false/simple (no body)
                h.val = 0;
            }
            return h;
        }
        if (h.addl < 24) { h.val = h.addl; }
        else if (h.addl == 24) { ensure(avail(b, p, 2), "CBOR: truncated u8"); h.val = b[p+1]; h.hlen = 2; }
        else if (h.addl == 25) { ensure(avail(b, p, 3), "CBOR: truncated u16"); h.val = get_be(&b[p+1],2); h.hlen = 3; }
        else if (h.addl == 26) { ensure(avail(b, p, 5), "CBOR: truncated u32"); h.val = get_be(&b[p+1],4); h.hlen = 5; }
        else if (h.addl == 27) { ensure(avail(b, p, 9), "CBOR: truncated u64"); h.val = get_be(&b[p+1],8); h.hlen = 9; }
        else if (h.addl == 31) {
            // Indefinite length exists only for strings, arrays and maps.
            ensure(h.major >= 2 && h.major <= 5, "CBOR: indefinite length on a non-container");
            h.indefinite = true;
        }
        else { throw DeserializationError("CBOR: reserved additional info"); }
        return h;
    }

    // Offset one past the value starting at p. `depth` is that value's
    // nesting level; containers and tags past kMaxDepth throw.
    static std::size_t skip(std::span<const uint8_t> b, std::size_t p, std::size_t depth = 0) {
        auto h = read_head(b, p);
        std::size_t q = p + h.hlen;
        switch (h.major) {
            case 0: // uint
            case 1: // negint
                return q;
            case 2: // bstr
            case 3: // tstr
                if (!h.indefinite) {
                    ensure(avail(b, q, h.val), "CBOR: truncated string");
                    return q + static_cast<std::size_t>(h.val);
                }
                // definite-length chunks of the same major type, terminated by 0xFF
                for (;;) {
                    ensure(q < b.size(), "CBOR: truncated indef str");
                    if (b[q] == 0xFF) return q + 1;
                    auto ch = read_head(b, q);
                    ensure(ch.major == h.major, "CBOR: wrong chunk type");
                    ensure(!ch.indefinite, "CBOR: nested indef chunks not allowed");
                    q += ch.hlen;
                    ensure(avail(b, q, ch.val), "CBOR: truncated string chunk");
                    q += static_cast<std::size_t>(ch.val);
                }
            case 4: // array
            case 5: { // map
                check_depth(depth);
                const int per_entry = (h.major == 5) ? 2 : 1;
                if (!h.indefinite) {
                    for (uint64_t i = 0; i < h.val; ++i)
                        for (int k = 0; k < per_entry; ++k) q = skip(b, q, depth + 1);
                    return q;
                }
                for (;;) {
                    ensure(q < b.size(), "CBOR: truncated indef container");
                    if (b[q] == 0xFF) return q + 1;
                    for (int k = 0; k < per_entry; ++k) q = skip(b, q, depth + 1);
                }
            }
            case 6: // tag: skip the tagged value (tags can chain, so they count as depth)
                check_depth(depth);
                return skip(b, q, depth + 1);
            case 7: // floats/simple
                ensure(!h.indefinite, "CBOR: unexpected break");
                return q + static_cast<std::size_t>(h.val);   // read_head validated the payload
            default:
                throw DeserializationError("CBOR: unknown major");
        }
    }

    Head read_head(std::size_t p) const { return read_head(buf_, p); }
    std::size_t skip(std::size_t p) const { return skip(buf_, p); }

    // Shared by KeysView/EntriesView/ElementsView: walks the entries of the
    // array or map whose header is at `start`. For an indefinite-length
    // container the cursor steps over the terminating 0xFF as soon as it
    // reaches it, so "done" is a state of its own and the walk always ends
    // (a cursor left on the break byte never compared equal to end()).
    struct Cursor {
        std::span<const uint8_t> buf{};
        std::size_t q = 0;          // next entry (meaningless once done)
        uint64_t remaining = 0;     // definite: entries left
        bool indefinite = false;
        bool done = true;

        static Cursor at(std::span<const uint8_t> b, std::size_t start) {
            auto h = read_head(b, start);
            Cursor c;
            c.buf = b;
            c.q = start + h.hlen;
            c.indefinite = h.indefinite;
            c.remaining = h.indefinite ? 0 : h.val;
            c.done = false;
            c.settle();
            return c;
        }
        void settle() {
            if (indefinite) {
                ensure(q < buf.size(), "CBOR: truncated indef container");
                if (buf[q] == 0xFF) done = true;
            } else if (remaining == 0) {
                done = true;
            }
        }
        // per_entry: 1 for array elements, 2 for map key + value.
        void advance(int per_entry) {
            if (done) return;
            for (int k = 0; k < per_entry; ++k) q = skip(buf, q);
            if (!indefinite) --remaining;
            settle();
        }
        friend bool operator==(const Cursor& a, const Cursor& b) {
            if (a.done || b.done) return a.done == b.done;
            return a.q == b.q;
        }
    };

    Head head() const { return read_head(pos_); }

    static double decode_f16(uint16_t h) {
        // Simple IEEE754 half to double conversion
        uint16_t sign = (h >> 15) & 1;
        uint16_t exp  = (h >> 10) & 0x1F;
        uint16_t frac = h & 0x3FF;
        if (exp == 0) {
            if (frac == 0) return sign ? -0.0 : 0.0;
            return (sign?-1:1) * std::ldexp(static_cast<double>(frac), -24);
        } else if (exp == 31) {
            return frac ? std::numeric_limits<double>::quiet_NaN() : (sign ? -INFINITY : INFINITY);
        }
        double mant = 1.0 + static_cast<double>(frac) / 1024.0;
        int e = static_cast<int>(exp) - 15;
        double val = std::ldexp(mant, e);
        return sign ? -val : val;
    }

public:
    // ---- ctors ----
    CborDeserializer() = default;
    explicit CborDeserializer(std::span<const uint8_t> bytes) : buf_(bytes), pos_(0) {}
    explicit CborDeserializer(const std::vector<uint8_t>& buf)
        : owned_(buf.begin(), buf.end())
        , pos_(0)
    {
        buf_ = std::span<const uint8_t>(owned_.data(), owned_.size());
    }
    explicit CborDeserializer(std::vector<uint8_t>&& buf)
        : owned_(std::move(buf))
        , pos_(0)
    {
        buf_ = std::span<const uint8_t>(owned_.data(), owned_.size());
    }
    explicit CborDeserializer(const uint8_t* data, std::size_t n) : CborDeserializer(std::span<const uint8_t>(data, n)) {}
    explicit CborDeserializer(const std::byte* data, std::size_t n) : CborDeserializer(reinterpret_cast<const uint8_t*>(data), n) {}

    // view ctor
    CborDeserializer(std::span<const uint8_t> buf, std::size_t start) : buf_(buf), pos_(start) {}

    // ---- predicates ----
    bool isNull()   const { auto h = head(); return h.major==7 && h.addl==22; }
    bool isBool()   const { auto h = head(); return h.major==7 && (h.addl==20 || h.addl==21); }
    bool isInt()    const { auto h = head(); return h.major==0 || h.major==1; }
    bool isUInt()   const { auto h = head(); return h.major==0; }
    bool isFloat()  const { auto h = head(); return h.major==7 && (h.addl==25 || h.addl==26 || h.addl==27); }
    bool isString() const { auto h = head(); return h.major==3; }
    bool isBlob()   const { auto h = head(); return h.major==2; }
    bool isMap()    const { auto h = head(); return h.major==5; }
    bool isArray()  const { auto h = head(); return h.major==4; }

    // ---- scalars ----
    int8_t   asInt8()   const { auto v = asInt64();  if (v < INT8_MIN  || v > INT8_MAX)  throw DeserializationError("int8 out of range");  return (int8_t)v; }
    int16_t  asInt16()  const { auto v = asInt64();  if (v < INT16_MIN || v > INT16_MAX) throw DeserializationError("int16 out of range"); return (int16_t)v; }
    int32_t  asInt32()  const { auto v = asInt64();  if (v < INT32_MIN || v > INT32_MAX) throw DeserializationError("int32 out of range"); return (int32_t)v; }
    int64_t  asInt64()  const {
        auto h = head();
        ensure(h.major==0 || h.major==1, "CBOR: not an integer");
        if (h.major==0) return static_cast<int64_t>(h.val);
        // negative: -1 - n
        if (h.val > uint64_t(INT64_MAX)) throw DeserializationError("int64 underflow");
        long long x = -1 - static_cast<long long>(h.val);
        return static_cast<int64_t>(x);
    }

    uint8_t  asUInt8()  const { auto v = asUInt64(); if (v > UINT8_MAX)  throw DeserializationError("uint8 out of range");  return (uint8_t)v; }
    uint16_t asUInt16() const { auto v = asUInt64(); if (v > UINT16_MAX) throw DeserializationError("uint16 out of range"); return (uint16_t)v; }
    uint32_t asUInt32() const { auto v = asUInt64(); if (v > UINT32_MAX) throw DeserializationError("uint32 out of range"); return (uint32_t)v; }
    uint64_t asUInt64() const { auto h = head(); ensure(h.major==0, "CBOR: not an unsigned integer"); return h.val; }

    float    asFloat()  const { return static_cast<float>(asDouble()); }
    double   asDouble() const {
        auto h = head(); ensure(isFloat(), "CBOR: not a float");
        std::size_t q = pos_ + h.hlen;
        if (h.addl == 25) { uint16_t v = (uint16_t)((buf_[q] << 8) | buf_[q+1]); return decode_f16(v); }
        if (h.addl == 26) { uint32_t v = (uint32_t)get_be((buf_.data() + q),4); float f; std::memcpy(&f,&v,4); return static_cast<double>(f); }
        uint64_t v = get_be((buf_.data() + q),8); double d; std::memcpy(&d,&v,8); return d;
    }
    bool     asBool()   const { auto h = head(); ensure(h.major==7 && (h.addl==20 || h.addl==21), "CBOR: not a bool"); return h.addl==21; }

    std::string      asString() const {
        auto h = head(); ensure(h.major==3, "CBOR: not a string");
        std::size_t q = pos_ + h.hlen;
        if (!h.indefinite) {
            ensure(avail(buf_, q, h.val), "CBOR: truncated string");
            return std::string(reinterpret_cast<const char*>((buf_.data() + q)), static_cast<std::size_t>(h.val));
        } else {
            std::string out;
            for (;;) {
                ensure(q < buf_.size(), "CBOR: truncated indef tstr");
                if (buf_[q] == 0xFF) break;
                auto ch = read_head(q); ensure(ch.major==3 && !ch.indefinite, "CBOR: bad tstr chunk");
                q += ch.hlen; ensure(avail(buf_, q, ch.val), "CBOR: trunc");
                out.append(reinterpret_cast<const char*>((buf_.data() + q)), static_cast<std::size_t>(ch.val));
                q += ch.val;
            }
            return out;
        }
    }
    std::string_view asStringView() const {
        auto h = head(); ensure(h.major==3, "CBOR: not a string");
        ensure(!h.indefinite, "CBOR: string is indefinite; use asString()");
        std::size_t q = pos_ + h.hlen; ensure(avail(buf_, q, h.val), "CBOR: trunc tstr");
        return std::string_view(reinterpret_cast<const char*>((buf_.data() + q)), static_cast<std::size_t>(h.val));
    }

    std::span<const std::byte> asBlob() const {
        auto h = head(); ensure(h.major==2, "CBOR: not a byte string");
        ensure(!h.indefinite, "CBOR: chunked byte string; fetch via asBlobVec()");
        std::size_t q = pos_ + h.hlen; ensure(avail(buf_, q, h.val), "CBOR: trunc bstr");
        auto* p = reinterpret_cast<const std::byte*>((buf_.data() + q));
        return { p, static_cast<std::size_t>(h.val) };
    }
    std::vector<std::byte> asBlobVec() const {
        auto h = head(); ensure(h.major==2, "CBOR: not a byte string");
        std::size_t q = pos_ + h.hlen;
        std::vector<std::byte> out;
        if (!h.indefinite) {
            ensure(avail(buf_, q, h.val), "CBOR: trunc bstr");
            auto* p = reinterpret_cast<const std::byte*>((buf_.data() + q));
            out.insert(out.end(), p, p + h.val);
        } else {
            for (;;) {
                ensure(q < buf_.size(), "CBOR: trunc indef bstr");
                if (buf_[q] == 0xFF) break;
                auto ch = read_head(q); ensure(ch.major==2 && !ch.indefinite, "CBOR: bad bstr chunk");
                q += ch.hlen; ensure(avail(buf_, q, ch.val), "CBOR: trunc chunk");
                auto* p = reinterpret_cast<const std::byte*>((buf_.data() + q));
                out.insert(out.end(), p, p + ch.val);
                q += ch.val;
            }
        }
        return out;
    }

    // ---- map interface ----
    bool contains(std::string_view key) const {
        if (head().major != 5) return false;
        std::string scratch;
        for (auto c = Cursor::at(buf_, pos_); !c.done; c.advance(2)) {
            if (key_at(buf_, c.q, scratch) == key) return true;
        }
        return false;
    }

    // Map key, or the key's text materialized into `scratch` when it is a
    // chunked (indefinite-length) string.
    static std::string_view key_at(std::span<const uint8_t> b, std::size_t q, std::string& scratch) {
        auto kh = read_head(b, q);
        if (kh.major==3 && !kh.indefinite) {
            ensure(avail(b, q + kh.hlen, kh.val), "CBOR: truncated map key");
            return std::string_view(reinterpret_cast<const char*>((b.data() + q + kh.hlen)), (std::size_t)kh.val);
        }
        scratch = CborDeserializer(b, q).asString();
        return std::string_view(scratch);
    }

    struct KeysView {
        std::span<const uint8_t> buf;
        std::size_t start; // pos at start of map head
        struct iterator {
            Cursor c{};
            mutable std::string scratch;

            using iterator_category = std::forward_iterator_tag;
            using iterator_concept  = std::forward_iterator_tag;
            using value_type        = std::string_view;
            using difference_type   = std::ptrdiff_t;
            using reference         = std::string_view;

            reference operator*() const {
                ensure(!c.done, "CBOR: map iterator past the end");
                return key_at(c.buf, c.q, scratch);
            }
            iterator& operator++() { c.advance(2); return *this; }
            iterator operator++(int) { auto t=*this; ++(*this); return t; }
            friend bool operator==(const iterator& a, const iterator& b){ return a.c == b.c; }
        };

        iterator begin() const { iterator it; it.c = Cursor::at(buf, start); return it; }
        iterator end()   const { return iterator{}; }
    };

    KeysView mapKeys() const { auto h=head(); ensure(h.major==5, "CBOR: not a map"); return KeysView{ buf_, pos_ }; }

    // Like KeysView, but each dereference also hands back the value at that
    // same position -- avoids the O(n) re-scan-from-start that operator[]
    // does when a caller wants (key, value) for every entry (walking the
    // whole map via mapKeys()+operator[] is O(n^2); this is O(n)). Defined
    // out-of-line below: Entry holds a CborDeserializer by value, which
    // needs the class to be complete first.
    struct EntriesView;
    EntriesView mapEntries() const;

    CborDeserializer operator[](std::string_view key) const {
        ensure(head().major==5, "CBOR: not a map");
        std::string scratch;
        for (auto c = Cursor::at(buf_, pos_); !c.done; c.advance(2)) {
            if (key_at(buf_, c.q, scratch) == key) return CborDeserializer(buf_, skip(c.q));
        }
        throw DeserializationError("CBOR: key not found: " + std::string(key));
    }

    // ---- array interface ----
    std::size_t arraySize() const {
        auto h = head(); ensure(h.major==4, "CBOR: not an array");
        if (!h.indefinite) return static_cast<std::size_t>(h.val);
        std::size_t n = 0;
        for (auto c = Cursor::at(buf_, pos_); !c.done; c.advance(1)) ++n;
        return n;
    }
    CborDeserializer operator[](std::size_t idx) const {
        ensure(head().major==4, "CBOR: not an array");
        std::size_t i = 0;
        for (auto c = Cursor::at(buf_, pos_); !c.done; c.advance(1), ++i) {
            if (i == idx) return CborDeserializer(buf_, c.q);
        }
        throw DeserializationError("CBOR: index OOB");
    }

    // Sequential single-pass array walk -- avoids the O(n) re-scan-from-
    // start that operator[](idx) does when a caller wants every element
    // (walking the whole array via arraySize()+operator[] is O(n^2); this
    // is O(n)). Defined out-of-line below: iterator::operator*() returns a
    // CborDeserializer by value, which needs the class to be complete first.
    struct ElementsView;
    ElementsView elements() const;

    // ---- debug ----
    std::string to_string() const {
        std::ostringstream os; dump_rec(os, pos_, 0); return os.str();
    }
private:
    static void indent(std::ostringstream& os, int n){ for(int i=0;i<n;++i) os.put(' ');}    
    const char* type_code(std::size_t p) const {
        auto h = read_head(p);
        switch (h.major){
            case 0: return "uint"; case 1: return "int"; case 2: return "blob"; case 3: return "str"; case 4: return "arr"; case 5: return "map";
            case 7: if (h.addl==20||h.addl==21) return "bool"; if(h.addl==22) return "null"; if(h.addl==25||h.addl==26||h.addl==27) return "float"; return "any";
            default: return "any";
        }
    }
    void dump_rec(std::ostringstream& os, std::size_t p, int pad) const {
        check_depth(static_cast<std::size_t>(pad / 2));
        CborDeserializer v(buf_, p);
        auto h = read_head(p); auto t = type_code(p);
        if (h.major==0) { os << t << '|' << h.val; }
        else if (h.major==1) { os << t << '|'; if (h.val > uint64_t(INT64_MAX)) os << "-1-" << h.val; else os << -1 - (long long)h.val; }
        else if (h.major==7 && (h.addl==25||h.addl==26||h.addl==27)) { os << t << '|' << v.asDouble(); }
        else if (h.major==7 && (h.addl==20||h.addl==21)) { os << t << "| " << (h.addl==21?"true":"false"); }
        else if (h.major==7 && h.addl==22) { os << t << "|null"; }
        else if (h.major==3) { os << t << "|\"" << v.asString() << '"'; }
        else if (h.major==2) { os << t << "[size=" << v.asBlobVec().size() << "]"; }
        else if (h.major==4) {
            os << t << " [\n"; bool first = true;
            for (auto c = Cursor::at(buf_, p); !c.done; c.advance(1)) {
                if (!first) { os << ",\n"; } first = false;
                indent(os, pad+2); dump_rec(os, c.q, pad+2);
            }
            os << "\n"; indent(os, pad); os << ']';
        } else if (h.major==5) {
            os << t << " {\n"; bool first = true; std::string scratch;
            for (auto c = Cursor::at(buf_, p); !c.done; c.advance(2)) {
                if (!first) { os << ",\n"; } first = false;
                indent(os, pad+2); os << '"' << key_at(buf_, c.q, scratch) << "\": ";
                dump_rec(os, skip(c.q), pad+2);
            }
            os << "\n"; indent(os, pad); os << '}';
        } else {
            os << t;
        }
    }
};

struct CborDeserializer::EntriesView {
    std::span<const uint8_t> buf;
    std::size_t start; // pos at start of map head

    struct Entry { std::string_view key; CborDeserializer value; };

    struct iterator {
        Cursor c{};
        mutable std::string scratch;

        using iterator_category = std::forward_iterator_tag;
        using iterator_concept  = std::forward_iterator_tag;
        using value_type        = Entry;
        using difference_type   = std::ptrdiff_t;
        using reference         = Entry;

        reference operator*() const {
            ensure(!c.done, "CBOR: map iterator past the end");
            std::string_view key = key_at(c.buf, c.q, scratch);
            return Entry{ key, CborDeserializer(c.buf, skip(c.buf, c.q)) };
        }
        iterator& operator++() { c.advance(2); return *this; }
        iterator operator++(int) { auto t=*this; ++(*this); return t; }
        friend bool operator==(const iterator& a, const iterator& b) { return a.c == b.c; }
    };

    iterator begin() const { iterator it; it.c = Cursor::at(buf, start); return it; }
    iterator end()   const { return iterator{}; }
};

inline CborDeserializer::EntriesView CborDeserializer::mapEntries() const {
    auto h = head(); ensure(h.major==5, "CBOR: not a map");
    return EntriesView{ buf_, pos_ };
}

struct CborDeserializer::ElementsView {
    std::span<const uint8_t> buf;
    std::size_t start; // pos at start of array head

    struct iterator {
        Cursor c{};

        using iterator_category = std::forward_iterator_tag;
        using iterator_concept  = std::forward_iterator_tag;
        using value_type        = CborDeserializer;
        using difference_type   = std::ptrdiff_t;
        using reference         = CborDeserializer;

        reference operator*() const {
            ensure(!c.done, "CBOR: array iterator past the end");
            return CborDeserializer(c.buf, c.q);
        }
        iterator& operator++() { c.advance(1); return *this; }
        iterator operator++(int) { auto t=*this; ++(*this); return t; }
        friend bool operator==(const iterator& a, const iterator& b) { return a.c == b.c; }
    };

    iterator begin() const { iterator it; it.c = Cursor::at(buf, start); return it; }
    iterator end()   const { return iterator{}; }
};

inline CborDeserializer::ElementsView CborDeserializer::elements() const {
    auto h = head(); ensure(h.major==4, "CBOR: not an array");
    return ElementsView{ buf_, pos_ };
}

} // namespace cborjc

struct CBOR {
    static inline constexpr const char* Name = "CBOR";
    using Deserializer   = cborjc::CborDeserializer;
    using RootSerializer = cborjc::RootSerializer;
    using Serializer     = cborjc::Serializer;
};

} // namespace zerialize
