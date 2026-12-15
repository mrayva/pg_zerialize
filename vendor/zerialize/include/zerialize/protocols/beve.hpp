#pragma once
//
// BEVE protocol adapter.
//
// The *reader* wraps glaze's lazy BEVE view (glz::lazy_beve_document /
// glz::lazy_beve_view, see <glaze/beve/lazy.hpp>): a non-owning,
// bounds-checked, zero-copy walk over raw BEVE bytes. We adapt its API to
// zerialize's Reader concept rather than re-deriving BEVE's tag-byte
// parsing by hand.
//
// The *writer* is a small hand-rolled byte-appender with no glaze
// dependency: BEVE containers are length-prefixed with the count already
// known up front (zerialize's begin_array(n)/begin_map(n) already supply
// it), so a single streaming pass is all that's needed -- the same shape
// as protocols/msgpack.hpp's writer. glaze's own write path is
// reflection/trait-driven (glz::write_beve<T>) and has no equivalent
// low-level streaming entry point; building a glz::generic tree from our
// Writer calls and serializing it once would also silently change the
// wire encoding (glaze never picks BEVE's "typed array" optimization for
// a heterogeneous glz::generic tree, only for statically-typed
// containers), which would break round-tripping through our own
// isBlob()/asBlob(). Hand-writing the bytes directly avoids that
// mismatch and keeps the encoding under our control.
//
// See BEVE.md for the wire format and known v1 limitations.

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstddef>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <glaze/beve/lazy.hpp>

#include <zerialize/zbuffer.hpp>
#include <zerialize/errors.hpp>
#include <zerialize/raw_copy.hpp>

namespace zerialize {

// ===== Deserializer (adapts glz::lazy_beve_document / lazy_beve_view) ========
class BeveDeserializer {
public:
    static constexpr auto kOpts = glz::opts{};
    using Doc  = glz::lazy_beve_document<kOpts>;
    using View = glz::lazy_beve_view<kOpts>;
    using Iter = glz::lazy_beve_iterator<kOpts>;

private:
    // A node pulled out of a *typed* array (operator[](idx) on a typed-array
    // parent) has no tag byte of its own -- that's the point of "typed": the
    // element kind lives once on the array's header, not repeated per
    // element. glz's own is_number()/is_string()/etc. peek the node's first
    // byte directly and are only meaningful for self-tagged nodes, so such
    // elements would be misclassified by peeking. When synth_ != None, our
    // isX() predicates below trust it instead of touching view_'s bytes.
    enum class SynthKind { None, Float, Signed, Unsigned, StringElem };

    // Keeps the raw bytes alive; glz::lazy_beve_view stores pointers
    // directly into this buffer.
    std::shared_ptr<const std::vector<uint8_t>> owned_bytes_;
    // glz::lazy_beve_view also stores a raw pointer *back* to its parent
    // glz::lazy_beve_document, so that document must never move or be
    // destroyed while any view referencing it is alive. A shared_ptr gives
    // every subview (returned by value from operator[]) a stable heap
    // address to point at, kept alive by refcount regardless of how many
    // BeveDeserializer copies exist.
    std::shared_ptr<Doc> doc_;
    View view_{};
    SynthKind synth_ = SynthKind::None;
    // Text of a typed-string-array element (synth_ == StringElem). Decoded
    // by zerialize itself rather than through a glaze view: see
    // TypedStrings below.
    std::string_view synth_str_{};

    struct ElemInfo {
        bool numeric = false;
        bool isString = false;
        bool isBool = false;
        std::uint8_t cat = 0;      // 0 float, 1 signed, 2 unsigned (numeric only)
        std::uint8_t widthIdx = 0; // 0..3 -> 1,2,4,8 bytes (numeric only)
    };

    // Peek *this* node's own header to learn what kind its typed-array
    // elements are. Only meaningful when view_.is_typed_array() and this
    // node itself is self-tagged (synth_ == None).
    ElemInfo elementInfo() const {
        ElemInfo info;
        const std::uint8_t t = std::uint8_t(*view_.data());
        const std::uint8_t elemType = (t >> 3) & 0b11;
        if (elemType < 3) {
            info.numeric = true;
            info.cat = elemType;
            info.widthIdx = t >> 5;
        } else if ((t >> 5) & 1) {
            info.isString = true;
        } else {
            info.isBool = true;
        }
        return info;
    }

    static SynthKind synthKindFor(const ElemInfo& info) {
        if (info.numeric) {
            switch (info.cat) {
                case 0: return SynthKind::Float;
                case 1: return SynthKind::Signed;
                default: return SynthKind::Unsigned;
            }
        }
        if (info.isString) return SynthKind::StringElem;
        // Packed boolean typed arrays aren't randomly indexable (glaze's own
        // lazy operator[] refuses them too -- see BEVE.md); operator[](idx)
        // below throws before this would matter.
        return SynthKind::None;
    }

    bool isNumberNode() const {
        return synth_ == SynthKind::Float || synth_ == SynthKind::Signed || synth_ == SynthKind::Unsigned ||
               (synth_ == SynthKind::None && view_.is_number());
    }

    SynthKind numberKind() const {
        if (synth_ != SynthKind::None) return synth_;
        const std::uint8_t t = std::uint8_t(*view_.data());
        const std::uint8_t cat = (t >> 3) & 0b11;
        return cat == 0 ? SynthKind::Float : (cat == 1 ? SynthKind::Signed : SynthKind::Unsigned);
    }

    // Validates a view returned by indexing/lookup before trusting it.
    // glz::lazy_beve_view::operator[](size_t) on a *generic* array does not
    // itself verify that the resulting element's start position is within
    // the buffer when the array's declared element count exceeds what's
    // actually present -- has_error() stays false, and the returned view's
    // data() can point at-or-past the end of the buffer (confirmed against
    // glaze v8.0.0 with ASan: dereferencing such a view is a heap-buffer-
    // overflow). Since BEVE input may be untrusted, close that gap here
    // rather than trusting has_error() alone. This only checks that the
    // element *starts* in bounds; get<T>() below independently bounds-checks
    // that a scalar's full declared width fits before the buffer end.
    static void checkChild(const View& v, const char* what) {
        if (v.has_error()) throw DeserializationError(std::string("beve: ") + what);
        if (!v.data() || v.data() >= v.beve_end()) {
            throw DeserializationError(std::string("beve: ") + what + " (corrupt or truncated data)");
        }
    }

    template <class T, class From>
    static T rangeCast(From v) {
        if (v < static_cast<From>(std::numeric_limits<T>::min()) ||
            v > static_cast<From>(std::numeric_limits<T>::max())) {
            throw DeserializationError("beve: value out of range for target type");
        }
        return static_cast<T>(v);
    }

    void initFromBytes(std::vector<uint8_t> bytes) {
        auto owned = std::make_shared<std::vector<uint8_t>>(std::move(bytes));
        auto parsed = glz::lazy_beve<kOpts>(std::span<const uint8_t>(*owned));
        if (!parsed) throw DeserializationError("beve: failed to parse document");
        owned_bytes_ = std::move(owned);
        doc_ = std::make_shared<Doc>(std::move(*parsed));
        view_ = doc_->root();
    }

    // Subview ctor: shares doc_/owned_bytes_ with the parent document.
    BeveDeserializer(std::shared_ptr<const std::vector<uint8_t>> owned,
                      std::shared_ptr<Doc> doc,
                      View v,
                      SynthKind synth)
        : owned_bytes_(std::move(owned)), doc_(std::move(doc)), view_(v), synth_(synth) {}

    // Typed-string-array element.
    BeveDeserializer(std::shared_ptr<const std::vector<uint8_t>> owned,
                      std::shared_ptr<Doc> doc,
                      View parent,
                      std::string_view text)
        : owned_bytes_(std::move(owned)), doc_(std::move(doc)), view_(parent),
          synth_(SynthKind::StringElem), synth_str_(text) {}

    // Sequential, bounds-checked reader for the elements of a typed string
    // array ([header][count][len][bytes][len][bytes]...). glaze's own
    // lazy operator[](i) rescans from the first element on every call
    // (O(n^2) to read them all), and its compressed-int decoder returns
    // "0, consumed 0 bytes" for a length cut off by the end of the buffer,
    // so a truncated array makes that rescan loop in place up to the
    // declared count - an effectively endless loop on a few bytes of input.
    struct TypedStrings {
        const char* p = nullptr;    // next element's length prefix
        const char* end = nullptr;
        std::size_t remaining = 0;

        static std::size_t read_cint(const char*& p, const char* end) {
            if (p >= end) throw DeserializationError("beve: truncated typed string array");
            const std::uint8_t h = std::uint8_t(*p);
            const std::size_t n = std::size_t(1) << (h & 0b11);      // 1, 2, 4 or 8 bytes
            if (std::size_t(end - p) < n) throw DeserializationError("beve: truncated typed string array");
            std::uint64_t v = 0;
            for (std::size_t i = 0; i < n; ++i) v |= std::uint64_t(std::uint8_t(p[i])) << (8 * i);
            p += n;
            return std::size_t(v >> 2);
        }
        static TypedStrings at(const View& arr) {
            TypedStrings ts;
            ts.end = arr.beve_end();
            ts.p = arr.data() + 1;                                     // past the header byte
            ts.remaining = read_cint(ts.p, ts.end);
            // Every element takes at least one byte, so a larger count is a lie.
            if (ts.remaining > std::size_t(ts.end - ts.p))
                throw DeserializationError("beve: typed string array count exceeds its data");
            return ts;
        }
        std::string_view next() {
            if (remaining == 0) throw DeserializationError("beve: typed string array index out of range");
            const std::size_t len = read_cint(p, end);
            if (len > std::size_t(end - p)) throw DeserializationError("beve: truncated typed string array element");
            std::string_view sv(p, len);
            p += len;
            --remaining;
            return sv;
        }
    };
    // An array's declared element count, rejected if the bytes left in the
    // buffer can't hold that many elements. glaze reports the header's
    // count as-is, while its iterator stops at the end of the data, so
    // without this check a corrupt array has one length for arraySize()
    // and another for elements() (and a writer that puts the count up
    // front, like MsgPack's, emits a header that disagrees with its body).
    std::size_t checkedArrayCount() const {
        const char* end = view_.beve_end();
        const char* p = view_.data() + 1;                              // past the header byte
        const std::size_t count = TypedStrings::read_cint(p, end);
        const std::size_t avail = std::size_t(end - p);
        std::size_t min_bytes = count;                                 // generic, string: >= 1 byte each
        if (view_.is_typed_array()) {
            const ElemInfo info = elementInfo();
            if (info.numeric) {
                static constexpr std::size_t widths[] = {1, 2, 4, 8, 16, 32, 64, 128};
                const std::size_t w = widths[info.widthIdx & 7];
                if (count > avail / w) throw DeserializationError("beve: array count exceeds its data");
                return count;
            }
            if (info.isBool) min_bytes = count / 8 + (count % 8 != 0);
        }
        if (min_bytes > avail) throw DeserializationError("beve: array count exceeds its data");
        return count;
    }

    // A map's declared entry count, rejected if the remaining bytes can't
    // hold that many entries (each needs at least a 1-byte key length and
    // a 1-byte value). Map iteration below stops after exactly this many
    // entries: glaze's iterator just stops at the end of the buffer, so a
    // truncated map used to decode as a shorter map without any error.
    std::size_t checkedMapCount() const {
        const char* end = view_.beve_end();
        const char* p = view_.data() + 1;                              // past the header byte
        const std::size_t count = TypedStrings::read_cint(p, end);
        if (count > std::size_t(end - p) / 2) throw DeserializationError("beve: map count exceeds its data");
        return count;
    }

    // A map key must lie inside the buffer (glaze doesn't check a key's
    // length against the data that follows it).
    static std::string_view checkedKey(const View& child) {
        std::string_view k = child.key();
        const char* end = child.beve_end();
        if (k.data() == nullptr || k.data() > end || k.size() > std::size_t(end - k.data()))
            throw DeserializationError("beve: map key runs past the end of the data");
        return k;
    }

    bool isTypedStringArray() const {
        return synth_ == SynthKind::None && view_.is_typed_array() && elementInfo().isString;
    }

public:
    // ---- ctors ----
    BeveDeserializer() { initFromBytes({0x00}); } // empty document = null

    explicit BeveDeserializer(std::span<const uint8_t> bytes) {
        initFromBytes(std::vector<uint8_t>(bytes.begin(), bytes.end()));
    }
    explicit BeveDeserializer(const uint8_t* data, std::size_t n) {
        initFromBytes(std::vector<uint8_t>(data, data + n));
    }
    explicit BeveDeserializer(const std::vector<uint8_t>& buf) { initFromBytes(buf); }
    explicit BeveDeserializer(std::vector<uint8_t>&& buf) { initFromBytes(std::move(buf)); }

    // ---- type predicates ----
    bool isNull()  const { return synth_ == SynthKind::None && view_.is_null(); }
    bool isBool()  const { return synth_ == SynthKind::None && view_.is_boolean(); }
    bool isInt()   const { return isNumberNode() && numberKind() == SynthKind::Signed; }
    bool isUInt()  const { return isNumberNode() && numberKind() == SynthKind::Unsigned; }
    bool isFloat() const { return isNumberNode() && numberKind() == SynthKind::Float; }
    bool isString()const { return synth_ == SynthKind::StringElem || (synth_ == SynthKind::None && view_.is_string()); }
    bool isMap()   const { return synth_ == SynthKind::None && view_.is_object(); }

    bool isBlob() const {
        if (synth_ != SynthKind::None || !view_.is_typed_array()) return false;
        auto info = elementInfo();
        return info.numeric && info.cat == 2 /* unsigned */ && info.widthIdx == 0 /* 1 byte */;
    }
    bool isArray() const { return synth_ == SynthKind::None && view_.is_array() && !isBlob(); }

    // ---- scalar access ----
    std::int64_t asInt64() const {
        auto r = view_.template get<std::int64_t>();
        if (!r) throw DeserializationError("beve: value is not an integer");
        return *r;
    }
    std::uint64_t asUInt64() const {
        auto r = view_.template get<std::uint64_t>();
        if (!r) throw DeserializationError("beve: value is not an integer");
        return *r;
    }
    double asDouble() const {
        auto r = view_.template get<double>();
        if (!r) throw DeserializationError("beve: value is not a number");
        return *r;
    }
    float asFloat() const { return static_cast<float>(asDouble()); }

    std::int8_t   asInt8()   const { return rangeCast<std::int8_t>(asInt64()); }
    std::int16_t  asInt16()  const { return rangeCast<std::int16_t>(asInt64()); }
    std::int32_t  asInt32()  const { return rangeCast<std::int32_t>(asInt64()); }
    std::uint8_t  asUInt8()  const { return rangeCast<std::uint8_t>(asUInt64()); }
    std::uint16_t asUInt16() const { return rangeCast<std::uint16_t>(asUInt64()); }
    std::uint32_t asUInt32() const { return rangeCast<std::uint32_t>(asUInt64()); }

    bool asBool() const {
        auto r = view_.template get<bool>();
        if (!r) throw DeserializationError("beve: value is not a boolean");
        return *r;
    }

    std::string asString() const { return std::string(asStringView()); }
    // Decoded here rather than with glaze's get<string_view>(), which
    // returned "" (no error) for a string whose bytes were cut off by the
    // end of the buffer.
    std::string_view asStringView() const {
        if (synth_ == SynthKind::StringElem) return synth_str_;
        if (!isString()) throw DeserializationError("beve: value is not a string");
        const char* end = view_.beve_end();
        const char* p = view_.data() + 1;                              // past the header byte
        const std::size_t len = TypedStrings::read_cint(p, end);
        if (len > std::size_t(end - p)) throw DeserializationError("beve: string runs past the end of the data");
        return std::string_view(p, len);
    }

    // Blobs are written (and, for round-tripping, expected) as a BEVE typed
    // array of uint8 -- a single unaligned byte run right after the header
    // + compressed size, so element 0's pointer gives us a zero-copy span
    // over the whole payload.
    std::span<const std::byte> asBlob() const {
        if (!isBlob()) throw DeserializationError("beve: value is not a blob");
        const std::size_t n = view_.size(); // declared count -- not yet trusted
        if (n == 0) return {};
        View e0 = view_[0];
        checkChild(e0, "corrupt typed byte array");
        // e0's per-element bounds check (in checkChild) only guarantees byte 0
        // exists; the declared count n is otherwise unverified attacker-
        // controlled input, and reading it as a flat n-byte span bypasses
        // get<T>()'s own per-element bounds checking. Clamp against what's
        // actually left in the buffer before handing out the span.
        const std::size_t available = static_cast<std::size_t>(view_.beve_end() - e0.data());
        if (n > available) throw DeserializationError("beve: truncated typed byte array");
        return { reinterpret_cast<const std::byte*>(e0.data()), n };
    }

    // ---- map interface ----
    struct KeysView {
        View v;
        std::size_t count = 0;     // checkedMapCount()

        struct iterator {
            Iter it{};
            std::size_t index = 0;

            using iterator_category = std::forward_iterator_tag;
            using iterator_concept  = std::forward_iterator_tag;
            using value_type        = std::string_view;
            using difference_type   = std::ptrdiff_t;
            using reference         = std::string_view;

            iterator() = default;
            iterator(Iter i, std::size_t idx) : it(std::move(i)), index(idx) {}

            // Iteration runs for exactly the declared entry count; an entry
            // the data doesn't actually contain fails checkChild().
            reference operator*() const {
                View child = *it;
                checkChild(child, "map entry past the end of the data");
                return checkedKey(child);
            }
            iterator& operator++() { ++it; ++index; return *this; }
            iterator operator++(int) { auto tmp = *this; ++(*this); return tmp; }
            friend bool operator==(const iterator& a, const iterator& b) { return a.index == b.index; }
        };

        iterator begin() const { return iterator{v.begin(), 0}; }
        iterator end()   const { return iterator{Iter{}, count}; }
    };

    KeysView mapKeys() const {
        if (!isMap()) throw DeserializationError("beve: value is not a map");
        return KeysView{view_, checkedMapCount()};
    }

    // Like KeysView, but each dereference also hands back the value at that
    // same position -- avoids the O(n) re-scan-from-start that operator[]
    // does when a caller wants (key, value) for every entry (walking the
    // whole map via mapKeys()+operator[] is O(n^2); this is O(n)). Cheap
    // here because glz::lazy_beve_iterator::operator*() already returns a
    // view carrying both the key (view.key()) and the value in one step --
    // this just adapts that into a BeveDeserializer subview instead of
    // discarding the value half the way KeysView::iterator does. Defined
    // out-of-line below: Entry holds a BeveDeserializer by value, which
    // needs the class to be complete first.
    struct EntriesView;
    EntriesView mapEntries() const;

    bool contains(std::string_view key) const {
        return isMap() && view_.contains(key);
    }

    BeveDeserializer operator[](std::string_view key) const {
        if (!isMap()) throw DeserializationError("beve: value is not a map");
        View child = view_[key];
        checkChild(child, ("key not found: " + std::string(key)).c_str());
        return BeveDeserializer(owned_bytes_, doc_, child, SynthKind::None);
    }

    // ---- array interface ----
    std::size_t arraySize() const {
        if (synth_ != SynthKind::None || !view_.is_array()) throw DeserializationError("beve: value is not an array");
        return checkedArrayCount();
    }

    BeveDeserializer operator[](std::size_t idx) const {
        if (synth_ != SynthKind::None || !view_.is_array()) throw DeserializationError("beve: value is not an array");
        if (isTypedStringArray()) {
            auto ts = TypedStrings::at(view_);
            if (idx >= ts.remaining) throw DeserializationError("beve: array index out of range");
            for (std::size_t i = 0; i < idx; ++i) (void)ts.next();
            return BeveDeserializer(owned_bytes_, doc_, view_, ts.next());
        }
        SynthKind childKind = SynthKind::None;
        if (view_.is_typed_array()) {
            childKind = synthKindFor(elementInfo());
        }
        View child = view_[idx];
        checkChild(child, "array index out of range");
        return BeveDeserializer(owned_bytes_, doc_, child, childKind);
    }

    // Sequential single-pass array walk for GENERIC arrays -- avoids the
    // O(n) re-scan-from-start that glz::lazy_beve_view::operator[](idx)
    // does for a generic (heterogeneous) array when a caller wants every
    // element (walking the whole array via arraySize()+operator[] is
    // O(n^2); this is O(n)). Numeric typed arrays already get true O(1)
    // random access from glz (fixed element width, direct pointer math --
    // see lazy.hpp's operator[](size_t)), so this falls back to per-index
    // operator[] for typed arrays: no worse than before, and glz's own
    // iterator can't be reused there anyway -- it doesn't stamp the
    // synthetic element tag onto the views it yields (advance_to_current_
    // element() builds each current_view_ with the 3-arg ctor, which
    // leaves synthetic_tag_ at its default 0), so is_number()/is_string()
    // (which peek *data_ directly, not synthetic_tag_) would misclassify
    // a typed array's untagged element bytes. Defined out-of-line below,
    // alongside EntriesView.
    struct ElementsView;
    ElementsView elements() const;

    // Raw encoded bytes for exactly this value - used by write_value()'s
    // raw_copy_compatible fast path (raw_copy.hpp) to copy a value straight
    // into a BEVE destination instead of decoding and re-encoding it. Only
    // valid for a genuine (non-synthetic) value - see raw_copy_safe().
    std::span<const uint8_t> raw_view() const {
        std::string_view sv = view_.raw_beve();
        return std::span<const uint8_t>(
            reinterpret_cast<const uint8_t*>(sv.data()), sv.size());
    }

    // Typed-array-element/string-element extraction (synth_ != None)
    // synthesizes a value on the fly with no corresponding raw byte range in
    // the source document - write_value()'s raw-copy fast path must fall
    // back to normal decode/re-encode for those rather than call raw_view()
    // on them. See raw_copy.hpp's escape-hatch doc comment.
    bool raw_copy_safe() const { return synth_ == SynthKind::None; }

    // ---- debug ----
    std::string to_string() const {
        if (isNull())   return "null";
        if (isBool())   return asBool() ? "true" : "false";
        if (isInt())    return std::to_string(asInt64());
        if (isUInt())   return std::to_string(asUInt64());
        if (isFloat())  return std::to_string(asDouble());
        if (isString()) return std::string("\"") + std::string(asStringView()) + "\"";
        if (isBlob())   return "blob[len=" + std::to_string(asBlob().size()) + "]";
        if (isMap()) {
            std::ostringstream os;
            os << "{";
            bool first = true;
            for (std::string_view k : mapKeys()) {
                if (!first) os << ",";
                first = false;
                os << "\"" << k << "\":" << (*this)[k].to_string();
            }
            os << "}";
            return os.str();
        }
        if (isArray()) {
            std::ostringstream os;
            os << "[";
            const std::size_t n = arraySize();
            for (std::size_t i = 0; i < n; ++i) {
                if (i) os << ",";
                os << (*this)[i].to_string();
            }
            os << "]";
            return os.str();
        }
        return "?";
    }
};

struct BeveDeserializer::EntriesView {
    std::shared_ptr<const std::vector<uint8_t>> owned;
    std::shared_ptr<BeveDeserializer::Doc> doc;
    BeveDeserializer::View v;

    struct Entry { std::string_view key; BeveDeserializer value; };

    struct iterator {
        std::shared_ptr<const std::vector<uint8_t>> owned;
        std::shared_ptr<BeveDeserializer::Doc> doc;
        BeveDeserializer::Iter it{};
        std::size_t index = 0;

        using iterator_category = std::forward_iterator_tag;
        using iterator_concept  = std::forward_iterator_tag;
        using value_type        = Entry;
        using difference_type   = std::ptrdiff_t;
        using reference         = Entry;

        iterator() = default;
        iterator(std::shared_ptr<const std::vector<uint8_t>> o, std::shared_ptr<BeveDeserializer::Doc> d,
                 BeveDeserializer::Iter i, std::size_t idx)
            : owned(std::move(o)), doc(std::move(d)), it(std::move(i)), index(idx) {}

        reference operator*() const {
            BeveDeserializer::View child = *it;
            BeveDeserializer::checkChild(child, "map entry past the end of the data");
            return Entry{ BeveDeserializer::checkedKey(child),
                          BeveDeserializer(owned, doc, child, BeveDeserializer::SynthKind::None) };
        }
        iterator& operator++() { ++it; ++index; return *this; }
        iterator operator++(int) { auto tmp = *this; ++(*this); return tmp; }
        // Exactly the declared entry count; see KeysView.
        friend bool operator==(const iterator& a, const iterator& b) { return a.index == b.index; }
    };

    std::size_t count = 0;     // checkedMapCount()

    iterator begin() const { return iterator{owned, doc, v.begin(), 0}; }
    iterator end()   const { return iterator{owned, doc, BeveDeserializer::Iter{}, count}; }
};

inline BeveDeserializer::EntriesView BeveDeserializer::mapEntries() const {
    if (!isMap()) throw DeserializationError("beve: value is not a map");
    return EntriesView{owned_bytes_, doc_, view_, checkedMapCount()};
}

struct BeveDeserializer::ElementsView {
    std::shared_ptr<const std::vector<uint8_t>> owned;
    std::shared_ptr<BeveDeserializer::Doc> doc;
    BeveDeserializer::View v;
    bool typed = false;
    BeveDeserializer::SynthKind elemKind = BeveDeserializer::SynthKind::None;
    std::size_t count = 0;     // checkedArrayCount()

    struct iterator {
        std::shared_ptr<const std::vector<uint8_t>> owned;
        std::shared_ptr<BeveDeserializer::Doc> doc;
        BeveDeserializer::View v{};
        BeveDeserializer::Iter git{};
        bool typed = false;
        BeveDeserializer::SynthKind elemKind = BeveDeserializer::SynthKind::None;
        std::size_t index = 0;
        // Typed string arrays: walked sequentially (see TypedStrings).
        bool strings = false;
        BeveDeserializer::TypedStrings ts{};

        using iterator_category = std::forward_iterator_tag;
        using iterator_concept  = std::forward_iterator_tag;
        using value_type        = BeveDeserializer;
        using difference_type   = std::ptrdiff_t;
        using reference         = BeveDeserializer;

        iterator() = default;

        reference operator*() const {
            if (strings) {
                auto copy = ts;
                return BeveDeserializer(owned, doc, v, copy.next());
            }
            if (!typed) {
                BeveDeserializer::View child = *git;
                BeveDeserializer::checkChild(child, "array element past the end of the data");
                return BeveDeserializer(owned, doc, child, BeveDeserializer::SynthKind::None);
            }
            BeveDeserializer::View child = v[index];
            BeveDeserializer::checkChild(child, "array index out of range");
            return BeveDeserializer(owned, doc, child, elemKind);
        }
        iterator& operator++() {
            if (strings) (void)ts.next();
            else if (!typed) ++git;
            ++index;
            return *this;
        }
        iterator operator++(int) { auto tmp = *this; ++(*this); return tmp; }
        // Position is the element index for every kind of array, so a walk
        // yields exactly arraySize() elements (or throws on corrupt data).
        friend bool operator==(const iterator& a, const iterator& b) { return a.index == b.index; }
    };

    iterator begin() const {
        iterator it;
        it.owned = owned; it.doc = doc; it.typed = typed; it.elemKind = elemKind;
        if (typed) { it.v = v; it.index = 0; }
        else { it.git = v.begin(); }
        if (typed && elemKind == BeveDeserializer::SynthKind::StringElem) {
            it.strings = true;
            it.ts = BeveDeserializer::TypedStrings::at(v);
        }
        return it;
    }
    iterator end() const {
        iterator it;
        it.owned = owned; it.doc = doc; it.typed = typed; it.elemKind = elemKind;
        it.index = count;
        return it;
    }
};

inline BeveDeserializer::ElementsView BeveDeserializer::elements() const {
    if (synth_ != SynthKind::None || !view_.is_array()) throw DeserializationError("beve: value is not an array");
    bool isTypedArr = view_.is_typed_array();
    SynthKind childKind = isTypedArr ? synthKindFor(elementInfo()) : SynthKind::None;
    return ElementsView{owned_bytes_, doc_, view_, isTypedArr, childKind, checkedArrayCount()};
}

// ===== Serializer (hand-rolled BEVE byte writer, no glaze dependency) ========
namespace beve_detail {

// Wire type field (bits 0-2 of a header byte).
inline constexpr std::uint8_t kTypeNumber      = 0b001;
inline constexpr std::uint8_t kTypeString      = 0b010;
inline constexpr std::uint8_t kTypeObject      = 0b011;
inline constexpr std::uint8_t kTypeTypedArray  = 0b100;
inline constexpr std::uint8_t kTypeGenericArray= 0b101;

// Number/typed-array category field (bits 3-4).
inline constexpr std::uint8_t kCatFloat    = 0b00;
inline constexpr std::uint8_t kCatSigned   = 0b01;
inline constexpr std::uint8_t kCatUnsigned = 0b10;

inline constexpr std::uint8_t kTagNull      = 0x00;
inline constexpr std::uint8_t kTagBoolFalse = 0x08;
inline constexpr std::uint8_t kTagBoolTrue  = 0x18;

inline std::uint8_t make_header(std::uint8_t type_bits, std::uint8_t category = 0, std::uint8_t width_idx = 0) {
    return std::uint8_t(type_bits & 0b111) | std::uint8_t((category & 0b11) << 3) | std::uint8_t((width_idx & 0b111) << 5);
}

// BEVE is little-endian on the wire; write raw bytes explicitly rather than
// assuming host endianness (mirrors how the rest of zerialize's binary
// protocols treat endianness explicitly, e.g. msgpack.hpp's mp_read_be*).
template <class T>
inline void append_le(std::vector<uint8_t>& out, T v) {
    static_assert(std::is_trivially_copyable_v<T>);
    std::array<std::uint8_t, sizeof(T)> tmp{};
    std::memcpy(tmp.data(), &v, sizeof(T));
    if constexpr (std::endian::native == std::endian::big) {
        std::reverse(tmp.begin(), tmp.end());
    }
    out.insert(out.end(), tmp.begin(), tmp.end());
}

inline void append_raw(std::vector<uint8_t>& out, const void* p, std::size_t n) {
    auto b = reinterpret_cast<const std::uint8_t*>(p);
    out.insert(out.end(), b, b + n);
}

// Compressed unsigned size, as used for string/blob lengths and container
// element counts. See BEVE.md.
inline void write_size(std::vector<uint8_t>& out, std::uint64_t n) {
    if (n < (std::uint64_t(1) << 6)) {
        out.push_back(std::uint8_t(n << 2));
    } else if (n < (std::uint64_t(1) << 14)) {
        append_le<std::uint16_t>(out, std::uint16_t((n << 2) | 1));
    } else if (n < (std::uint64_t(1) << 30)) {
        append_le<std::uint32_t>(out, std::uint32_t((n << 2) | 2));
    } else if (n < (std::uint64_t(1) << 62)) {
        append_le<std::uint64_t>(out, (n << 2) | 3);
    } else {
        throw SerializationError("beve: value too large for compressed size encoding");
    }
}

} // namespace beve_detail

class BeveRootSerializer {
public:
    std::vector<uint8_t> bytes;

    ZBuffer finish() { return ZBuffer(std::move(bytes)); }
};

class BeveSerializer {
    std::vector<uint8_t>& out_;

public:
    explicit BeveSerializer(BeveRootSerializer& rs) : out_(rs.bytes) {}

    void null()          { out_.push_back(beve_detail::kTagNull); }
    void boolean(bool v) { out_.push_back(v ? beve_detail::kTagBoolTrue : beve_detail::kTagBoolFalse); }

    void int64(std::int64_t v) {
        using namespace beve_detail;
        if (v >= std::numeric_limits<std::int8_t>::min() && v <= std::numeric_limits<std::int8_t>::max()) {
            out_.push_back(make_header(kTypeNumber, kCatSigned, 0));
            append_le<std::int8_t>(out_, static_cast<std::int8_t>(v));
        } else if (v >= std::numeric_limits<std::int16_t>::min() && v <= std::numeric_limits<std::int16_t>::max()) {
            out_.push_back(make_header(kTypeNumber, kCatSigned, 1));
            append_le<std::int16_t>(out_, static_cast<std::int16_t>(v));
        } else if (v >= std::numeric_limits<std::int32_t>::min() && v <= std::numeric_limits<std::int32_t>::max()) {
            out_.push_back(make_header(kTypeNumber, kCatSigned, 2));
            append_le<std::int32_t>(out_, static_cast<std::int32_t>(v));
        } else {
            out_.push_back(make_header(kTypeNumber, kCatSigned, 3));
            append_le<std::int64_t>(out_, v);
        }
    }

    void uint64(std::uint64_t v) {
        using namespace beve_detail;
        if (v <= std::numeric_limits<std::uint8_t>::max()) {
            out_.push_back(make_header(kTypeNumber, kCatUnsigned, 0));
            append_le<std::uint8_t>(out_, static_cast<std::uint8_t>(v));
        } else if (v <= std::numeric_limits<std::uint16_t>::max()) {
            out_.push_back(make_header(kTypeNumber, kCatUnsigned, 1));
            append_le<std::uint16_t>(out_, static_cast<std::uint16_t>(v));
        } else if (v <= std::numeric_limits<std::uint32_t>::max()) {
            out_.push_back(make_header(kTypeNumber, kCatUnsigned, 2));
            append_le<std::uint32_t>(out_, static_cast<std::uint32_t>(v));
        } else {
            out_.push_back(make_header(kTypeNumber, kCatUnsigned, 3));
            append_le<std::uint64_t>(out_, v);
        }
    }

    void double_(double v) {
        using namespace beve_detail;
        out_.push_back(make_header(kTypeNumber, kCatFloat, 3)); // float64
        append_le<double>(out_, v);
    }

    void string(std::string_view sv) {
        using namespace beve_detail;
        out_.push_back(make_header(kTypeString));
        write_size(out_, sv.size());
        append_raw(out_, sv.data(), sv.size());
    }

    // Written as a typed array of uint8 -- see the file header comment for
    // why this goes through the same header/size/raw-bytes shape as
    // string(), rather than via a generic tree, and BEVE.md for the wire
    // format this produces.
    void binary(std::span<const std::byte> b) {
        using namespace beve_detail;
        out_.push_back(make_header(kTypeTypedArray, kCatUnsigned, 0)); // uint8 elements
        write_size(out_, b.size());
        append_raw(out_, b.data(), b.size());
    }

    // Appends bytes that are ALREADY a complete, valid BEVE-encoded value
    // (typically another BeveDeserializer's raw_view()) straight to the
    // output buffer, bypassing the header/size logic above entirely - see
    // write_value()'s raw_copy_compatible fast path in translate.hpp, and
    // this file's own raw_copy_compatible<BeveDeserializer, BeveSerializer>
    // specialization below. Safe because this writer (unlike e.g. CBOR's
    // jsoncons-backed one) has no per-container item-count bookkeeping to
    // desync - begin_array(n)/begin_map(n) write the count up front and
    // end_array()/end_map() are no-ops (see above), so there is nothing
    // tracking "how many values has this container seen" for a raw-copied
    // value to leave out of sync.
    void raw(std::span<const uint8_t> bytes) {
        beve_detail::append_raw(out_, bytes.data(), bytes.size());
    }

    void key(std::string_view k) {
        // Object keys omit the type header (the object header already says
        // "string keys"); just the compressed size + raw UTF-8 bytes.
        beve_detail::write_size(out_, k.size());
        beve_detail::append_raw(out_, k.data(), k.size());
    }

    void begin_map(std::size_t n) {
        out_.push_back(beve_detail::make_header(beve_detail::kTypeObject)); // string-keyed
        beve_detail::write_size(out_, n);
    }
    void end_map() {}

    void begin_array(std::size_t n) {
        out_.push_back(beve_detail::make_header(beve_detail::kTypeGenericArray));
        beve_detail::write_size(out_, n);
    }
    void end_array() {}
};

// BeveDeserializer and BeveSerializer are the same wire format, and
// BeveDeserializer additionally guards synthetic (typed-array-element)
// values via raw_copy_safe() - see raw_copy.hpp and BeveDeserializer::
// raw_view()/raw_copy_safe() above.
template<>
inline constexpr bool raw_copy_compatible<BeveDeserializer, BeveSerializer> = true;

struct Beve {
    static inline constexpr const char* Name = "Beve";
    using Deserializer   = BeveDeserializer;
    using RootSerializer = BeveRootSerializer;
    using Serializer     = BeveSerializer;
};

} // namespace zerialize
