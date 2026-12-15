#pragma once

#include <zerialize/concepts.hpp>
#include <zerialize/raw_copy.hpp>
#include <zerialize/limits.hpp>
#include <string>

namespace zerialize {

/*
 * translate.hpp
 * -------------
 * Generic bridging between a Reader (Deserializer) and a Writer (Serializer).
 *
 * Provides:
 *   - `write_value(v, w)`: Recursively walk a Reader value `v` and emit it
 *     into a Writer `w`.
 *   - `translate<DstP>(src)`: Convert any Reader `src` into a destination
 *     Protocol’s Deserializer, going through its RootSerializer/Writer.
 *
 * Example:
 *   // Suppose you have FlexBuffers data in `flex`.
 *   auto json = zerialize::translate<JSON>(flex);
 *   std::cout << json.to_string() << std::endl;
 *
 *   // Round-trip between protocols:
 *   auto flex2 = zerialize::translate<Flex>(json);
 *
 * These helpers are especially useful for testing or migrating between
 * protocols, since they don’t need to know about the schema — they
 * operate on the Reader/Writer concepts directly.
 */

namespace detail {
// Count-first writers (MsgPack, CBOR, BEVE, ...) put a container's size in
// its header before its children, so a reader whose count and iteration
// disagree (corrupt input the reader didn't catch) would otherwise produce
// output whose header contradicts its body.
inline void check_count(std::size_t written, std::size_t declared) {
    if (written != declared)
        throw DeserializationError("zerialize: container yielded " + std::to_string(written) +
                                   " children but declared " + std::to_string(declared));
}
} // namespace detail

// ==== Generic bridge: Reader -> Writer ===============================
//
// `depth` is the nesting level of `v` (0 for a document root); past
// kMaxDepth (limits.hpp) this throws DeserializationError rather than
// recursing further. Callers normally use the two-argument form.
template<class V, class W>
inline void write_value(const V& v, W& w, std::size_t depth) {
    check_depth(depth);
    // v and w are the same wire format (see raw_copy.hpp) - v's bytes are
    // already a complete, valid encoding in w's own format, so copy them
    // straight through instead of decoding v and immediately re-encoding
    // the same value back through w. Applies at every recursion depth: a
    // whole document, a nested map/array, or a single scalar are all just
    // "some bytes" to copy once this is true, so this also short-circuits
    // every isNull()/isBool()/.../isArray() check and any recursion below.
    //
    // raw_copy_safe(), when V provides it, is a per-*value* escape hatch on
    // top of raw_copy_compatible's per-*type* one - some protocols (BEVE's
    // lazy typed-array-element views) can represent a value synthesized on
    // the fly with no corresponding byte range in the source document at
    // all, for just that one value; raw_copy_compatible alone can't express
    // that, since it's a compile-time decision for the whole (V, W) pair.
    if constexpr (raw_copy_compatible<V, W>) {
        if constexpr (requires { v.raw_copy_safe(); }) {
            if (v.raw_copy_safe()) {
                w.raw(v.raw_view());
                return;
            }
        } else {
            w.raw(v.raw_view());
            return;
        }
    }

    if (v.isNull())      { w.null(); return; }
    if (v.isBool())      { w.boolean(v.asBool()); return; }
    if (v.isInt())       { w.int64(v.asInt64()); return; }
    if (v.isUInt())      { w.uint64(v.asUInt64()); return; }
    if (v.isFloat())     { w.double_(v.asDouble()); return; }
    if (v.isString())    { w.string(v.asStringView()); return; }
 
    if (v.isBlob()) {
        auto b = v.asBlob();                    // span<const std::byte>
        w.binary(b);
        return;
    }

    if (v.isMap()) {
        // We want stable iteration; use the order the reader exposes.
        // mapEntries(), where the protocol implements it, hands back each
        // (key, value) pair in a single O(n) forward pass; walking the same
        // map via mapKeys()+operator[](key) instead is O(n^2), since
        // operator[] re-scans the map from the start on every call. Fall
        // back to that O(n^2) path only for protocols that don't (yet)
        // implement mapEntries().
        if constexpr (requires { v.mapEntries(); }) {
            // mapSize(), where a protocol has it, reads the count from the
            // map's header instead of walking every entry an extra time.
            std::size_t count = 0;
            if constexpr (requires { { v.mapSize() } -> std::convertible_to<std::size_t>; }) {
                count = v.mapSize();
            } else {
                for (auto&& /*unused*/ _ : v.mapEntries()) (void)_, ++count;
            }

            w.begin_map(count);
            std::size_t written = 0;
            for (auto&& entry : v.mapEntries()) {
                w.key(entry.key);
                write_value(entry.value, w, depth + 1);
                ++written;
            }
            detail::check_count(written, count);
            w.end_map();
        } else {
            // mapKeys() returns a forward range of string_view (your StringViewRange).
            std::size_t count = 0;
            for (auto /*unused*/ _ : v.mapKeys()) (void)_, ++count;

            w.begin_map(count);
            for (std::string_view k : v.mapKeys()) {
                w.key(k);
                write_value(v[k], w, depth + 1);
            }
            w.end_map();
        }
        return;
    }

    if (v.isArray()) {
        // Same reasoning as mapEntries() above: elements() is an O(n)
        // single-pass walk; arraySize()+operator[](idx) is O(n^2) for
        // protocols whose operator[] re-scans from the start on every call.
        const std::size_t n = v.arraySize();
        w.begin_array(n);
        if constexpr (requires { v.elements(); }) {
            std::size_t written = 0;
            for (auto&& elem : v.elements()) write_value(elem, w, depth + 1), ++written;
            detail::check_count(written, n);
        } else {
            for (std::size_t i = 0; i < n; ++i) write_value(v[i], w, depth + 1);
        }
        w.end_array();
        return;
    }

    // If a backend adds more types later:
    throw std::runtime_error("write_value: unsupported source type");
}

template<class V, class W>
inline void write_value(const V& v, W& w) {
    write_value(v, w, 0);
}

// ==== Convenience: convert from a source Reader to a destination Protocol
// Returns DstP::BufferType (e.g., JsonDeserializer, FlexDeserializer, ...)

template<class DstP, class SrcV>
requires Protocol<DstP> && Reader<SrcV>
inline typename DstP::Deserializer translate(const SrcV& src) {
    using Root   = typename DstP::RootSerializer;
    using Writer = typename DstP::Serializer;

    Root   rs{};
    Writer w{rs};
    write_value(src, w);

    ZBuffer out = rs.finish();

    // Construct the destination BufferType from the finished bytes.
    // Match your earlier pattern that used to_vector_copy().
    if constexpr (requires { out.to_vector_copy(); }) {
        return typename DstP::Deserializer(out.to_vector_copy());
    } else if constexpr (requires { out.data(); out.size(); }) {
        return typename DstP::Deserializer(
            reinterpret_cast<const std::uint8_t*>(out.data()), out.size());
    } else {
        static_assert(sizeof(DstP) == 0,
            "DstP::BufferType needs a ctor from vector<uint8_t> or (ptr,size)");
    }
}

// Optional: if you sometimes have raw bytes instead of a Reader instance
// you can provide thin wrappers that first construct the reader and then call convert:

template<class DstP, class SrcBufferType>
requires Protocol<DstP>
inline typename DstP::Deserializer translate_bytes(const SrcBufferType& src_bytes) {
    return translate<DstP>(SrcBufferType(src_bytes));
}

} // namespace zerialize