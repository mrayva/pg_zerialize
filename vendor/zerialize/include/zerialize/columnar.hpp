#pragma once

#include <zerialize/concepts.hpp>
#include <zerialize/translate.hpp>
#include <cstddef>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>
#include <stdexcept>

namespace zerialize {

/*
 * columnar.hpp
 * ------------
 * Generic, format-agnostic conversion between row-oriented and
 * column-oriented (columnar/SoA) shapes of the same tabular data, built on
 * the same Reader/Writer bridge translate.hpp uses (write_value()) rather
 * than an intermediate tree (dyn::Value is serialize-only and has no read
 * API - see dynamic.hpp - so it isn't a fit here anyway).
 *
 * Row shape:      [ {col1: v, col2: v, ...}, {col1: v, col2: v, ...}, ... ]
 * Columnar shape: { col1: [v, v, ...], col2: [v, v, ...], ... }
 *
 * This is deliberately strict, not best-effort: a columnar record must have
 * every field be an array, and all of those arrays must be the same
 * length (this is exactly the shape pg_zerialize's rows_to_<fmt>_columnar()
 * produces - see zerialize's own consumers). A row-array must have every
 * element be an object, and every object must have the same set of field
 * names. Anything else throws std::runtime_error with a message identifying
 * what was wrong and, where applicable, which row/column - malformed input
 * should fail loudly rather than silently produce a mismatched or
 * partially-converted result.
 *
 * Empty input is the one place both directions agree on a shape with no
 * information to recover: an empty array of rows collapses to an empty
 * object ({}), and an empty object expands to an empty array ([]) - not an
 * error, matching the same empty-input convention pg_zerialize's own
 * columnar batch encoder already established.
 *
 * Provides:
 *   - `write_expanded_columnar(v, w)` / `write_collapsed_columnar(v, w)`:
 *     the low-level Reader -> Writer primitives, mirroring write_value()'s
 *     role in translate.hpp.
 *   - `expand_columnar<DstP>(src)` / `collapse_columnar<DstP>(src)`:
 *     convenience wrappers mirroring translate<DstP>(src) - build a
 *     DstP::Deserializer directly, so a caller with a columnar-shaped
 *     MsgPack reader can get back a row-shaped MsgPack (or JSON, or any
 *     other protocol) deserializer in one call.
 */

// ==== expand: columnar map -> array of row-objects ======================
template<class V, class W>
inline void write_expanded_columnar(const V& v, W& w) {
    if (!v.isMap()) {
        throw std::runtime_error(
            "write_expanded_columnar: root value must be an object (columnar record), "
            "not an array or scalar");
    }

    // First pass: collect column names, validate every field is an array,
    // and that all arrays share the same length N. For each column, also
    // build a "write my current row's value into w, then advance" closure,
    // captured exactly once here rather than re-fetching v[key][i] fresh for
    // every row in the emission loop below - that re-fetch is an O(n^2*m)
    // antipattern (every format except Flex re-scans the map from the start
    // per v[key] call, and every format except Flex/Zera re-walks the array
    // from the start per [i] call), the same antipattern mapEntries()'s own
    // docstring in translate.hpp documents and works around for the map
    // side. A protocol's per-column value type isn't guaranteed to be the
    // same C++ type as V itself (e.g. Flex's FlexDeserializer vs. its own
    // FlexValue sub-view), so there's no single concrete type to store a
    // heterogeneous column list as directly - std::function<void(W&)>
    // type-erases each column's own closure (which itself captures a
    // concretely-typed, sequential elements() iterator when available, or a
    // concretely-typed copy of the column value plus a running index
    // otherwise) into one homogeneous vector.
    std::vector<std::string> keys;
    std::vector<std::function<void(W&)>> column_writers;
    std::size_t n = 0;
    bool first_column = true;

    auto note_column = [&](std::string_view key, auto&& value) {
        if (!value.isArray()) {
            throw std::runtime_error(
                "write_expanded_columnar: field \"" + std::string(key) +
                "\" is not an array - every field of a columnar record must be "
                "an array of per-row values");
        }
        const std::size_t size = value.arraySize();
        if (first_column) {
            n = size;
            first_column = false;
        } else if (size != n) {
            throw std::runtime_error(
                "write_expanded_columnar: column \"" + std::string(key) + "\" has " +
                std::to_string(size) + " value(s), but an earlier column has " +
                std::to_string(n) +
                " - every column in a columnar record must be the same length");
        }
        keys.emplace_back(key);

        // Sequential O(n) single-pass walk when the format provides one
        // (msgpack/CBOR/Ion/BEVE); fall back to indexed access only when it
        // doesn't (Flex/Zera today, both already genuinely O(1) per index,
        // so this fallback is never worse than before this fix).
        if constexpr (requires { value.elements(); }) {
            column_writers.push_back(
                [it = value.elements().begin()](W& out) mutable {
                    write_value(*it, out);
                    ++it;
                });
        } else {
            column_writers.push_back(
                [value, i = std::size_t{0}](W& out) mutable {
                    write_value(value[i], out);
                    ++i;
                });
        }
    };

    if constexpr (requires { v.mapEntries(); }) {
        for (auto&& entry : v.mapEntries()) note_column(entry.key, entry.value);
    } else {
        for (std::string_view k : v.mapKeys()) note_column(k, v[k]);
    }

    w.begin_array(n);
    for (std::size_t i = 0; i < n; ++i) {
        w.begin_map(keys.size());
        for (std::size_t c = 0; c < keys.size(); ++c) {
            w.key(keys[c]);
            column_writers[c](w);
        }
        w.end_map();
    }
    w.end_array();
}

// ==== collapse: array of row-objects -> columnar map =====================
template<class V, class W>
inline void write_collapsed_columnar(const V& v, W& w) {
    if (!v.isArray()) {
        throw std::runtime_error(
            "write_collapsed_columnar: root value must be an array of row-objects, "
            "not an object or scalar");
    }

    const std::size_t n = v.arraySize();
    if (n == 0) {
        w.begin_map(0);
        w.end_map();
        return;
    }

    // Column order/key set comes from row 0; every other row is validated
    // against it up front (same key count, same keys present) before any
    // output is written - binary Writers generally can't roll back a
    // partially-written document, so a mismatch found mid-emission would
    // leave a corrupt result.
    //
    // Validated via one sequential O(n) walk when the format provides one
    // (elements()) instead of the O(n) *linear-skip* v[i] re-done from
    // scratch for every row (an O(n^2) walk overall) - Flex/Zera fall back
    // to v[i], already genuinely O(1) per index.
    std::vector<std::string> keys;
    auto validate_row = [&](std::size_t i, auto&& row) {
        if (!row.isMap()) {
            throw std::runtime_error(
                "write_collapsed_columnar: row " + std::to_string(i) + " is not an object");
        }
        if (i == 0) {
            if constexpr (requires { row.mapEntries(); }) {
                for (auto&& entry : row.mapEntries()) keys.emplace_back(entry.key);
            } else {
                for (std::string_view k : row.mapKeys()) keys.emplace_back(k);
            }
            return;
        }
        std::size_t row_field_count = 0;
        if constexpr (requires { row.mapEntries(); }) {
            for (auto&& /*unused*/ _ : row.mapEntries()) (void)_, ++row_field_count;
        } else {
            for (auto&& /*unused*/ _ : row.mapKeys()) (void)_, ++row_field_count;
        }
        if (row_field_count != keys.size()) {
            throw std::runtime_error(
                "write_collapsed_columnar: row " + std::to_string(i) + " has " +
                std::to_string(row_field_count) + " field(s), but row 0 has " +
                std::to_string(keys.size()) +
                " - every row must have the same set of fields");
        }
        for (const auto& key : keys) {
            if (!row.contains(key)) {
                throw std::runtime_error(
                    "write_collapsed_columnar: row " + std::to_string(i) +
                    " is missing field \"" + key + "\" (present in row 0)");
            }
        }
    };

    if constexpr (requires { v.elements(); }) {
        std::size_t i = 0;
        for (auto&& row : v.elements()) validate_row(i++, row);
    } else {
        for (std::size_t i = 0; i < n; ++i) validate_row(i, v[i]);
    }

    // Column-major emission: for each key, one fresh sequential O(n) walk.
    // elements() is cheap to (re)construct - it only reads the array header,
    // not a full walk - so M separate O(n) walks cost O(n*m) total, not
    // O(n^2*m) as the original v[i][key] re-indexing (repeated per key, per
    // row) did.
    w.begin_map(keys.size());
    for (const auto& key : keys) {
        w.key(key);
        w.begin_array(n);
        if constexpr (requires { v.elements(); }) {
            for (auto&& row : v.elements()) write_value(row[key], w);
        } else {
            for (std::size_t i = 0; i < n; ++i) write_value(v[i][key], w);
        }
        w.end_array();
    }
    w.end_map();
}

// ==== Convenience: Reader -> destination Protocol, same pattern as
// translate<DstP>() in translate.hpp. ======================================

template<class DstP, class SrcV>
requires Protocol<DstP> && Reader<SrcV>
inline typename DstP::Deserializer expand_columnar(const SrcV& src) {
    using Root   = typename DstP::RootSerializer;
    using Writer = typename DstP::Serializer;

    Root   rs{};
    Writer w{rs};
    write_expanded_columnar(src, w);

    ZBuffer out = rs.finish();
    if constexpr (requires { out.to_vector_copy(); }) {
        return typename DstP::Deserializer(out.to_vector_copy());
    } else {
        return typename DstP::Deserializer(
            reinterpret_cast<const std::uint8_t*>(out.data()), out.size());
    }
}

template<class DstP, class SrcV>
requires Protocol<DstP> && Reader<SrcV>
inline typename DstP::Deserializer collapse_columnar(const SrcV& src) {
    using Root   = typename DstP::RootSerializer;
    using Writer = typename DstP::Serializer;

    Root   rs{};
    Writer w{rs};
    write_collapsed_columnar(src, w);

    ZBuffer out = rs.finish();
    if constexpr (requires { out.to_vector_copy(); }) {
        return typename DstP::Deserializer(out.to_vector_copy());
    } else {
        return typename DstP::Deserializer(
            reinterpret_cast<const std::uint8_t*>(out.data()), out.size());
    }
}

// ==== columnar_rows: zero-copy, single-pass row view over a columnar map ==
//
// expand_columnar<DstP>() above always *materializes*: it writes a full
// row-major document out through a Writer and hands back a fresh
// DstP::Deserializer parsing those bytes right back in. That's the right
// tool when the caller actually wants that new document. But a caller that
// only wants to visit each row's fields once - e.g. to feed them straight
// into some other per-row consumer - doesn't need the document in between;
// the write, immediately followed by a read of exactly what was just
// written, is a pure round-trip with no reader benefiting from it.
//
// columnar_rows(src) gives the same per-row field access directly over the
// *source* reader `src` - no Writer, no intermediate buffer, no second
// Deserializer. It applies the same validation as
// write_expanded_columnar()/expand_columnar() (every field an equal-length
// array; throws the same kind of message on malformed input) and the same
// O(n*m) column/row access pattern (each column resolved once up front,
// then walked sequentially via elements() when the protocol provides it -
// see write_expanded_columnar's comment above for why that matters), just
// without ever writing the expanded form out.
//
// Usage:
//   auto rows = zerialize::columnar_rows(reader);   // reader: a columnar-shaped Reader
//   for (auto&& row : rows) {
//       // row.isMap() == true; row.mapKeys() / row[key] / row.mapEntries()
//       // expose that one row's fields, same as a normal row-shaped Reader.
//   }
//
// `rows` is single-pass and forward-only: `row` is a live view of the
// *current* row only, valid until the loop advances past it - the same
// constraint elements() views already have elsewhere in this file. Reading
// the same row's fields more than once before advancing is fine.
namespace detail {

// Per-column state needed to produce "this column's value for the current
// row, then move on to the next row" - specialized on whether CV (the
// concrete per-column value type) provides a sequential elements() walk.
// A plain std::conditional_t can't be used here: the elements()-based
// specialization's Iter alias isn't a valid type at all for a CV that has
// no elements() (e.g. Flex/Zera), and std::conditional_t requires both
// branches to be well-formed regardless of which is selected. Partial
// specialization sidesteps that - only the selected specialization's body
// is ever instantiated.
template<class CV, bool HasElements>
struct columnar_column_state;

template<class CV>
struct columnar_column_state<CV, true> {
    using Iter = decltype(std::declval<const CV&>().elements().begin());
    std::vector<Iter> iters;

    // Takes col by value (moved in by the caller - see ColumnarRows's
    // note_column) rather than const&: some protocols' value types are
    // move-only, not copyable (e.g. JSON's JsonDeserializer), so this needs
    // to work without ever invoking a copy constructor. Only the iterator
    // derived from col is kept - col itself is discarded once init returns.
    void init(CV col) { iters.push_back(col.elements().begin()); }
    CV read_and_advance(std::size_t col_idx, std::size_t /*row*/) {
        CV v = *iters[col_idx];
        ++iters[col_idx];
        return v;
    }
};

template<class CV>
struct columnar_column_state<CV, false> {
    std::vector<CV> columns;

    void init(CV col) { columns.push_back(std::move(col)); }
    CV read_and_advance(std::size_t col_idx, std::size_t row) {
        return columns[col_idx][row];
    }
};

} // namespace detail

template<class V>
class ColumnarRows {
public:
    // The value type a column resolves to - whatever V's own subscript
    // operator returns (e.g. MsgPackDeserializer for MsgPack, FlexValue for
    // Flex). Every column of one ColumnarRows<V> shares this single
    // concrete type (they're all fields of the same source document), so
    // per-column state needs no type erasure, unlike write_expanded_columnar's
    // std::function-based column_writers (which type-erase across a
    // *destination* Writer type instead).
    using ColumnValue = std::remove_cvref_t<
        decltype(std::declval<const V&>()[std::declval<std::string_view>()])>;

    explicit ColumnarRows(const V& src) {
        if (!src.isMap()) {
            throw std::runtime_error(
                "columnar_rows: root value must be an object (columnar record), "
                "not an array or scalar");
        }

        auto note_column = [&](std::string_view key, auto&& value) {
            if (!value.isArray()) {
                throw std::runtime_error(
                    "columnar_rows: field \"" + std::string(key) + "\" is not an array - "
                    "every field of a columnar record must be an array of per-row values");
            }
            const std::size_t size = value.arraySize();
            if (keys_.empty()) {
                n_ = size;
            } else if (size != n_) {
                throw std::runtime_error(
                    "columnar_rows: column \"" + std::string(key) + "\" has " +
                    std::to_string(size) + " value(s), but an earlier column has " +
                    std::to_string(n_) +
                    " - every column in a columnar record must be the same length");
            }
            keys_.emplace_back(key);
            state_.init(std::move(value));
        };

        if constexpr (requires { src.mapEntries(); }) {
            for (auto&& entry : src.mapEntries()) note_column(entry.key, entry.value);
        } else {
            for (std::string_view k : src.mapKeys()) note_column(k, src[k]);
        }

        // key_views_ is built only now, once keys_ is done growing - a
        // string_view taken mid-loop would dangle the moment keys_ (a
        // vector<string>) reallocates and moves its elements.
        key_views_.reserve(keys_.size());
        for (const auto& k : keys_) key_views_.push_back(k);

        if (n_ > 0) advance();
    }

    std::size_t size() const { return n_; }

    // ---- "current row" Reader-like surface ----
    bool isNull()   const { return false; }
    bool isBool()   const { return false; }
    bool isInt()    const { return false; }
    bool isUInt()   const { return false; }
    bool isFloat()  const { return false; }
    bool isString() const { return false; }
    bool isBlob()   const { return false; }
    bool isMap()    const { return true; }
    bool isArray()  const { return false; }

    [[noreturn]] std::int8_t      asInt8()       const { scalar_fail(); }
    [[noreturn]] std::int16_t     asInt16()      const { scalar_fail(); }
    [[noreturn]] std::int32_t     asInt32()      const { scalar_fail(); }
    [[noreturn]] std::int64_t     asInt64()      const { scalar_fail(); }
    [[noreturn]] std::uint8_t     asUInt8()      const { scalar_fail(); }
    [[noreturn]] std::uint16_t    asUInt16()     const { scalar_fail(); }
    [[noreturn]] std::uint32_t    asUInt32()     const { scalar_fail(); }
    [[noreturn]] std::uint64_t    asUInt64()     const { scalar_fail(); }
    [[noreturn]] float            asFloat()      const { scalar_fail(); }
    [[noreturn]] double           asDouble()     const { scalar_fail(); }
    [[noreturn]] std::string      asString()     const { scalar_fail(); }
    [[noreturn]] std::string_view asStringView() const { scalar_fail(); }
    [[noreturn]] bool             asBool()       const { scalar_fail(); }
    [[noreturn]] std::span<const std::byte> asBlob() const { scalar_fail(); }

    std::size_t arraySize() const { scalar_fail(); }
    [[noreturn]] ColumnValue operator[](std::size_t) const { scalar_fail(); }

    std::span<const std::string_view> mapKeys() const { return key_views_; }

    bool contains(std::string_view key) const { return find_index(key).has_value(); }

    const ColumnValue& operator[](std::string_view key) const {
        auto idx = find_index(key);
        if (!idx) {
            throw std::runtime_error(
                "columnar_rows: no such column \"" + std::string(key) + "\"");
        }
        return current_[*idx];
    }

    struct Entry { std::string_view key; const ColumnValue& value; };
    class EntriesView {
    public:
        explicit EntriesView(const ColumnarRows& self) : self_(&self) {}
        struct iterator {
            const ColumnarRows* self;
            std::size_t i;
            Entry operator*() const { return Entry{self->key_views_[i], self->current_[i]}; }
            iterator& operator++() { ++i; return *this; }
            friend bool operator==(const iterator& a, const iterator& b) { return a.i == b.i; }
        };
        iterator begin() const { return iterator{self_, 0}; }
        iterator end()   const { return iterator{self_, self_->keys_.size()}; }
    private:
        const ColumnarRows* self_;
    };
    EntriesView mapEntries() const { return EntriesView(*this); }

    // ---- forward, single-pass iteration over rows ----
    struct iterator {
        using iterator_category = std::input_iterator_tag;
        using value_type        = ColumnarRows;
        using difference_type   = std::ptrdiff_t;
        using reference         = ColumnarRows&;
        using pointer           = ColumnarRows*;

        ColumnarRows* self = nullptr;
        std::size_t pos = 0;

        reference operator*() const { return *self; }
        iterator& operator++() {
            ++pos;
            if (pos < self->n_) self->advance();
            return *this;
        }
        void operator++(int) { ++(*this); }
        friend bool operator==(const iterator& a, const iterator& b) { return a.pos == b.pos; }
    };
    iterator begin() { return iterator{this, 0}; }
    iterator end()   { return iterator{this, n_}; }

private:
    [[noreturn]] static void scalar_fail() {
        throw std::runtime_error(
            "columnar_rows: row is an object; scalar/array accessors don't apply");
    }

    std::optional<std::size_t> find_index(std::string_view key) const {
        for (std::size_t i = 0; i < key_views_.size(); ++i) {
            if (key_views_[i] == key) return i;
        }
        return std::nullopt;
    }

    void advance() {
        // Not all protocols' column-value types are default-constructible
        // or copy-constructible (JSON's JsonDeserializer is move-only, for
        // instance), so current_ can't be pre-sized and then assigned into.
        // The first call (priming row 0, from the constructor) instead
        // grows current_ one push_back() at a time from freshly-constructed
        // prvalues; every later call move-assigns into the now-correctly-
        // sized vector.
        const bool priming = current_.empty();
        for (std::size_t c = 0; c < keys_.size(); ++c) {
            ColumnValue v = state_.read_and_advance(c, row_);
            if (priming) current_.push_back(std::move(v));
            else current_[c] = std::move(v);
        }
        ++row_;
    }

    static constexpr bool kHasElements = requires (const ColumnValue& cv) { cv.elements(); };

    std::vector<std::string> keys_;
    std::vector<std::string_view> key_views_;
    std::vector<ColumnValue> current_;
    detail::columnar_column_state<ColumnValue, kHasElements> state_;
    std::size_t n_ = 0;
    std::size_t row_ = 0;
};

template<class SrcV>
requires Reader<SrcV>
inline ColumnarRows<SrcV> columnar_rows(const SrcV& src) {
    return ColumnarRows<SrcV>(src);
}

} // namespace zerialize
