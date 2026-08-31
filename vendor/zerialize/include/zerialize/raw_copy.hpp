#pragma once

namespace zerialize {

/*
 * raw_copy.hpp
 * ------------
 * A single opt-in customization point: `raw_copy_compatible<V, W>`.
 *
 * write_value(v, w) (translate.hpp) normally bridges a Reader `v` to a
 * Writer `w` by decoding v (isInt()/asInt64(), isString()/asStringView(),
 * ...) and re-encoding through w (w.int64(), w.string(), ...). When V and W
 * are Reader/Writer of the *exact same* wire format, that's wasted work:
 * v's bytes are already a complete, valid encoding of the value in w's own
 * format, so they can be copied straight through instead of decoded and
 * immediately re-encoded back into (numerically, if not always
 * byte-identically) the same thing.
 *
 * This header only declares the trait, defaulted to false - it deliberately
 * knows nothing about any specific protocol, so adding a new protocol never
 * requires touching it. A protocol opts in for *itself*, next to its own
 * Serializer/Deserializer definitions (see msgpack.hpp's
 * `raw_copy_compatible<MsgPackDeserializer, MsgPackSerializer>`
 * specialization for the pattern), by also giving its Deserializer a
 * `raw_view()` returning that value's raw encoded bytes and its Serializer a
 * matching `raw(bytes)` that appends them verbatim.
 *
 * Only ever specialize this true for a (Reader, Writer) pair from the same
 * protocol - V's raw bytes are only valid as W's output if W's format is
 * the one that encoded them to begin with. Specializing it for a mismatched
 * pair silently emits garbage, not a graceful failure.
 *
 * Some protocols can represent a *value* that has no corresponding
 * contiguous byte range at all - e.g. BEVE's lazy view can synthesize a
 * string/number view out of one element of a typed array on the fly, purely
 * in memory, with nothing in the source document that is that value's own
 * encoded bytes. For those, `raw_copy_compatible` alone (a compile-time,
 * per-type decision) isn't enough - write_value() also checks for an
 * optional per-*value* escape hatch: if V provides
 * `bool raw_copy_safe() const`, write_value() only takes the raw_view()
 * path when it returns true, falling back to the normal decode/re-encode
 * path otherwise. A Reader with no such method (most of them) is assumed
 * always safe, matching today's unconditional behavior.
 */
template<class V, class W>
inline constexpr bool raw_copy_compatible = false;

} // namespace zerialize
