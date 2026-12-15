#pragma once

#include <cstddef>
#include <string>

#include <zerialize/errors.hpp>

namespace zerialize {

/*
 * limits.hpp
 * ----------
 * Limits applied to untrusted input.
 *
 * ZERIALIZE_MAX_DEPTH bounds container nesting (maps and arrays inside each
 * other). Every recursive walk in zerialize - write_value()/translate(), and
 * each protocol reader's own skip/validation code - throws
 * DeserializationError past this depth instead of recursing further. Without
 * it, a payload of a few hundred kilobytes (MsgPack spends one byte per
 * level) nests deep enough to overflow the stack, and walks that re-skip
 * each subtree at every level take time quadratic in the depth.
 *
 * 128 is far above what real records use and well inside an 8 MB stack.
 * Define ZERIALIZE_MAX_DEPTH before including zerialize to change it.
 */
#ifndef ZERIALIZE_MAX_DEPTH
#define ZERIALIZE_MAX_DEPTH 128
#endif

inline constexpr std::size_t kMaxDepth = ZERIALIZE_MAX_DEPTH;

inline void check_depth(std::size_t depth) {
    if (depth > kMaxDepth) {
        throw DeserializationError("zerialize: nesting deeper than ZERIALIZE_MAX_DEPTH (" +
                                   std::to_string(kMaxDepth) + ")");
    }
}

} // namespace zerialize
