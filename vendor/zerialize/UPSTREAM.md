# Vendored zerialize provenance

The vendored source is synchronized with:

- Repository: <https://github.com/mrayva/zerialize> (fork of
  <https://github.com/colinator/zerialize>)
- Commit: `b99bc1e` (upstream: `BEVE: reject truncated documents instead of
  decoding them partially`)
- Commit date: 2026-12-15
- Only `include/` is synchronized; the other top-level files here are an
  older snapshot that isn't compiled.

Bumped from `6e9d417` (2026-08-27) for the reader hardening that came out of
an audit of zerialize against untrusted input (libFuzzer + review; see the
fork's CHANGELOG, "Unreleased"): a nesting limit, bounds/overflow fixes in
every protocol's reader (MsgPack, CBOR, BSON, Flex, Zera, Ion, BEVE), Flex
buffer verification, Zera graph validation, and BEVE rejecting truncated
documents (which used to decode as partial maps and `""` strings). This
extension decodes untrusted `bytea` with those readers (`*_to_jsonb`,
`*_populate_record(set)`), so the fixes apply here directly.

How the merge was done:

- Files with no local patch (`beve.hpp`, `ion.hpp`, `json.hpp`,
  `translate.hpp`, `BEVE.md`, ...) and the new `limits.hpp`: copied
  verbatim.
- Locally patched files (`bson.hpp`, `cbor.hpp`, `flex.hpp`,
  `msgpack.hpp`, `zera.hpp`): three-way merged (`git merge-file`, base
  `6e9d417`). Every conflict was between this extension's writer patches
  and upstream reader changes: kept the local writers (CBOR's RFC 8949
  encoder, the MsgPack raw-append writer, Flex builder flags), took
  upstream's readers. After the merge the local diff against upstream is
  writer-side only, the same size as before.
- `ZERIALIZE_MAX_DEPTH` is set to 10000 in the Makefile. zerialize's
  default of 128 is a backstop for callers without their own guard; here
  every recursive decoder already stops at PostgreSQL's stack-depth limit,
  and at 128 MessagePack documents nested more than ~64 object/array pairs
  deep (which jsonb accepts, and which this extension decoded before) were
  rejected.
- Verified: REGRESS 30/30 and the isolation test, on the normal build and
  on an AddressSanitizer/UBSan build; SQL-level mutation fuzzing of every
  `*_to_jsonb`/`*_populate_record(set)` under ASan.

Previous bump (`32d04de` -> `6e9d417`):

Bumped from the previous pin, `32d04de942b4b7c87dba358d97d7346ef9769cfd`
(2026-08-14, found stale during a broader dependency-freshness audit -
13 days / 9 commits behind). Scope of the bump (`git diff --stat
32d04de..6e9d417` in the fork):

- **New files, added verbatim**: `include/zerialize/raw_copy.hpp` (the
  `raw_copy_compatible<V,W>` trait) and `include/zerialize/columnar.hpp`
  (`expand_columnar()`/`collapse_columnar()` - this extension's own
  `rows_to_<fmt>_columnar()` produces exactly the columnar shape
  `collapse_columnar()` expects, per that file's own header comment).
- **Verbatim file replacements** (no local patch to preserve):
  `translate.hpp` (write_value()'s new raw-copy fast path, gated by
  `raw_copy_compatible<V,W>` and an optional per-value `raw_copy_safe()`
  escape hatch, plus `mapEntries()`/`elements()` single-pass iteration
  where a protocol provides them - both `if constexpr`-gated, so
  protocols without them keep working via the old O(n^2) fallback),
  `zerialize.hpp` (one new `#include`), `beve.hpp`, `json.hpp` (unused by
  this extension, kept vendored for tree consistency).
- **Locally-patched files, reapplied by hand** (each diff against `32d04de`
  was purely additive on the reader side, non-overlapping with this
  extension's own writer-side local patches - see below):
  - `msgpack.hpp`: added `MsgPackSerializer::raw(bytes)` and
    `raw_copy_compatible<MsgPackDeserializer, MsgPackSerializer> = true`.
    Upstream's own `raw()` targets the packer-based writer this extension
    replaced; adapted here to route through the existing
    `rs_->write_raw(bytes)` raw-append primitive `key_preencoded()`/
    `begin_map_preencoded()` already use, instead of copying upstream's
    `pk_.callback(...)` body verbatim (which doesn't exist in this
    extension's hand-rolled writer at all).
  - `cbor.hpp`: added `CborDeserializer::mapEntries()`/`elements()` (O(n)
    single-pass key+value / element iteration, vs. `operator[]`'s O(n)
    re-scan-per-call) verbatim - reader-only, doesn't touch this
    extension's replaced RFC 8949 writer.
  - `zera.hpp`: added `ZeraViewBase::mapEntries()` verbatim - reader-only,
    doesn't touch this extension's preencoded-key-writer patch.
- **Verified**: full REGRESS suite (29/29, incl. `pg_zerialize_columnar`
  and every format's own builder/deserialization tests) green after the
  merge and a `make && make install && make installcheck` cycle.

`f0f07a1` adds one thing on top of `13f6383`: `mapEntries()` on
`MsgPackDeserializer`/`IonDeserializer`/`BsonDeserializer`/`BeveDeserializer`
(single-pass key+value iteration, vs. `mapKeys()` + `operator[](key)`'s
O(n) re-scan per lookup). Found while auditing this extension's own
`reader_value_to_json`/`msgpack_reader_to_json` (`pg_zerialize.cpp`) for an
O(n^2) map-decode pattern in a per-row hot path, fixed locally here first
(verified: all 28 REGRESS tests, ~3.5x on a 200-key object), then ported
upstream and pulled back in as that bump.

`32d04de` does the same thing for array decoding: adds `elements()` (single-
pass element iteration vs. `arraySize()` + `operator[](idx)`'s O(n) re-scan
per lookup) to the same four deserializers. Same discover-fix-port-back
cycle (verified: ~2.9x on a 300-element array; BEVE typed numeric/string
arrays and empty/nested/heterogeneous arrays spot-checked across all four
formats). For BEVE, `elements()` only speeds up generic (heterogeneous)
arrays -- numeric typed arrays already had true O(1) `operator[]` access
via glz's fixed-element-width pointer math, and glz's own iterator doesn't
tag typed-array elements it yields, so `elements()` falls back to
per-index access for those (no worse than before).

So, once again: `ion.hpp`/`bson.hpp`/`beve.hpp` are vendored verbatim with
no local patch, and `msgpack.hpp`'s reader-side `mapEntries()`/`elements()`
additions are upstream-identical too (its writer remains locally patched,
see below, unaffected by either change since both are reader-only).

Bumped from the previous pin, `32d9d9447c9ce725ba0ea9d1a5d25005066a0cd8`
(2026-08-04): that bump added `include/zerialize/protocols/ion.hpp` and
`bson.hpp` (plus their `Ion.md`/`BSON.md` docs) to this tree — both are new
files upstream, so the patches below (all against `cbor.hpp`/`msgpack.hpp`/
`zera.hpp`/`flex.hpp`/`zbuffer.hpp`) needed no rework: `git diff 32d9d944
13f6383 --stat` in the fork shows zero changes to any of those five files
between the two pins. `include/zerialize/protocols/beve.hpp` was
deliberately NOT vendored in that bump — it requires a C++23 compiler
(this extension targeted C++20 at the time) and pulls in glaze, a separate,
larger change taken on its own afterward: see the `beve.hpp`/glaze entry
below and `vendor/glaze/UPSTREAM.md`.

The fork carries these bug fixes on top of upstream commit `aedaaf2` (the
commit this vendor tree previously tracked):

- OOB reads in the MessagePack parser (`mp_skip`, `str_info`, `bin_info`,
  `arr_info`, `map_info`) on truncated input.
- OOB reads in the CBOR parser (float payload, map-key, and container
  truncation checks) and in the Flex string/key writer (non-null-terminated
  `string_view` passed to `flexbuffers::Builder::String`/`Key`).
- UB from a null `memcpy` source in `zera::RootSerializer::finish()` when the
  environment or arena buffer is empty, plus null-pointer `memcmp`/`memcpy`
  guards elsewhere in `zera`, `eigen`, and `xtensor`.
- `fixed_string::c_str()` returning the wrong pointer.
- An exception-safety leak in `json::RootSerializer`.

`pg_zerialize` carries local serialization hot-path changes in:

- `include/zerialize/protocols/flex.hpp`: disables key/string sharing.
- `include/zerialize/protocols/msgpack.hpp`: replaces the msgpack-c packer
  writer with a direct raw-append encoder, and adds preencoded map/key
  writers.
- `include/zerialize/protocols/zera.hpp`: adds a preencoded key writer.
- `include/zerialize/zbuffer.hpp`: includes `<memory>` for owned buffers
  (this fix landed upstream in the fork; kept here for clarity).
- `include/zerialize/protocols/cbor.hpp`: replaces the jsoncons-based
  `RootSerializer`/`Serializer` with a direct RFC 8949 byte encoder. At the
  time this was written, upstream's CBOR writer's jsoncons dependency
  wasn't vendored anywhere in this tree and (it was believed) had no apt
  package, so every build of this extension failed before this change
  (confirmed via this repo's CI history). The hand-rolled encoder removes
  that dependency entirely; `CborDeserializer` (used by `cbor_to_jsonb`) is
  untouched. Note: as of the 2026-08-13 bump, `libjsoncons-dev` turned out
  to be apt-installable after all (verified on Ubuntu 24.04/25.10) and is
  now a build dependency anyway for `bson.hpp`'s writer (see below) — but
  this hand-rolled CBOR encoder is being left as-is rather than reverted,
  since it works and reverting isn't in scope here.
- `include/zerialize/protocols/bson.hpp` and `ion.hpp`: vendored verbatim,
  unmodified, from the fork. `ion.hpp` is genuinely dependency-free.
  `bson.hpp`'s reader is hand-rolled and dependency-free; its writer wraps
  `jsoncons::bson::bson_bytes_encoder`, so `libjsoncons-dev` is now a build
  dependency of this extension (see `.github/workflows/ci.yml` and
  `README.md`'s Requirements section).
- `include/zerialize/protocols/beve.hpp`: vendored verbatim, unmodified,
  from the fork (2026-08-14). Wraps glaze's zero-copy `lazy_beve_document`/
  `lazy_beve_view` for the reader; the writer is zerialize's own hand-rolled
  code, no glaze dependency there. Requires `-std=c++23` (this extension's
  `PG_CPPFLAGS` was bumped from `-std=c++20`) and glaze (v8.3.0 here; the
  fork itself pins v9.1.0), vendored
  under `vendor/glaze/` — see `vendor/glaze/UPSTREAM.md` for why that's
  vendored from source rather than via apt, and why only a pruned subset of
  glaze is included.

When updating, compare the fork against this directory and reapply these
changes deliberately. Do not replace the vendored tree wholesale.
