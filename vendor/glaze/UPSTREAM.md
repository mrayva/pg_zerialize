# Vendored glaze provenance

The vendored source is synchronized with:

- Repository: <https://github.com/stephenberry/glaze>
- Tag: `v9.1.0` (commit `43b175e`), the version vendor/zerialize's own build pins
- License: MIT (`LICENSE` in this directory)

Bumped from `v8.3.0` by the Updating steps below: the used-header set is now 65 files (one new,
`glaze/simd/structural.hpp`; none dropped). v9.1.0's `chrono.hpp` was largely rewritten (UTC-clock
support, seven `using namespace std::chrono` scopes instead of two), so the local patch was
reapplied by compiling rather than by porting the old diff: the build again failed on exactly two
bare `floor<days>(...)` calls (`write_iso_time_point`'s offset path and its `year_month_day`
path), now qualified as below. The Makefile now makes `pg_zerialize.o` depend on every vendored
header - without that, replacing the headers left a stale object that `make` considered up to
date, which hid these errors at first. Verified: full REGRESS suite (30/30), the isolation test,
`test_pg_zerialize.sql`, and an SQL-level BEVE fuzz pass.

Earlier: bumped from `v8.0.0` (found stale during a dependency-freshness audit). Recomputed the used-header
set per the Updating steps below rather than diffing the old one: it changed release to release
as warned - `glaze/tuplet/tuple.hpp` was replaced by `glaze/core/tuple.hpp`, and a new
`glaze/util/attributes.hpp` dependency appeared (63 -> 64 files). Re-verified the local patch
below still applies at the same two lines in the new `chrono.hpp` (upstream's surrounding code at
that scope is otherwise unchanged between the two tags) and re-ran the full
`using namespace std::chrono` grep sweep across the new 64-file set per the "when updating" note -
still only the same two call sites need qualifying. Verified: full REGRESS suite green, 29/29.

## Why glaze is vendored (not apt) and pruned

`vendor/zerialize/include/zerialize/protocols/beve.hpp` needs glaze's
zero-copy "lazy BEVE" reader (`glaze/beve/lazy.hpp`), which zerialize itself
pins at v8.0.0. The apt package `libglaze-dev` (5.5.4-1 on Ubuntu
24.04/25.10 as of 2026-08) is a materially older release that predates that
reader entirely -- it has no `glaze/beve/lazy.hpp` at all -- so it can't be
substituted the way `libjsoncons-dev` was for BSON. Glaze has to be vendored
from source instead, same as `vendor/zerialize` itself.

Glaze v8.0.0's full source is 255 headers / 4.9MB, but
`glaze/beve/lazy.hpp` only transitively includes 63 of them (1.5MB) --
confirmed via `g++ -std=c++23 -H` dependency tracing against a clean
checkout. Only those 63 files are vendored here, following the precedent
set by `vendor/zerialize/UPSTREAM.md`: "compare the fork against this
directory and reapply these changes deliberately. Do not replace the
vendored tree wholesale."

## Local patch

- `include/glaze/core/chrono.hpp` (`write_iso_time_point`): two calls read
  `floor<days>(...)` / `floor<Duration>(...)` unqualified, relying on
  `using namespace std::chrono;` earlier in the function. PostgreSQL's
  `utils/datetime.h` (pulled in by `pg_zerialize.cpp` before any of this)
  declares `extern PGDLLIMPORT const char *const days[]` at global scope --
  a real symbol, not a macro, so `#undef` doesn't apply the way it does for
  `INVALID` (see `pg_zerialize.cpp`'s own `#undef INVALID` comment). With
  both `::days` (PostgreSQL's array) and `std::chrono::days` (the duration
  type, injected by the using-directive) visible, unqualified `days`
  resolves to PostgreSQL's array instead of the duration type, and
  `floor<days>` fails to parse as a template-id at all -- not just picks
  the wrong overload. Fixed by fully qualifying both call sites as
  `std::chrono::floor<std::chrono::days>(...)` (in v9.1.0: the
  `const auto dp = ...` line and the `const year_month_day ymd{...}` line). Confirmed via a
  repo-wide grep that no other vendored file references `days` or
  PostgreSQL's other datetime.h globals (`months`) unqualified. When
  updating glaze, recheck this: grep the newly-vendored files for bare
  `days`/`months`/`weeks`/`years` inside any `using namespace std::chrono`
  scope.

## Updating

To bump to a newer glaze release:

1. Clone the new tag somewhere scratch, e.g. `git clone --depth 1 --branch
   vX.Y.Z https://github.com/stephenberry/glaze.git`.
2. Recompute the used-header set: compile a translation unit that only
   `#include <glaze/beve/lazy.hpp>` with `g++ -std=c++23 -I<scratch>/include
   -H -c minimal.cpp -o /dev/null 2>&1 | grep '<scratch-path>' | awk '{print
   $NF}' | sort -u` and copy exactly that file list into
   `vendor/glaze/include/`, preserving directory structure. The set can
   change release to release (glaze's internal includes aren't stable), so
   don't just diff-and-patch the old file list.
3. Confirm the full extension still builds and `make installcheck` passes
   under `-std=c++23` before committing.
