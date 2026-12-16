# pg_zerialize Makefile

MODULE_big = pg_zerialize
OBJS = pg_zerialize.o

EXTENSION = pg_zerialize
DATA = pg_zerialize--1.0.sql pg_zerialize--1.1.sql pg_zerialize--1.2.sql \
	pg_zerialize--1.3.sql pg_zerialize--1.4.sql pg_zerialize--1.5.sql \
	pg_zerialize--1.6.sql pg_zerialize--1.7.sql pg_zerialize--1.8.sql \
	pg_zerialize--1.9.sql pg_zerialize--1.10.sql pg_zerialize--1.11.sql \
	pg_zerialize--1.12.sql pg_zerialize--1.13.sql pg_zerialize--1.14.sql \
	pg_zerialize--1.0--1.1.sql pg_zerialize--1.1--1.2.sql \
	pg_zerialize--1.2--1.3.sql pg_zerialize--1.3--1.4.sql \
	pg_zerialize--1.4--1.5.sql pg_zerialize--1.5--1.6.sql \
	pg_zerialize--1.6--1.7.sql pg_zerialize--1.7--1.8.sql \
	pg_zerialize--1.8--1.9.sql pg_zerialize--1.9--1.10.sql \
	pg_zerialize--1.10--1.11.sql pg_zerialize--1.11--1.12.sql \
	pg_zerialize--1.12--1.13.sql pg_zerialize--1.13--1.14.sql
REGRESS = pg_zerialize pg_zerialize_core pg_zerialize_parity pg_zerialize_cache pg_zerialize_deterministic pg_zerialize_builders pg_zerialize_builders_semantics pg_zerialize_cbor_builders pg_zerialize_zera_builders pg_zerialize_flex_builders pg_zerialize_ion_builders pg_zerialize_bson_builders pg_zerialize_beve_builders pg_zerialize_semantics_exhaustive pg_zerialize_nested_composites pg_zerialize_multidimensional_arrays pg_zerialize_array_no_nulls pg_zerialize_numeric_policy pg_zerialize_deserialization pg_zerialize_flex_deserialization pg_zerialize_cbor_deserialization pg_zerialize_zera_deserialization pg_zerialize_ion_deserialization pg_zerialize_bson_deserialization pg_zerialize_beve_deserialization pg_zerialize_populate_record pg_zerialize_populate_recordset pg_zerialize_columnar pg_zerialize_columnar_agg pg_zerialize_upgrade pg_zerialize_untrusted_input pg_zerialize_cancel
ISOLATION = pg_zerialize_schema_cache_invalidation

# C++ compilation flags
#
# -std=c++23 (bumped from c++20): required by beve.hpp, which uses glaze's
# zero-copy lazy BEVE reader (vendor/glaze; see vendor/glaze/UPSTREAM.md and
# vendor/zerialize/UPSTREAM.md for why glaze can't come from apt). Verified
# the rest of this file compiles unchanged under c++23 before bumping.
#
# jsoncons (vendor/jsoncons, used by bson.hpp's writer) is vendored for the
# same reason glaze is: libjsoncons-dev isn't apt-installable on the
# Ubuntu release CI actually runs on -- see vendor/jsoncons/UPSTREAM.md.
#
# ZERIALIZE_MAX_DEPTH=10000: zerialize's readers stop at 128 nesting levels
# by default, as a stack-overflow backstop. Every recursive decoder in this
# extension already stops at PostgreSQL's own stack-depth limit, and 128
# would reject deep documents jsonb accepts (see
# vendor/zerialize/UPSTREAM.md).
PG_CPPFLAGS = -std=c++23 -fPIC -DZERIALIZE_MAX_DEPTH=10000 -Ivendor/zerialize/include -Ivendor/glaze/include -Ivendor/jsoncons/include
SHLIB_LINK = -lstdc++ -lflatbuffers

# Use C++ compiler
CC = g++
CXX = g++

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

# PGXS links MODULE_big with the C driver; avoid passing C-only warning flags
# from PostgreSQL's build into that link. C++ compilation uses CXXFLAGS below.
override CFLAGS :=

# Compile C++ with PostgreSQL's release, warning, and hardening flags.
%.o: %.cpp
	$(CXX) $(CXXFLAGS) $(CPPFLAGS) -c -o $@ $<

# Rebuild when any vendored header changes (a vendor bump otherwise leaves a
# stale pg_zerialize.o that `make` considers up to date).
VENDOR_HEADERS := $(shell find vendor -name '*.hpp' -o -name '*.h' -o -name '*.ipp')
pg_zerialize.o pg_zerialize.bc: $(VENDOR_HEADERS)

.PHONY: bench bench-quick bench-isolated bench-isolated-quick bench-numeric-float semantic-check

semantic-check:
	python3 test/semantic_roundtrip.py

bench:
	./bench/run_microbench.sh

bench-quick:
	RUNS=3 WARMUP=1 ./bench/run_microbench.sh

bench-isolated:
	./bench/run_microbench_isolated.sh

bench-isolated-quick:
	RUNS=3 WARMUP=1 ./bench/run_microbench_isolated.sh

bench-numeric-float:
	./bench/run_numeric_float_bench.sh
