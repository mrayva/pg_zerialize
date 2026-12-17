/*
 * pg_zerialize.cpp
 * PostgreSQL extension for converting rows to binary formats using zerialize
 * Starting with FlexBuffers support
 */

extern "C" {
#include "postgres.h"
#include "miscadmin.h"
#include "fmgr.h"
#include "funcapi.h"
#include "catalog/pg_type.h"
#include "catalog/pg_enum.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/array.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "utils/jsonb.h"
#include "utils/fmgrprotos.h"
#include "utils/timestamp.h"
#include "access/tupdesc.h"
#include "access/htup_details.h"
#include "access/xact.h"
#include "executor/spi.h"
#include "utils/tuplestore.h"
#include "utils/syscache.h"
#include "utils/typcache.h"
#include "utils/inval.h"
#include "utils/inet.h"
#include "utils/guc.h"
#include "utils/uuid.h"
#include "storage/itemptr.h"
#include "mb/pg_wchar.h"

#ifdef PG_MODULE_MAGIC
PG_MODULE_MAGIC;
#endif

/* Builtin final functions used by custom MsgPack aggregate wrappers. */
Datum jsonb_agg_finalfn(PG_FUNCTION_ARGS);
Datum jsonb_object_agg_finalfn(PG_FUNCTION_ARGS);
}

// utils/datetime.h (pulled in above) #defines INVALID "invalid" as a bare
// text macro; glaze/forward.hpp (via beve.hpp, included below) declares an
// unrelated `inline constexpr std::uint32_t INVALID = 0` at namespace
// scope, and the macro clobbers that declaration into a syntax error. This
// file never uses PostgreSQL's INVALID macro itself, so it's safe to drop
// once its only legitimate use (parsing PG_MODULE_MAGIC/date-time internals
// above) is done.
#undef INVALID

// utils/c.h (pulled in above, via postgres.h) #defines gettext/dgettext/
// ngettext/dngettext as bare macro stubs when the server was built without
// NLS support (ENABLE_NLS undefined -- true for a plain from-source build
// with no --enable-nls). One of the C++ standard headers or vendored
// libraries below transitively includes <libintl.h>, whose real function
// declarations (e.g. `extern char *dngettext(const char *, const char *,
// const char *, unsigned long)`) get mangled by the macro substitution
// into invalid syntax. This file never calls PostgreSQL's translation
// macros, so it's safe to drop them once their legitimate use above is done.
#undef gettext
#undef dgettext
#undef ngettext
#undef dngettext

#include <vector>
#include <deque>
#include <string>
#include <string_view>
#include <cstring>
#include <array>
#include <exception>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <type_traits>
#include <cmath>
#include <system_error>
#include <charconv>
#include <bit>
#include <limits>
#include <fast_float/fast_float.h>
#include <zerialize/zerialize.hpp>
#include <zerialize/protocols/flex.hpp>
#include <zerialize/protocols/msgpack.hpp>
#include <zerialize/protocols/cbor.hpp>
#include <zerialize/protocols/zera.hpp>
#include <zerialize/protocols/ion.hpp>
#include <zerialize/protocols/bson.hpp>
#include <zerialize/protocols/beve.hpp>
#include <zerialize/dynamic.hpp>
#include <zerialize/internals/base64.hpp>

namespace z = zerialize;

enum NumericFloatBackend {
    NUMERIC_FLOAT_POSTGRES = 0,
    NUMERIC_FLOAT_FAST_FLOAT = 1,
};

enum NumericEncoding {
    NUMERIC_ENCODING_FLOAT64 = 0,
    NUMERIC_ENCODING_TAGGED_DECIMAL = 1,
};

static int numeric_float_backend = NUMERIC_FLOAT_FAST_FLOAT;
static int numeric_encoding = NUMERIC_ENCODING_FLOAT64;

static const config_enum_entry numeric_float_backend_options[] = {
    {"postgres", NUMERIC_FLOAT_POSTGRES, false},
    {"fast_float", NUMERIC_FLOAT_FAST_FLOAT, false},
    {nullptr, 0, false},
};

static const config_enum_entry numeric_encoding_options[] = {
    {"float64", NUMERIC_ENCODING_FLOAT64, false},
    {"tagged_decimal", NUMERIC_ENCODING_TAGGED_DECIMAL, false},
    {nullptr, 0, false},
};

/*
 * Forward declarations
 */
extern "C" {
    void _PG_init(void);

    // Single record functions
    Datum row_to_flexbuffers(PG_FUNCTION_ARGS);
    Datum row_to_msgpack(PG_FUNCTION_ARGS);
    Datum row_to_msgpack_slow(PG_FUNCTION_ARGS);
    Datum msgpack_from_jsonb(PG_FUNCTION_ARGS);
    Datum msgpack_to_jsonb(PG_FUNCTION_ARGS);
    Datum flexbuffers_to_jsonb(PG_FUNCTION_ARGS);
    Datum cbor_to_jsonb(PG_FUNCTION_ARGS);
    Datum zera_to_jsonb(PG_FUNCTION_ARGS);
    Datum msgpack_populate_record(PG_FUNCTION_ARGS);
    Datum cbor_populate_record(PG_FUNCTION_ARGS);
    Datum zera_populate_record(PG_FUNCTION_ARGS);
    Datum flexbuffers_populate_record(PG_FUNCTION_ARGS);
    Datum msgpack_populate_recordset(PG_FUNCTION_ARGS);
    Datum cbor_populate_recordset(PG_FUNCTION_ARGS);
    Datum zera_populate_recordset(PG_FUNCTION_ARGS);
    Datum flexbuffers_populate_recordset(PG_FUNCTION_ARGS);
    Datum msgpack_build_object(PG_FUNCTION_ARGS);
    Datum msgpack_build_array(PG_FUNCTION_ARGS);
    Datum msgpack_agg_final(PG_FUNCTION_ARGS);
    Datum msgpack_object_agg_final(PG_FUNCTION_ARGS);
    Datum row_to_cbor(PG_FUNCTION_ARGS);
    Datum row_to_zera(PG_FUNCTION_ARGS);
    Datum cbor_from_jsonb(PG_FUNCTION_ARGS);
    Datum cbor_build_object(PG_FUNCTION_ARGS);
    Datum cbor_build_array(PG_FUNCTION_ARGS);
    Datum cbor_agg_final(PG_FUNCTION_ARGS);
    Datum cbor_object_agg_final(PG_FUNCTION_ARGS);
    Datum zera_from_jsonb(PG_FUNCTION_ARGS);
    Datum zera_build_object(PG_FUNCTION_ARGS);
    Datum zera_build_array(PG_FUNCTION_ARGS);
    Datum zera_agg_final(PG_FUNCTION_ARGS);
    Datum zera_object_agg_final(PG_FUNCTION_ARGS);
    Datum flexbuffers_from_jsonb(PG_FUNCTION_ARGS);
    Datum flexbuffers_build_object(PG_FUNCTION_ARGS);
    Datum flexbuffers_build_array(PG_FUNCTION_ARGS);
    Datum flexbuffers_agg_final(PG_FUNCTION_ARGS);
    Datum flexbuffers_object_agg_final(PG_FUNCTION_ARGS);

    // Ion: full parity with msgpack/cbor/zera/flexbuffers -- Ion has no
    // root-level type ambiguity (see BSON below for the contrast).
    Datum row_to_ion(PG_FUNCTION_ARGS);
    Datum ion_from_jsonb(PG_FUNCTION_ARGS);
    Datum ion_to_jsonb(PG_FUNCTION_ARGS);
    Datum ion_populate_record(PG_FUNCTION_ARGS);
    Datum ion_populate_recordset(PG_FUNCTION_ARGS);
    Datum ion_build_object(PG_FUNCTION_ARGS);
    Datum ion_build_array(PG_FUNCTION_ARGS);
    Datum ion_agg_final(PG_FUNCTION_ARGS);
    Datum ion_object_agg_final(PG_FUNCTION_ARGS);
    Datum rows_to_ion(PG_FUNCTION_ARGS);

    // BSON: a document and a bare array are wire-identical at the root (no
    // parent element header to carry the type tag there), so anything that
    // would produce or require a bare-array-root BSON value is deliberately
    // NOT provided here -- see BSON.md and bson_decode_to_jsonb()'s
    // comment. Only the map/document-rooted subset is exposed.
    Datum row_to_bson(PG_FUNCTION_ARGS);
    Datum bson_from_jsonb(PG_FUNCTION_ARGS);
    Datum bson_to_jsonb(PG_FUNCTION_ARGS);
    Datum bson_populate_record(PG_FUNCTION_ARGS);
    Datum bson_build_object(PG_FUNCTION_ARGS);
    Datum bson_object_agg_final(PG_FUNCTION_ARGS);

    // BEVE: full parity with msgpack/cbor/zera/flexbuffers/Ion -- unlike
    // BSON, BEVE has explicit type tags at every position including the
    // root, so there's no bare-array-root ambiguity to work around.
    Datum row_to_beve(PG_FUNCTION_ARGS);
    Datum beve_from_jsonb(PG_FUNCTION_ARGS);
    Datum beve_to_jsonb(PG_FUNCTION_ARGS);
    Datum beve_populate_record(PG_FUNCTION_ARGS);
    Datum beve_populate_recordset(PG_FUNCTION_ARGS);
    Datum beve_build_object(PG_FUNCTION_ARGS);
    Datum beve_build_array(PG_FUNCTION_ARGS);
    Datum beve_agg_final(PG_FUNCTION_ARGS);
    Datum beve_object_agg_final(PG_FUNCTION_ARGS);
    Datum rows_to_beve(PG_FUNCTION_ARGS);

    // Batch processing functions
    Datum rows_to_flexbuffers(PG_FUNCTION_ARGS);
    Datum rows_to_msgpack(PG_FUNCTION_ARGS);
    Datum rows_to_msgpack_slow(PG_FUNCTION_ARGS);
    Datum rows_to_cbor(PG_FUNCTION_ARGS);
    Datum rows_to_zera(PG_FUNCTION_ARGS);

    // Columnar batch processing functions (opt-in throughput path for
    // --batch-size-style row batching - see the "Columnar batch
    // serialization" comment above array_to_binary_columnar<>)
    Datum rows_to_msgpack_columnar(PG_FUNCTION_ARGS);
    Datum rows_to_cbor_columnar(PG_FUNCTION_ARGS);
    Datum rows_to_zera_columnar(PG_FUNCTION_ARGS);
    Datum rows_to_flexbuffers_columnar(PG_FUNCTION_ARGS);
    Datum rows_to_ion_columnar(PG_FUNCTION_ARGS);
    Datum rows_to_bson_columnar(PG_FUNCTION_ARGS);
    Datum rows_to_beve_columnar(PG_FUNCTION_ARGS);

    // Column aggregates: <fmt>_columnar_agg(names text[], VARIADIC "any")
    // (see the "Column aggregates" comment above columnar_agg_transfn)
    Datum columnar_agg_transfn(PG_FUNCTION_ARGS);
    Datum msgpack_columnar_agg_final(PG_FUNCTION_ARGS);
    Datum cbor_columnar_agg_final(PG_FUNCTION_ARGS);
    Datum zera_columnar_agg_final(PG_FUNCTION_ARGS);
    Datum flexbuffers_columnar_agg_final(PG_FUNCTION_ARGS);
    Datum ion_columnar_agg_final(PG_FUNCTION_ARGS);
    Datum bson_columnar_agg_final(PG_FUNCTION_ARGS);
    Datum beve_columnar_agg_final(PG_FUNCTION_ARGS);

    // tid_block(tid): the block (page) number of a row's ctid
    Datum tid_block(PG_FUNCTION_ARGS);

    PG_FUNCTION_INFO_V1(row_to_flexbuffers);
    PG_FUNCTION_INFO_V1(row_to_msgpack);
    PG_FUNCTION_INFO_V1(row_to_msgpack_slow);
    PG_FUNCTION_INFO_V1(msgpack_from_jsonb);
    PG_FUNCTION_INFO_V1(msgpack_to_jsonb);
    PG_FUNCTION_INFO_V1(flexbuffers_to_jsonb);
    PG_FUNCTION_INFO_V1(cbor_to_jsonb);
    PG_FUNCTION_INFO_V1(zera_to_jsonb);
    PG_FUNCTION_INFO_V1(msgpack_populate_record);
    PG_FUNCTION_INFO_V1(cbor_populate_record);
    PG_FUNCTION_INFO_V1(zera_populate_record);
    PG_FUNCTION_INFO_V1(flexbuffers_populate_record);
    PG_FUNCTION_INFO_V1(msgpack_populate_recordset);
    PG_FUNCTION_INFO_V1(cbor_populate_recordset);
    PG_FUNCTION_INFO_V1(zera_populate_recordset);
    PG_FUNCTION_INFO_V1(flexbuffers_populate_recordset);
    PG_FUNCTION_INFO_V1(msgpack_build_object);
    PG_FUNCTION_INFO_V1(msgpack_build_array);
    PG_FUNCTION_INFO_V1(msgpack_agg_final);
    PG_FUNCTION_INFO_V1(msgpack_object_agg_final);
    PG_FUNCTION_INFO_V1(row_to_cbor);
    PG_FUNCTION_INFO_V1(row_to_zera);
    PG_FUNCTION_INFO_V1(cbor_from_jsonb);
    PG_FUNCTION_INFO_V1(cbor_build_object);
    PG_FUNCTION_INFO_V1(cbor_build_array);
    PG_FUNCTION_INFO_V1(cbor_agg_final);
    PG_FUNCTION_INFO_V1(cbor_object_agg_final);
    PG_FUNCTION_INFO_V1(zera_from_jsonb);
    PG_FUNCTION_INFO_V1(zera_build_object);
    PG_FUNCTION_INFO_V1(zera_build_array);
    PG_FUNCTION_INFO_V1(zera_agg_final);
    PG_FUNCTION_INFO_V1(zera_object_agg_final);
    PG_FUNCTION_INFO_V1(flexbuffers_from_jsonb);
    PG_FUNCTION_INFO_V1(flexbuffers_build_object);
    PG_FUNCTION_INFO_V1(flexbuffers_build_array);
    PG_FUNCTION_INFO_V1(flexbuffers_agg_final);
    PG_FUNCTION_INFO_V1(flexbuffers_object_agg_final);

    PG_FUNCTION_INFO_V1(row_to_ion);
    PG_FUNCTION_INFO_V1(ion_from_jsonb);
    PG_FUNCTION_INFO_V1(ion_to_jsonb);
    PG_FUNCTION_INFO_V1(ion_populate_record);
    PG_FUNCTION_INFO_V1(ion_populate_recordset);
    PG_FUNCTION_INFO_V1(ion_build_object);
    PG_FUNCTION_INFO_V1(ion_build_array);
    PG_FUNCTION_INFO_V1(ion_agg_final);
    PG_FUNCTION_INFO_V1(ion_object_agg_final);
    PG_FUNCTION_INFO_V1(rows_to_ion);

    PG_FUNCTION_INFO_V1(row_to_bson);
    PG_FUNCTION_INFO_V1(bson_from_jsonb);
    PG_FUNCTION_INFO_V1(bson_to_jsonb);
    PG_FUNCTION_INFO_V1(bson_populate_record);
    PG_FUNCTION_INFO_V1(bson_build_object);
    PG_FUNCTION_INFO_V1(bson_object_agg_final);

    PG_FUNCTION_INFO_V1(row_to_beve);
    PG_FUNCTION_INFO_V1(beve_from_jsonb);
    PG_FUNCTION_INFO_V1(beve_to_jsonb);
    PG_FUNCTION_INFO_V1(beve_populate_record);
    PG_FUNCTION_INFO_V1(beve_populate_recordset);
    PG_FUNCTION_INFO_V1(beve_build_object);
    PG_FUNCTION_INFO_V1(beve_build_array);
    PG_FUNCTION_INFO_V1(beve_agg_final);
    PG_FUNCTION_INFO_V1(beve_object_agg_final);
    PG_FUNCTION_INFO_V1(rows_to_beve);

    PG_FUNCTION_INFO_V1(rows_to_flexbuffers);
    PG_FUNCTION_INFO_V1(rows_to_msgpack);
    PG_FUNCTION_INFO_V1(rows_to_msgpack_slow);
    PG_FUNCTION_INFO_V1(rows_to_cbor);
    PG_FUNCTION_INFO_V1(rows_to_zera);

    PG_FUNCTION_INFO_V1(rows_to_msgpack_columnar);
    PG_FUNCTION_INFO_V1(rows_to_cbor_columnar);
    PG_FUNCTION_INFO_V1(rows_to_zera_columnar);
    PG_FUNCTION_INFO_V1(rows_to_flexbuffers_columnar);
    PG_FUNCTION_INFO_V1(rows_to_ion_columnar);
    PG_FUNCTION_INFO_V1(rows_to_bson_columnar);
    PG_FUNCTION_INFO_V1(rows_to_beve_columnar);
    PG_FUNCTION_INFO_V1(columnar_agg_transfn);
    PG_FUNCTION_INFO_V1(msgpack_columnar_agg_final);
    PG_FUNCTION_INFO_V1(cbor_columnar_agg_final);
    PG_FUNCTION_INFO_V1(zera_columnar_agg_final);
    PG_FUNCTION_INFO_V1(flexbuffers_columnar_agg_final);
    PG_FUNCTION_INFO_V1(ion_columnar_agg_final);
    PG_FUNCTION_INFO_V1(bson_columnar_agg_final);
    PG_FUNCTION_INFO_V1(beve_columnar_agg_final);
    PG_FUNCTION_INFO_V1(tid_block);
}

/*
 * Note: The SerializationBuilder class has been removed in favor of direct
 * z::dyn::Value manipulation. See record_to_dynamic_map() and the template
 * functions tuple_to_binary<Protocol> and array_to_binary<Protocol>.
 */

/*
 * Schema caching to avoid repeated TupleDesc lookups
 */
struct TypeCacheKey {
    Oid tupType;
    int32 tupTypmod;

    bool operator==(const TypeCacheKey& other) const {
        return tupType == other.tupType && tupTypmod == other.tupTypmod;
    }
};

// Hash function for cache key
namespace std {
    template<>
    struct hash<TypeCacheKey> {
        size_t operator()(const TypeCacheKey& k) const {
            return hash<Oid>()(k.tupType) ^ (hash<int32>()(k.tupTypmod) << 1);
        }
    };
}

enum class ConverterKind {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Bool,
    Text,
    JsonText,
    Uuid,
    NameText,
    CharText,
    EnumText,
    InetText,
    CidrText,
    IntervalText,
    Numeric,
    Date,
    Timestamp,
    Timestamptz,
    Jsonb,
    Bytea,
    Composite,
    Array,
    Fallback
};

struct CachedColumn;
using MsgpackScalarWriterFn = void (*)(z::MsgPackSerializer&, const CachedColumn&, Datum, bool);
using MsgpackArrayElemWriterFn = void (*)(z::MsgPackSerializer&, Datum, bool);

struct CachedColumn {
    int attnum;
    std::string name;
    std::vector<uint8_t> msgpack_key_encoded;
    std::span<const uint8_t> msgpack_key_view;
    const uint8_t* msgpack_key_ptr;
    size_t msgpack_key_len;
    std::vector<uint8_t> zera_key_encoded;
    MsgpackScalarWriterFn msgpack_scalar_writer;
    MsgpackArrayElemWriterFn msgpack_array_elem_writer;
    Oid typid;
    Oid typoutput;
    ConverterKind kind;
    Oid array_element_typid;
    Oid array_element_typoutput;
    ConverterKind array_element_kind;
    int16 array_typlen;
    bool array_typbyval;
    char array_typalign;
};

struct CachedSchema {
    TupleDesc tupdesc;
    std::vector<CachedColumn> columns;
    std::vector<uint8_t> msgpack_map_header_encoded;
    const uint8_t* msgpack_map_header_ptr;
    size_t msgpack_map_header_len;
    bool use_deform_access;
    // Whether any column is a composite value or a one-dimensional array of
    // composite values; gates the recursive schema-graph capability check in
    // try_serialize_*_row_fast/try_serialize_*_array_fast. Protocol-independent:
    // recursion support is the same regardless of wire format.
    bool has_recursive_columns;
    // All fast-path writers (msgpack/cbor/zera/flex/ion/bson/beve) accept
    // exactly the same set of column kinds -- is_fast_column() doesn't vary
    // by protocol -- so one flag gates all of them. See is_fast_column().
    bool fast_supported;
};

static bool is_fast_kind(ConverterKind kind);
static bool is_fast_array_element_kind(ConverterKind kind);
static bool is_fast_column(const CachedColumn& col);
static std::vector<uint8_t> encode_msgpack_string_key(std::string_view key);
static std::vector<uint8_t> encode_msgpack_map_header(size_t n);
static std::vector<uint8_t> encode_zera_key(std::string_view key);
static MsgpackScalarWriterFn select_msgpack_scalar_writer(ConverterKind kind);
static MsgpackArrayElemWriterFn select_msgpack_array_elem_writer(ConverterKind kind);
static inline std::span<const std::byte> datum_bytea_span(Datum value);
static inline std::span<const std::byte> datum_jsonb_span(Datum value);
// Rows of a type with at least this many columns are read with one
// heap_deform_tuple() rather than a heap_getattr() per column.
// heap_getattr() is cheap only at a cached fixed offset: past a
// variable-length column or a null, every later column is found by walking
// the row from the start (nocachegetattr), quadratic in the columns. Measured
// on PostgreSQL 18 with row_to_msgpack: deforming is even at 2 columns and
// faster from 3 (fixed-width rows: 4 columns -6%, 6 -8%, 12 -14%; 7 columns
// with two text first -24%); 1- and 2-column rows are even or slightly
// faster with heap_getattr.
static constexpr size_t kHybridHeapDeformThreshold = 3;

struct TupleDeformScratch {
    static constexpr size_t kInlineCapacity = 64;

private:
    std::array<Datum, kInlineCapacity> inline_values;
    std::array<bool, kInlineCapacity> inline_nulls;
    std::unique_ptr<Datum[]> heap_values;
    std::unique_ptr<bool[]> heap_nulls;

public:
    size_t capacity = kInlineCapacity;
    Datum* values = inline_values.data();
    bool* nulls = inline_nulls.data();

    void ensure(size_t nattrs)
    {
        if (capacity >= nattrs) {
            return;
        }
        heap_values = std::make_unique<Datum[]>(nattrs);
        heap_nulls = std::make_unique<bool[]>(nattrs);
        values = heap_values.get();
        nulls = heap_nulls.get();
        capacity = nattrs;
    }
};

/*
 * Stack-depth guard for the recursive decoders. check_stack_depth() reports
 * by ereport(ERROR), whose longjmp skips the destructors of every C++ frame
 * on the way out; with one heap-allocated key set per nested map level, a
 * deeply nested document leaked ~1 MB per call. Throwing instead unwinds
 * normally, and the caller reports it like any other invalid input.
 */
/*
 * Query cancel and statement_timeout during a long encode or decode.
 *
 * CHECK_FOR_INTERRUPTS() would report the cancel by longjmp, skipping the
 * destructors of the C++ buffers being built (the leak class described at
 * pgz_catch below). Instead, the encoders and decoders poll the pending
 * flags at each value, record, array and row, and throw. The exception
 * unwinds like any other error, the catch site records it with
 * pgz_catch(), and pgz_caught() - which runs after the handler, when no
 * C++ object is left - hands the cancel to PostgreSQL, which reports it
 * with its usual message and SQLSTATE (e.g. 57014, "canceling statement due
 * to statement timeout").
 *
 * Only cancel and terminate requests are acted on: other interrupts also
 * set InterruptPending (barriers, memory-context logging, ...) without
 * raising an error, and aborting the call for them would fail it for
 * nothing. In the common case this is a single load of InterruptPending.
 */
static bool pgz_cancel_thrown = false;

struct PgzCancelled : std::exception {
    const char* what() const noexcept override { return "canceled"; }
};

static inline void pgz_check_cancel()
{
    if (unlikely(InterruptPending) && (QueryCancelPending || ProcDiePending) &&
        INTERRUPTS_CAN_BE_PROCESSED()) {
        pgz_cancel_thrown = true;
        throw PgzCancelled();
    }
}

static inline void pgz_check_stack_depth()
{
    pgz_check_cancel();
    if (stack_is_too_deep()) {
        throw z::DeserializationError(
            "nesting too deep (exceeds the stack depth limit set by max_stack_depth)");
    }
}

/*
 * std allocator backed by the current PostgreSQL memory context, for
 * containers in code that can raise PostgreSQL errors (type input
 * functions, construct_md_array, ...): their longjmp skips destructors,
 * but memory-context cleanup still frees what these allocated.
 */
template<class T>
struct PgAllocator {
    using value_type = T;
    PgAllocator() noexcept = default;
    template<class U> PgAllocator(const PgAllocator<U>&) noexcept {}
    T* allocate(std::size_t n)
    {
        return static_cast<T*>(palloc_extended(n * sizeof(T), MCXT_ALLOC_HUGE));
    }
    void deallocate(T* p, std::size_t) noexcept { pfree(p); }
    template<class U> bool operator==(const PgAllocator<U>&) const noexcept { return true; }
};
template<class T>
using pg_vector = std::vector<T, PgAllocator<T>>;

/*
 * C++ exceptions -> PostgreSQL errors.
 *
 * ereport(ERROR) leaves by longjmp. Raised from inside a catch handler, it
 * skips the C++ runtime's end-of-handler step, so the exception object and
 * its message are never freed (~230 bytes per error, without bound in a
 * long-lived backend that keeps receiving bad input). So handlers only
 * record the exception's message with pgz_catch(), and the ereport is
 * raised after the handler has finished:
 *
 *     try { ... }
 *     catch (const std::exception& ex) { pgz_catch(ex.what()); }
 *     catch (...) { pgz_catch(nullptr); }
 *     if (pgz_caught()) { ...ereport(ERROR, ... pgz_caught_what() ...); }
 */
static bool pgz_caught_flag = false;
static bool pgz_caught_known = false;
static char pgz_caught_buf[1024];

static void pgz_catch(const char* what) noexcept
{
    pgz_caught_flag = true;
    pgz_caught_known = (what != nullptr);
    if (what != nullptr) {
        strlcpy(pgz_caught_buf, what, sizeof(pgz_caught_buf));
    }
}

// True once per pgz_catch(): reading it clears it. If what was caught is a
// cancel thrown by pgz_check_cancel(), it does not return: PostgreSQL
// reports the cancel here, after the handler, with no C++ object alive.
static bool pgz_caught()
{
    const bool caught = pgz_caught_flag;
    pgz_caught_flag = false;
    if (caught && pgz_cancel_thrown) {
        pgz_cancel_thrown = false;
        CHECK_FOR_INTERRUPTS();
        // The request was withdrawn in the meantime (rare); the work is
        // already abandoned, so report it as a cancel anyway.
        ereport(ERROR,
                (errcode(ERRCODE_QUERY_CANCELED),
                 errmsg("canceling statement due to user request")));
    }
    return caught;
}

// The caught std::exception's message, or nullptr for a non-std exception.
static const char* pgz_caught_what() noexcept
{
    return pgz_caught_known ? pgz_caught_buf : nullptr;
}

/*
 * Runs a SQL function's body so that a C++ exception thrown anywhere in it -
 * a cancel from pgz_check_cancel(), or any other - unwinds the body's C++
 * objects before it is reported. For entry points that build C++ values
 * (generic value trees, key/value lists) outside the serializers' own try
 * blocks: without it, an exception there would escape into PostgreSQL's C
 * code and terminate the backend.
 *
 *     return pgz_guarded("cbor_from_jsonb", [&]() -> Datum { ... });
 */
template<class Body>
static Datum pgz_guarded(const char* function_name, Body&& body)
{
    Datum result = (Datum) 0;
    try {
        result = body();
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("%s failed", function_name),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("%s failed with unknown exception", function_name)));
    }
    return result;
}

// Global cache for per-schema metadata and TupleDesc lookups.
static std::unordered_map<TypeCacheKey, CachedSchema> schema_cache;
static std::unordered_map<Oid, std::string> enum_label_cache;

/*
 * Cache invalidation.
 *
 * Catalog invalidations are processed whenever this backend takes a new
 * lock, which can happen in the middle of a serialization: e.g. the first
 * lookup of a nested composite type opens that type's relation. Callers
 * hold references into both caches across such lookups (a row's
 * CachedSchema while its nested schemas are fetched; an enum label's
 * string_view), so the invalidation callbacks must not free anything.
 * They only mark the caches stale; the next lookup moves every entry out
 * of the maps with extract(), which keeps each node at the same address,
 * and the detached entries are freed at the end of the transaction, when
 * no serialization can still be using them.
 *
 * (Clearing the maps directly from the callbacks was a use-after-free: a
 * concurrent session's DDL, committed while this backend waited for a lock
 * on a nested type's relation, freed the outer row's schema mid-walk.)
 */
// Schemas of the <fmt>_columnar_agg aggregates, keyed by their column names
// and argument types (see columnar_agg_schema()). Retired and freed with the
// row-type schemas: they hold the same per-type info, which a catalog change
// can make stale. They own no tuple descriptor.
static std::unordered_map<std::string, CachedSchema> agg_schema_cache;
static bool caches_stale = false;
static std::vector<decltype(agg_schema_cache)::node_type> retired_agg_schemas;
static std::vector<decltype(schema_cache)::node_type> retired_schemas;
static std::vector<decltype(enum_label_cache)::node_type> retired_enum_labels;

static void retire_stale_caches()
{
    if (!caches_stale) {
        return;
    }
    caches_stale = false;
    while (!schema_cache.empty()) {
        retired_schemas.push_back(schema_cache.extract(schema_cache.begin()));
    }
    while (!agg_schema_cache.empty()) {
        retired_agg_schemas.push_back(agg_schema_cache.extract(agg_schema_cache.begin()));
    }
    while (!enum_label_cache.empty()) {
        retired_enum_labels.push_back(enum_label_cache.extract(enum_label_cache.begin()));
    }
}

static void free_retired_caches()
{
    for (auto& node : retired_schemas) {
        FreeTupleDesc(node.mapped().tupdesc);
    }
    retired_schemas.clear();
    retired_agg_schemas.clear();
    retired_enum_labels.clear();
}

static void tupdesc_syscache_callback(Datum arg, int cacheid, uint32 hashvalue)
{
    (void)arg;
    (void)cacheid;
    (void)hashvalue;
    caches_stale = true;
}

static void tupdesc_relcache_callback(Datum arg, Oid relid)
{
    (void)arg;
    (void)relid;
    caches_stale = true;
}

static void retired_caches_xact_callback(XactEvent event, void* arg)
{
    (void)arg;
    switch (event) {
        case XACT_EVENT_COMMIT:
        case XACT_EVENT_ABORT:
        case XACT_EVENT_PARALLEL_COMMIT:
        case XACT_EVENT_PARALLEL_ABORT:
        case XACT_EVENT_PREPARE:
            free_retired_caches();
            break;
        default:
            break;
    }
}

extern "C" void
_PG_init(void)
{
    DefineCustomEnumVariable(
        "pg_zerialize.numeric_float_backend",
        "Selects the decimal-to-float parser used for non-integral numeric values.",
        nullptr,
        &numeric_float_backend,
        NUMERIC_FLOAT_FAST_FLOAT,
        numeric_float_backend_options,
        PGC_USERSET,
        GUC_NOT_IN_SAMPLE,
        nullptr,
        nullptr,
        nullptr);
    DefineCustomEnumVariable(
        "pg_zerialize.numeric_encoding",
        "Selects the cross-protocol wire representation for numeric values.",
        nullptr,
        &numeric_encoding,
        NUMERIC_ENCODING_FLOAT64,
        numeric_encoding_options,
        PGC_USERSET,
        GUC_NOT_IN_SAMPLE,
        nullptr,
        nullptr,
        nullptr);
    MarkGUCPrefixReserved("pg_zerialize");

    CacheRegisterSyscacheCallback(TYPEOID, tupdesc_syscache_callback, (Datum) 0);
    CacheRegisterSyscacheCallback(RELOID, tupdesc_syscache_callback, (Datum) 0);
    CacheRegisterSyscacheCallback(ATTNUM, tupdesc_syscache_callback, (Datum) 0);
    CacheRegisterSyscacheCallback(ENUMOID, tupdesc_syscache_callback, (Datum) 0);
    CacheRegisterRelcacheCallback(tupdesc_relcache_callback, (Datum) 0);
    RegisterXactCallback(retired_caches_xact_callback, nullptr);
}

/*
 * Classify PostgreSQL type into converter kind for fast per-column dispatch.
 */
static ConverterKind classify_type(Oid typid)
{
    switch (typid) {
        case INT2OID:
            return ConverterKind::Int2;
        case INT4OID:
            return ConverterKind::Int4;
        case INT8OID:
            return ConverterKind::Int8;
        case FLOAT4OID:
            return ConverterKind::Float4;
        case FLOAT8OID:
            return ConverterKind::Float8;
        case BOOLOID:
            return ConverterKind::Bool;
        case TEXTOID:
        case VARCHAROID:
        case BPCHAROID:
            return ConverterKind::Text;
        case JSONOID:
            return ConverterKind::JsonText;
        case UUIDOID:
            return ConverterKind::Uuid;
        case NAMEOID:
            return ConverterKind::NameText;
        case CHAROID:
            return ConverterKind::CharText;
        case INETOID:
            return ConverterKind::InetText;
        case CIDROID:
            return ConverterKind::CidrText;
        case INTERVALOID:
            return ConverterKind::IntervalText;
        case NUMERICOID:
            return ConverterKind::Numeric;
        case DATEOID:
            return ConverterKind::Date;
        case TIMESTAMPOID:
            return ConverterKind::Timestamp;
        case TIMESTAMPTZOID:
            return ConverterKind::Timestamptz;
        case JSONBOID:
            return ConverterKind::Jsonb;
        case BYTEAOID:
            return ConverterKind::Bytea;
        default:
            if (OidIsValid(get_element_type(typid))) {
                return ConverterKind::Array;
            }
            if (get_typtype(typid) == TYPTYPE_ENUM) {
                return ConverterKind::EnumText;
            }
            if (get_typtype(typid) == TYPTYPE_COMPOSITE) {
                return ConverterKind::Composite;
            }
            return ConverterKind::Fallback;
    }
}

/*
 * Get per-schema metadata with caching to avoid repeated catalog lookups and
 * repeated per-column type classification.
 */
// One column's cached encoding info: its key in each format, how its type is
// written, and the type details the writers need. Shared by the row-type
// schema cache (get_cached_schema) and the column aggregates
// (<fmt>_columnar_agg), which have no row type, only argument types.
static CachedColumn build_cached_column(const char* name, int attnum, Oid typid)
{
    CachedColumn col;
    col.attnum = attnum;
    col.name = std::string(name);
    col.msgpack_key_encoded = encode_msgpack_string_key(col.name);
    col.msgpack_key_view = std::span<const uint8_t>();
    col.msgpack_key_ptr = nullptr;
    col.msgpack_key_len = 0;
    col.zera_key_encoded = encode_zera_key(col.name);
    col.msgpack_scalar_writer = nullptr;
    col.msgpack_array_elem_writer = nullptr;
    col.typid = typid;
    col.kind = classify_type(col.typid);
    col.msgpack_scalar_writer = select_msgpack_scalar_writer(col.kind);
    col.typoutput = InvalidOid;
    col.array_element_typid = InvalidOid;
    col.array_element_typoutput = InvalidOid;
    col.array_element_kind = ConverterKind::Fallback;
    col.array_typlen = 0;
    col.array_typbyval = false;
    col.array_typalign = 'i';

    if (col.kind == ConverterKind::Array) {
        col.array_element_typid = get_element_type(col.typid);
        if (OidIsValid(col.array_element_typid)) {
            col.array_element_kind = classify_type(col.array_element_typid);
            col.msgpack_array_elem_writer = select_msgpack_array_elem_writer(col.array_element_kind);
            bool element_typisvarlena;
            getTypeOutputInfo(col.array_element_typid,
                              &col.array_element_typoutput,
                              &element_typisvarlena);
            get_typlenbyvalalign(col.array_element_typid,
                                &col.array_typlen,
                                &col.array_typbyval,
                                &col.array_typalign);
        }
    }

    if (col.kind == ConverterKind::Fallback || col.kind == ConverterKind::Array) {
        bool typIsVarlena;
        getTypeOutputInfo(col.typid, &col.typoutput, &typIsVarlena);
    }
    return col;
}

// Whether a column holds composite values (directly or as an array of
// them), which the writers handle recursively.
static bool column_is_recursive(const CachedColumn& col)
{
    return col.kind == ConverterKind::Composite ||
           (col.kind == ConverterKind::Array &&
            col.array_element_kind == ConverterKind::Composite);
}

static const CachedSchema& get_cached_schema(Oid tupType, int32 tupTypmod)
{
    retire_stale_caches();
    TypeCacheKey key{tupType, tupTypmod};

    auto it = schema_cache.find(key);
    if (it != schema_cache.end()) {
        return it->second;
    }

    // Not in cache, look it up
    TupleDesc tupdesc = lookup_rowtype_tupdesc(tupType, tupTypmod);
    MemoryContext old_context = MemoryContextSwitchTo(TopMemoryContext);
    TupleDesc cached_tupdesc = CreateTupleDescCopy(tupdesc);
    MemoryContextSwitchTo(old_context);
    ReleaseTupleDesc(tupdesc);

    CachedSchema schema;
    schema.tupdesc = cached_tupdesc;
    schema.use_deform_access = false;
    schema.has_recursive_columns = false;
    schema.fast_supported = true;
    schema.columns.reserve(cached_tupdesc->natts);

    for (int i = 0; i < cached_tupdesc->natts; i++) {
        Form_pg_attribute att = TupleDescAttr(cached_tupdesc, i);
        if (att->attisdropped) {
            continue;
        }

        CachedColumn col = build_cached_column(NameStr(att->attname), i + 1, att->atttypid);
        if (!is_fast_column(col)) {
            schema.fast_supported = false;
        }
        if (column_is_recursive(col)) {
            schema.has_recursive_columns = true;
        }

        schema.columns.push_back(std::move(col));
        schema.columns.back().msgpack_key_view = schema.columns.back().msgpack_key_encoded;
        schema.columns.back().msgpack_key_ptr = schema.columns.back().msgpack_key_encoded.data();
        schema.columns.back().msgpack_key_len = schema.columns.back().msgpack_key_encoded.size();
    }

    schema.msgpack_map_header_encoded = encode_msgpack_map_header(schema.columns.size());
    schema.msgpack_map_header_ptr = schema.msgpack_map_header_encoded.data();
    schema.msgpack_map_header_len = schema.msgpack_map_header_encoded.size();
    schema.use_deform_access = schema.columns.size() >= kHybridHeapDeformThreshold;

    auto [inserted_it, inserted] = schema_cache.emplace(key, std::move(schema));
    (void)inserted;
    return inserted_it->second;
}

/*
 * Forward declarations for conversion functions
 */
static z::dyn::Value datum_to_dynamic(Datum value, Oid typid, bool isnull);
static z::dyn::Value record_to_dynamic_map(HeapTupleHeader rec);
static bytea* try_serialize_msgpack_row_fast(HeapTupleHeader rec);
static bytea* try_serialize_msgpack_array_fast(Datum* elements, bool* nulls, int nitems);
static bytea* try_serialize_cbor_row_fast(HeapTupleHeader rec);
static bytea* try_serialize_cbor_array_fast(Datum* elements, bool* nulls, int nitems);
static bytea* try_serialize_zera_row_fast(HeapTupleHeader rec);
static bytea* try_serialize_zera_array_fast(Datum* elements, bool* nulls, int nitems);
static bytea* try_serialize_flex_row_fast(HeapTupleHeader rec);
static bytea* try_serialize_flex_array_fast(Datum* elements, bool* nulls, int nitems);
static bytea* try_serialize_ion_row_fast(HeapTupleHeader rec);
static bytea* try_serialize_ion_array_fast(Datum* elements, bool* nulls, int nitems);
static bytea* try_serialize_bson_row_fast(HeapTupleHeader rec);
static bytea* try_serialize_beve_row_fast(HeapTupleHeader rec);
static bytea* try_serialize_beve_array_fast(Datum* elements, bool* nulls, int nitems);

static z::dyn::Value array_level_to_dynamic(
    Datum* elements,
    bool* nulls,
    Oid element_type,
    const int* dims,
    int ndim,
    int depth,
    int* offset)
{
    z::dyn::Value::Array result;
    result.reserve(dims[depth]);

    if (depth == ndim - 1) {
        for (int i = 0; i < dims[depth]; i++, (*offset)++) {
            result.push_back(datum_to_dynamic(
                elements[*offset], element_type, nulls[*offset]));
        }
    } else {
        for (int i = 0; i < dims[depth]; i++) {
            result.push_back(array_level_to_dynamic(
                elements, nulls, element_type, dims, ndim, depth + 1, offset));
        }
    }

    return z::dyn::Value::array(std::move(result));
}

/*
 * Convert a PostgreSQL array to a zerialize dyn::Value array
 */
static z::dyn::Value array_to_dynamic(Datum value, Oid typid)
{
    (void) typid;
    ArrayType* arr = DatumGetArrayTypeP(value);
    int ndim = ARR_NDIM(arr);

    // Handle empty arrays
    if (ndim == 0 || ArrayGetNItems(ndim, ARR_DIMS(arr)) == 0) {
        return z::dyn::Value::array(z::dyn::Value::Array());
    }

    // Get array element type and info
    Oid element_type = ARR_ELEMTYPE(arr);
    int16 typlen;
    bool typbyval;
    char typalign;
    get_typlenbyvalalign(element_type, &typlen, &typbyval, &typalign);

    // Deconstruct array into elements
    Datum* elements;
    bool* nulls;
    int nitems;

    deconstruct_array(arr, element_type, typlen, typbyval, typalign,
                     &elements, &nulls, &nitems);

    int offset = 0;
    z::dyn::Value result = array_level_to_dynamic(
        elements, nulls, element_type, ARR_DIMS(arr), ndim, 0, &offset);

    pfree(elements);
    pfree(nulls);

    return result;
}

struct NumericFastValue {
    bool is_int64;
    int64_t int64_value;
    double float8_value;
};

static inline bool numeric_text_try_int64(
    const char* begin, const char* end, int64_t* out)
{
    const char* integer_end = end;
    const char* decimal = static_cast<const char*>(
        std::memchr(begin, '.', static_cast<size_t>(end - begin)));
    if (decimal != nullptr) {
        for (const char* p = decimal + 1; p < end; p++) {
            if (*p != '0') {
                return false;
            }
        }
        integer_end = decimal;
    }

    auto parsed = std::from_chars(begin, integer_end, *out);
    return parsed.ec == std::errc() && parsed.ptr == integer_end;
}

static inline NumericFastValue numeric_parse_fast(Datum value)
{
    char* text = DatumGetCString(DirectFunctionCall1(numeric_out, value));
    const char* end = text + std::strlen(text);
    int64_t int64_value;
    if (numeric_text_try_int64(text, end, &int64_value)) {
        pfree(text);
        return NumericFastValue{true, int64_value, 0.0};
    }

    if (numeric_float_backend == NUMERIC_FLOAT_FAST_FLOAT) {
        double result;
        auto parsed = fast_float::from_chars(text, end, result);
        bool valid = parsed.ec == std::errc() && parsed.ptr == end;
        pfree(text);

        if (valid) {
            return NumericFastValue{false, 0, result};
        }
        // Preserve PostgreSQL's overflow and special-value behavior.
    } else {
        pfree(text);
    }

    Datum float_val = DirectFunctionCall1(numeric_float8, value);
    return NumericFastValue{false, 0, DatumGetFloat8(float_val)};
}

template <typename WriterT>
static inline void numeric_write_fast(WriterT& writer, Datum value)
{
    if (numeric_encoding == NUMERIC_ENCODING_TAGGED_DECIMAL) {
        char* text = DatumGetCString(DirectFunctionCall1(numeric_out, value));
        writer.begin_array(3);
        writer.string("~n");
        writer.string(std::string_view(text));
        writer.string("decimal");
        writer.end_array();
        pfree(text);
        return;
    }

    NumericFastValue parsed = numeric_parse_fast(value);
    if (parsed.is_int64) {
        writer.int64(parsed.int64_value);
    } else {
        writer.double_(parsed.float8_value);
    }
}

static inline z::dyn::Value numeric_to_dynamic_fast(Datum value)
{
    if (numeric_encoding == NUMERIC_ENCODING_TAGGED_DECIMAL) {
        char* text = DatumGetCString(DirectFunctionCall1(numeric_out, value));
        z::dyn::Value::Array tagged;
        tagged.reserve(3);
        tagged.emplace_back("~n");
        tagged.emplace_back(std::string(text));
        tagged.emplace_back("decimal");
        pfree(text);
        return z::dyn::Value::array(std::move(tagged));
    }

    NumericFastValue parsed = numeric_parse_fast(value);
    if (parsed.is_int64) {
        return z::dyn::Value(parsed.int64_value);
    }
    return z::dyn::Value(parsed.float8_value);
}

static z::dyn::Value jsonb_token_to_dynamic(JsonbIterator** it, JsonbIteratorToken tok, JsonbValue* v);

static z::dyn::Value jsonb_scalar_to_dynamic(const JsonbValue& v)
{
    switch (v.type) {
        case jbvNull:
            return z::dyn::Value();
        case jbvBool:
            return z::dyn::Value(v.val.boolean);
        case jbvNumeric:
            return numeric_to_dynamic_fast(NumericGetDatum(v.val.numeric));
        case jbvString:
            return z::dyn::Value(std::string(v.val.string.val, v.val.string.len));
        default:
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("unsupported jsonb scalar type for msgpack conversion")));
    }
}

static z::dyn::Value jsonb_token_to_dynamic(JsonbIterator** it, JsonbIteratorToken tok, JsonbValue* v)
{
    pgz_check_cancel();
    if (tok == WJB_BEGIN_OBJECT) {
        z::dyn::Value::Map map_entries;
        JsonbIteratorToken t = JsonbIteratorNext(it, v, false);
        while (t != WJB_END_OBJECT) {
            if (t != WJB_KEY) {
                ereport(ERROR,
                        (errcode(ERRCODE_DATA_CORRUPTED),
                         errmsg("invalid jsonb object token sequence")));
            }
            std::string key(v->val.string.val, v->val.string.len);
            t = JsonbIteratorNext(it, v, false);
            map_entries.emplace_back(std::move(key), jsonb_token_to_dynamic(it, t, v));
            t = JsonbIteratorNext(it, v, false);
        }
        return z::dyn::Value::map(std::move(map_entries));
    }

    if (tok == WJB_BEGIN_ARRAY) {
        z::dyn::Value::Array arr;
        JsonbIteratorToken t = JsonbIteratorNext(it, v, false);
        while (t != WJB_END_ARRAY) {
            arr.push_back(jsonb_token_to_dynamic(it, t, v));
            t = JsonbIteratorNext(it, v, false);
        }
        return z::dyn::Value::array(std::move(arr));
    }

    if (tok == WJB_VALUE || tok == WJB_ELEM) {
        return jsonb_scalar_to_dynamic(*v);
    }

    ereport(ERROR,
            (errcode(ERRCODE_DATA_CORRUPTED),
             errmsg("invalid jsonb token for conversion")));
}

static inline void msgpack_require_bytes(
    std::span<const uint8_t> data, size_t pos, size_t count)
{
    if (pos > data.size() || count > data.size() - pos) {
        throw z::DeserializationError("truncated MessagePack value");
    }
}

static inline uint16_t msgpack_read_u16(std::span<const uint8_t> data, size_t pos)
{
    msgpack_require_bytes(data, pos, 2);
    return static_cast<uint16_t>(
        (static_cast<uint16_t>(data[pos]) << 8) | data[pos + 1]);
}

static inline uint32_t msgpack_read_u32(std::span<const uint8_t> data, size_t pos)
{
    msgpack_require_bytes(data, pos, 4);
    return (static_cast<uint32_t>(data[pos]) << 24) |
           (static_cast<uint32_t>(data[pos + 1]) << 16) |
           (static_cast<uint32_t>(data[pos + 2]) << 8) |
           static_cast<uint32_t>(data[pos + 3]);
}

static inline bool msgpack_marker_is_string(uint8_t marker)
{
    return (marker & 0xe0) == 0xa0 || marker == 0xd9 ||
           marker == 0xda || marker == 0xdb;
}

static size_t msgpack_validate_value(std::span<const uint8_t> data, size_t pos)
{
    pgz_check_stack_depth();
    msgpack_require_bytes(data, pos, 1);
    const uint8_t marker = data[pos++];

    if (marker <= 0x7f || marker >= 0xe0 || marker == 0xc0 ||
        marker == 0xc2 || marker == 0xc3) {
        return pos;
    }

    uint64_t count = 0;
    if ((marker & 0xe0) == 0xa0) {
        count = marker & 0x1f;
        msgpack_require_bytes(data, pos, static_cast<size_t>(count));
        return pos + static_cast<size_t>(count);
    }
    if ((marker & 0xf0) == 0x90) {
        count = marker & 0x0f;
        for (uint64_t i = 0; i < count; i++) {
            pos = msgpack_validate_value(data, pos);
        }
        return pos;
    }
    if ((marker & 0xf0) == 0x80) {
        count = marker & 0x0f;
        std::unordered_set<std::string_view> keys;
        for (uint64_t i = 0; i < count; i++) {
            msgpack_require_bytes(data, pos, 1);
            if (!msgpack_marker_is_string(data[pos])) {
                throw z::DeserializationError("MessagePack map key is not a string");
            }
            const size_t key_start = pos;
            pos = msgpack_validate_value(data, pos);
            z::MsgPackDeserializer key_reader(
                data.subspan(key_start, pos - key_start));
            if (!keys.insert(key_reader.asStringView()).second) {
                throw z::DeserializationError("duplicate MessagePack map key");
            }
            pos = msgpack_validate_value(data, pos);
        }
        return pos;
    }

    size_t payload_size = 0;
    switch (marker) {
        case 0xc4:
        case 0xd9:
            msgpack_require_bytes(data, pos, 1);
            payload_size = data[pos++];
            break;
        case 0xc5:
        case 0xda:
            payload_size = msgpack_read_u16(data, pos);
            pos += 2;
            break;
        case 0xc6:
        case 0xdb:
            payload_size = msgpack_read_u32(data, pos);
            pos += 4;
            break;
        case 0xca:
        case 0xce:
        case 0xd2:
            payload_size = 4;
            break;
        case 0xcb:
        case 0xcf:
        case 0xd3:
            payload_size = 8;
            break;
        case 0xcc:
        case 0xd0:
            payload_size = 1;
            break;
        case 0xcd:
        case 0xd1:
            payload_size = 2;
            break;
        case 0xdc:
            count = msgpack_read_u16(data, pos);
            pos += 2;
            for (uint64_t i = 0; i < count; i++) {
                pos = msgpack_validate_value(data, pos);
            }
            return pos;
        case 0xdd:
            count = msgpack_read_u32(data, pos);
            pos += 4;
            for (uint64_t i = 0; i < count; i++) {
                pos = msgpack_validate_value(data, pos);
            }
            return pos;
        case 0xde:
        case 0xdf:
            if (marker == 0xde) {
                count = msgpack_read_u16(data, pos);
                pos += 2;
            } else {
                count = msgpack_read_u32(data, pos);
                pos += 4;
            }
            {
                std::unordered_set<std::string_view> keys;
                for (uint64_t i = 0; i < count; i++) {
                    msgpack_require_bytes(data, pos, 1);
                    if (!msgpack_marker_is_string(data[pos])) {
                        throw z::DeserializationError("MessagePack map key is not a string");
                    }
                    const size_t key_start = pos;
                    pos = msgpack_validate_value(data, pos);
                    z::MsgPackDeserializer key_reader(
                        data.subspan(key_start, pos - key_start));
                    if (!keys.insert(key_reader.asStringView()).second) {
                        throw z::DeserializationError("duplicate MessagePack map key");
                    }
                    pos = msgpack_validate_value(data, pos);
                }
            }
            return pos;
        default:
            throw z::DeserializationError("unsupported or reserved MessagePack marker");
    }

    msgpack_require_bytes(data, pos, payload_size);
    return pos + payload_size;
}

// Used throughout the JsonbValue-tree builders below (reader_value_to_jsonb
// and friends): pushJsonbValue does no validation of its own -- a jbvString
// is just a stored {char*,int} pointer/length pair, byte-copied verbatim by
// JsonbValueToJsonb later -- so every decoded string has to be checked here
// before being handed to pushJsonbValue.
static void validate_jsonb_string(std::string_view value)
{
    if (value.find('\0') != std::string_view::npos) {
        throw z::DeserializationError("decoded string contains NUL");
    }
    if (!pg_verify_mbstr(GetDatabaseEncoding(), value.data(), value.size(), true)) {
        throw z::DeserializationError(
            "decoded string is invalid in the database encoding");
    }
}

// ===== Numeric -> Numeric helpers for the JsonbValue-tree builders below =====
//
// jbvNumeric needs an actual Numeric datum (see JsonbValue's tagged union),
// not text -- these build one directly from the decoded wire value, no
// full-document JSON-text/lexer pass involved.

static inline Numeric jsonb_numeric_from_int64(int64_t v)
{
    return int64_to_numeric(v);
}

// No uint64_to_numeric exists in PostgreSQL. Values that fit in int64 (the
// overwhelming majority) take the exact, textless int64_to_numeric path;
// only full-width unsigned wire integers above INT64_MAX fall back to a
// decimal-text round trip through numeric_in -- still just one small
// per-scalar text conversion, not the whole-document text/lexer pass this
// project exists to eliminate.
static inline Numeric jsonb_numeric_from_uint64(uint64_t v)
{
    if (v <= static_cast<uint64_t>(INT64_MAX)) {
        return int64_to_numeric(static_cast<int64_t>(v));
    }
    std::array<char, 24> buffer; // uint64_t max is 20 digits
    auto converted = std::to_chars(buffer.data(), buffer.data() + buffer.size(), v);
    if (converted.ec != std::errc()) {
        throw z::DeserializationError("failed to format decoded number");
    }
    *converted.ptr = '\0';
    return DatumGetNumeric(DirectFunctionCall3(
        numeric_in, CStringGetDatum(buffer.data()), ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1)));
}

// PostgreSQL's own float8_numeric formats internally via "%.*g" with
// DBL_DIG (15 significant digits) -- not guaranteed round-trip-exact for
// every double. This extension's existing text path instead formats via
// std::to_chars(..., max_digits10) (17 digits, round-trip-exact) before
// jsonb_in's lexer parses it -- using float8_numeric directly here would be
// a silent precision *regression* versus that existing behavior. Keeps the
// same max_digits10 text formatting, then numeric_in on that text, to
// preserve exact current precision while still skipping the whole-document
// JSON-text/lexer pass (the actual cost driver: escaping, structural
// parsing, one giant string buffer per document) -- just one small
// per-float-leaf text round trip instead.
static inline Numeric jsonb_numeric_from_double(double v)
{
    std::array<char, 64> buffer;
    auto converted = std::to_chars(buffer.data(), buffer.data() + buffer.size(), v,
                                    std::chars_format::general,
                                    std::numeric_limits<double>::max_digits10);
    if (converted.ec != std::errc()) {
        throw z::DeserializationError("failed to format decoded number");
    }
    *converted.ptr = '\0';
    return DatumGetNumeric(DirectFunctionCall3(
        numeric_in, CStringGetDatum(buffer.data()), ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1)));
}

// ===== Direct Reader-to-JsonbValue tree builders (no JSON-text pass) =====
//
// Populates a JsonbValue for leaf kinds only (null/bool/int/uint/float/
// string) -- NOT array/map/blob, which are container-shaped and handled by
// reader_value_to_jsonb below. Shared between that recursive walker and
// reader_to_jsonb's bare-root-scalar case (jsonb permits a scalar as the
// whole document).
template<typename V>
    requires z::ValueView<V>
static void reader_scalar_to_jsonb_value(JsonbValue& out, const V& value)
{
    if (value.isNull()) {
        out.type = jbvNull;
    } else if (value.isBool()) {
        out.type = jbvBool;
        out.val.boolean = value.asBool();
    } else if (value.isUInt()) {
        out.type = jbvNumeric;
        out.val.numeric = jsonb_numeric_from_uint64(value.asUInt64());
    } else if (value.isInt()) {
        out.type = jbvNumeric;
        out.val.numeric = jsonb_numeric_from_int64(value.asInt64());
    } else if (value.isFloat()) {
        const double number = value.asDouble();
        if (std::isfinite(number)) {
            out.type = jbvNumeric;
            out.val.numeric = jsonb_numeric_from_double(number);
        } else if (std::isnan(number)) {
            out.type = jbvString;
            out.val.string.val = const_cast<char*>("NaN");
            out.val.string.len = 3;
        } else {
            const char* text = number > 0 ? "Infinity" : "-Infinity";
            out.type = jbvString;
            out.val.string.val = const_cast<char*>(text);
            out.val.string.len = static_cast<int>(std::strlen(text));
        }
    } else if (value.isString()) {
        auto sv = value.asStringView();
        validate_jsonb_string(sv);
        out.type = jbvString;
        // Zero-copy: points directly into the source wire buffer. Safe
        // because pushJsonbValue only stores the pointer -- the byte copy
        // happens later, inside JsonbValueToJsonb -- and that buffer (the
        // bytea PG_GETARG argument backing `value`) outlives this whole
        // call. See reader_value_to_jsonb's isBlob() branch for the one
        // case (derived, not source-backed, strings) that needs the
        // blob_arena instead.
        out.val.string.val = const_cast<char*>(sv.data());
        out.val.string.len = static_cast<int>(sv.size());
    } else {
        throw z::DeserializationError("unsupported scalar value");
    }
}

/*
 * reader_value_to_jsonb - direct Reader-concept-to-JsonbValue-tree walker,
 * shared by msgpack/ion/bson/beve's X_to_jsonb/X_populate_record(set).
 * Mirrors reader_value_to_json's exact dispatch order and conventions
 * (including the ["~b",base64,"base64"] blob tag) but drives PostgreSQL's
 * own pushJsonbValue directly instead of building JSON text that jsonb_in
 * would otherwise have to re-lex -- see reader_to_jsonb below for the
 * entry point and the scoping plan for why (skips the whole-document
 * JSON-text/lexer round trip; only individual numeric leaves that can't
 * map onto a direct C-to-Numeric conversion still go through a small
 * per-scalar text round trip, see jsonb_numeric_from_{uint64,double}).
 *
 * Returns the JsonbValue* from its own final pushJsonbValue call: NULL for
 * nested calls (there's still an open parent frame), non-NULL exactly at
 * the outermost call once the whole tree is complete -- reader_to_jsonb
 * uses that as the value to finalize.
 *
 * blob_arena owns any string this function derives rather than views
 * zero-copy from the source wire bytes (currently: only the base64-encoded
 * blob tag). pushJsonbValue's jbvString stores a {char*,int} pointer/length
 * pair, not a copy -- the actual byte copy happens later, inside
 * JsonbValueToJsonb -- so any derived string must stay alive until that
 * final call. PgBlobArena's copies are palloc'd and never move, so
 * pointers into earlier strings stay valid as more are stored, and they are
 * freed with the memory context even if the build ends in an error.
 */
// A string kept alive for the whole jsonb build (see the arena note below).
struct PgArenaString {
    char* ptr;
    size_t len;
    char* data() const { return ptr; }
    size_t size() const { return len; }
    operator std::string_view() const { return {ptr, len}; }
};

// Owns the strings a decoder derives rather than views in the source bytes.
// Their memory is palloc'd in the current memory context, not held by C++
// objects: JsonbValueToJsonb() and pushJsonbValue() raise PostgreSQL errors
// (e.g. a document over jsonb's 256 MB limit), and the longjmp would skip a
// C++ container's destructor - a std::deque<std::string> arena leaked every
// derived string on such an error (~300 MB per call for one large CBOR text
// string). Copies are stable: storing more never moves earlier strings.
class PgBlobArena {
public:
    PgArenaString store(std::string_view value)
    {
        char* copy = static_cast<char*>(palloc_extended(value.size() + 1, MCXT_ALLOC_HUGE));
        memcpy(copy, value.data(), value.size());
        copy[value.size()] = '\0';
        return PgArenaString{copy, value.size()};
    }
};

template<typename V>
    requires z::ValueView<V>
static JsonbValue* reader_value_to_jsonb(
    JsonbParseState** pstate, JsonbIteratorToken scalar_token,
    const V& value, PgBlobArena& blob_arena)
{
    pgz_check_stack_depth();
    if (value.isBlob()) {
        pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);

        JsonbValue tag;
        tag.type = jbvString;
        tag.val.string.val = const_cast<char*>("~b");
        tag.val.string.len = 2;
        pushJsonbValue(pstate, WJB_ELEM, &tag);

        // Derived (base64-encoded), not source-backed -- must outlive this
        // whole tree build, not just this call. See the arena note above.
        PgArenaString encoded = blob_arena.store(z::base64Encode(value.asBlob()));
        JsonbValue enc;
        enc.type = jbvString;
        enc.val.string.val = encoded.data();
        enc.val.string.len = static_cast<int>(encoded.size());
        pushJsonbValue(pstate, WJB_ELEM, &enc);

        JsonbValue fmt;
        fmt.type = jbvString;
        fmt.val.string.val = const_cast<char*>("base64");
        fmt.val.string.len = 6;
        pushJsonbValue(pstate, WJB_ELEM, &fmt);

        return pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
    } else if (value.isArray()) {
        pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);
        for (auto&& element : value.elements()) {
            reader_value_to_jsonb(pstate, WJB_ELEM, element, blob_arena);
        }
        return pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
    } else if (value.isMap()) {
        pushJsonbValue(pstate, WJB_BEGIN_OBJECT, nullptr);
        for (auto&& entry : value.mapEntries()) {
            validate_jsonb_string(entry.key);
            JsonbValue key;
            key.type = jbvString;
            key.val.string.val = const_cast<char*>(entry.key.data());
            key.val.string.len = static_cast<int>(entry.key.size());
            pushJsonbValue(pstate, WJB_KEY, &key);
            reader_value_to_jsonb(pstate, WJB_VALUE, entry.value, blob_arena);
        }
        return pushJsonbValue(pstate, WJB_END_OBJECT, nullptr);
    } else {
        JsonbValue v;
        reader_scalar_to_jsonb_value(v, value);
        return pushJsonbValue(pstate, scalar_token, &v);
    }
}

/*
 * reader_to_jsonb - top-level entry point: decode `root` (a zerialize
 * Reader-concept value -- msgpack/ion/bson/beve's Deserializer, all of
 * which satisfy z::ValueView) directly into a Jsonb*, with no JSON-text
 * intermediate. Replaces X_decode_to_json_text(...) +
 * DirectFunctionCall1(jsonb_in, ...) for these four formats.
 */
template<typename V>
    requires z::ValueView<V>
static Jsonb* reader_to_jsonb(const V& root)
{
    if (!root.isArray() && !root.isMap() && !root.isBlob()) {
        // Bare scalar document (jsonb permits this, matching jsonb_in) --
        // JsonbValueToJsonb has a documented raw-scalar path for exactly
        // this case (wraps it in a synthetic 1-element rawScalar array);
        // no JsonbParseState/pushJsonbValue involved at all.
        JsonbValue v;
        reader_scalar_to_jsonb_value(v, root);
        return JsonbValueToJsonb(&v);
    }
    JsonbParseState* pstate = nullptr;
    PgBlobArena blob_arena;
    JsonbValue* result = reader_value_to_jsonb(&pstate, WJB_VALUE, root, blob_arena);
    return JsonbValueToJsonb(result);
}

/*
 * Populates `out` for true-scalar FlexBuffer references only (Null/Bool/
 * UInt/Int/Float/String) -- never Map/AnyVector/Blob, which are container-
 * shaped (Blob emits a 3-element ["~b", base64, "base64"] array, same as
 * every other format's blob tag) and handled by flex_value_to_jsonb below.
 * Shared between that recursive walker (nested scalars, where a pstate/
 * token is always available) and flexbuffers_decode_to_jsonb's bare-root-
 * scalar case, which builds the JsonbValue directly via JsonbValueToJsonb
 * without ever touching pushJsonbValue/JsonbParseState.
 *
 * FlexBuffer strings are zero-copy views into the underlying buffer (see
 * flatbuffers/flexbuffers.h's String::c_str(), a raw data_ pointer) so, like
 * ZERA, no blob_arena entry is needed here -- only the blob branch below
 * needs one, for its derived base64 string.
 */
static void flex_scalar_to_jsonb_value(
    const ::flexbuffers::Reference& value, JsonbValue& out)
{
    if (value.IsNull()) {
        out.type = jbvNull;
    } else if (value.IsBool()) {
        out.type = jbvBool;
        out.val.boolean = value.AsBool();
    } else if (value.IsUInt()) {
        out.type = jbvNumeric;
        out.val.numeric = jsonb_numeric_from_uint64(value.AsUInt64());
    } else if (value.IsInt()) {
        out.type = jbvNumeric;
        out.val.numeric = jsonb_numeric_from_int64(value.AsInt64());
    } else if (value.IsFloat()) {
        const double number = value.AsDouble();
        if (std::isfinite(number)) {
            out.type = jbvNumeric;
            out.val.numeric = jsonb_numeric_from_double(number);
        } else if (std::isnan(number)) {
            out.type = jbvString;
            out.val.string.val = const_cast<char*>("NaN");
            out.val.string.len = 3;
        } else {
            const char* text = number > 0 ? "Infinity" : "-Infinity";
            out.type = jbvString;
            out.val.string.val = const_cast<char*>(text);
            out.val.string.len = static_cast<int>(std::strlen(text));
        }
    } else if (value.IsString()) {
        auto string_value = value.AsString();
        std::string_view sv(string_value.c_str(), string_value.size());
        validate_jsonb_string(sv);
        out.type = jbvString;
        out.val.string.val = const_cast<char*>(sv.data());
        out.val.string.len = static_cast<int>(sv.size());
    } else {
        throw z::DeserializationError("unsupported FlexBuffer scalar value");
    }
}

/*
 * Recursive FlexBuffer-Reference-to-JsonbValue-tree walker: mirrors the
 * former flex_reference_to_json's exact structure (duplicate-key check,
 * 3-way vector dispatch) but pushes JsonbValues via pushJsonbValue instead
 * of appending JSON text, so callers avoid the jsonb_in lex/parse round
 * trip entirely.
 */
static JsonbValue* flex_value_to_jsonb(
    const ::flexbuffers::Reference& value,
    JsonbParseState** pstate, JsonbIteratorToken scalar_token,
    PgBlobArena& blob_arena)
{
    pgz_check_stack_depth();
    JsonbValue* result = nullptr;
    if (value.IsMap()) {
        auto map = value.AsMap();
        auto keys = map.Keys();
        auto values = map.Values();
        std::unordered_set<std::string_view> seen_keys;

        pushJsonbValue(pstate, WJB_BEGIN_OBJECT, nullptr);
        for (size_t i = 0; i < keys.size(); i++) {
            auto key_value = keys[i].AsString();
            std::string_view key(key_value.c_str(), key_value.size());
            if (!seen_keys.insert(key).second) {
                throw z::DeserializationError("duplicate FlexBuffer map key");
            }
            validate_jsonb_string(key);
            JsonbValue keyv;
            keyv.type = jbvString;
            keyv.val.string.val = const_cast<char*>(key.data());
            keyv.val.string.len = static_cast<int>(key.size());
            pushJsonbValue(pstate, WJB_KEY, &keyv);
            flex_value_to_jsonb(values[i], pstate, WJB_VALUE, blob_arena);
        }
        result = pushJsonbValue(pstate, WJB_END_OBJECT, nullptr);
    } else if (value.IsBlob()) {
        auto blob = value.AsBlob();
        auto bytes = std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(blob.data()), blob.size());

        pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);
        JsonbValue tag_v;
        tag_v.type = jbvString;
        tag_v.val.string.val = const_cast<char*>("~b");
        tag_v.val.string.len = 2;
        pushJsonbValue(pstate, WJB_ELEM, &tag_v);

        PgArenaString encoded = blob_arena.store(z::base64Encode(bytes));
        JsonbValue enc_v;
        enc_v.type = jbvString;
        enc_v.val.string.val = encoded.data();
        enc_v.val.string.len = static_cast<int>(encoded.size());
        pushJsonbValue(pstate, WJB_ELEM, &enc_v);

        JsonbValue fmt_v;
        fmt_v.type = jbvString;
        fmt_v.val.string.val = const_cast<char*>("base64");
        fmt_v.val.string.len = 6;
        pushJsonbValue(pstate, WJB_ELEM, &fmt_v);
        result = pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
    } else if (value.IsAnyVector()) {
        auto append_vector = [&](const auto& vector) -> JsonbValue* {
            pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);
            for (size_t i = 0; i < vector.size(); i++) {
                flex_value_to_jsonb(vector[i], pstate, WJB_ELEM, blob_arena);
            }
            return pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
        };

        if (value.IsTypedVector()) {
            result = append_vector(value.AsTypedVector());
        } else if (value.IsFixedTypedVector()) {
            result = append_vector(value.AsFixedTypedVector());
        } else {
            result = append_vector(value.AsVector());
        }
    } else {
        JsonbValue v;
        flex_scalar_to_jsonb_value(value, v);
        result = pushJsonbValue(pstate, scalar_token, &v);
    }
    return result;
}

struct CborHead {
    uint8_t major;
    uint8_t additional;
    uint64_t value;
    size_t next;
    bool indefinite;
};

static inline void cbor_require_bytes(
    std::span<const uint8_t> data, size_t pos, size_t count)
{
    if (pos > data.size() || count > data.size() - pos) {
        throw z::DeserializationError("truncated CBOR value");
    }
}

static CborHead cbor_read_head(std::span<const uint8_t> data, size_t pos)
{
    cbor_require_bytes(data, pos, 1);
    const uint8_t initial = data[pos++];
    CborHead head{static_cast<uint8_t>(initial >> 5),
                  static_cast<uint8_t>(initial & 0x1f), 0, pos, false};

    if (head.additional < 24) {
        head.value = head.additional;
        return head;
    }
    if (head.additional == 31) {
        head.indefinite = true;
        return head;
    }
    if (head.additional >= 28) {
        throw z::DeserializationError("reserved CBOR additional information");
    }

    const size_t width = size_t{1} << (head.additional - 24);
    cbor_require_bytes(data, pos, width);
    for (size_t i = 0; i < width; i++) {
        head.value = (head.value << 8) | data[pos + i];
    }
    head.next = pos + width;
    return head;
}

static size_t cbor_parse_text(
    std::span<const uint8_t> data, size_t pos, std::string* result)
{
    CborHead head = cbor_read_head(data, pos);
    if (head.major != 3) {
        throw z::DeserializationError("CBOR map key is not a text string");
    }

    if (!head.indefinite) {
        if (head.value > std::numeric_limits<size_t>::max()) {
            throw z::DeserializationError("CBOR text string is too large");
        }
        const size_t length = static_cast<size_t>(head.value);
        cbor_require_bytes(data, head.next, length);
        result->assign(reinterpret_cast<const char*>(data.data() + head.next), length);
        return head.next + length;
    }

    result->clear();
    pos = head.next;
    for (;;) {
        cbor_require_bytes(data, pos, 1);
        if (data[pos] == 0xff) {
            return pos + 1;
        }
        CborHead chunk = cbor_read_head(data, pos);
        if (chunk.major != 3 || chunk.indefinite) {
            throw z::DeserializationError("invalid CBOR text string chunk");
        }
        if (chunk.value > std::numeric_limits<size_t>::max()) {
            throw z::DeserializationError("CBOR text string chunk is too large");
        }
        const size_t length = static_cast<size_t>(chunk.value);
        cbor_require_bytes(data, chunk.next, length);
        result->append(
            reinterpret_cast<const char*>(data.data() + chunk.next), length);
        pos = chunk.next + length;
    }
}

static size_t cbor_parse_bytes(
    std::span<const uint8_t> data, size_t pos, std::vector<std::byte>* result)
{
    CborHead head = cbor_read_head(data, pos);
    if (head.major != 2) {
        throw z::DeserializationError("CBOR value is not a byte string");
    }

    result->clear();
    if (!head.indefinite) {
        if (head.value > std::numeric_limits<size_t>::max()) {
            throw z::DeserializationError("CBOR byte string is too large");
        }
        const size_t length = static_cast<size_t>(head.value);
        cbor_require_bytes(data, head.next, length);
        const auto* begin = reinterpret_cast<const std::byte*>(
            data.data() + head.next);
        result->assign(begin, begin + length);
        return head.next + length;
    }

    pos = head.next;
    for (;;) {
        cbor_require_bytes(data, pos, 1);
        if (data[pos] == 0xff) {
            return pos + 1;
        }
        CborHead chunk = cbor_read_head(data, pos);
        if (chunk.major != 2 || chunk.indefinite) {
            throw z::DeserializationError("invalid CBOR byte string chunk");
        }
        if (chunk.value > std::numeric_limits<size_t>::max()) {
            throw z::DeserializationError("CBOR byte string chunk is too large");
        }
        const size_t length = static_cast<size_t>(chunk.value);
        cbor_require_bytes(data, chunk.next, length);
        const auto* begin = reinterpret_cast<const std::byte*>(
            data.data() + chunk.next);
        result->insert(result->end(), begin, begin + length);
        pos = chunk.next + length;
    }
}

static double cbor_decode_half(uint16_t bits)
{
    const bool negative = (bits & 0x8000) != 0;
    const uint16_t exponent = (bits >> 10) & 0x1f;
    const uint16_t fraction = bits & 0x03ff;

    if (exponent == 0) {
        if (fraction == 0) return negative ? -0.0 : 0.0;
        const double value = std::ldexp(static_cast<double>(fraction), -24);
        return negative ? -value : value;
    }
    if (exponent == 0x1f) {
        if (fraction != 0) return std::numeric_limits<double>::quiet_NaN();
        return negative ? -std::numeric_limits<double>::infinity()
                        : std::numeric_limits<double>::infinity();
    }

    const double mantissa = 1.0 + static_cast<double>(fraction) / 1024.0;
    const double value = std::ldexp(mantissa, static_cast<int>(exponent) - 15);
    return negative ? -value : value;
}

static void cbor_float_to_jsonb_value(double number, JsonbValue& out)
{
    if (std::isfinite(number)) {
        out.type = jbvNumeric;
        out.val.numeric = jsonb_numeric_from_double(number);
    } else if (std::isnan(number)) {
        out.type = jbvString;
        out.val.string.val = const_cast<char*>("NaN");
        out.val.string.len = 3;
    } else {
        const char* text = number > 0 ? "Infinity" : "-Infinity";
        out.type = jbvString;
        out.val.string.val = const_cast<char*>(text);
        out.val.string.len = static_cast<int>(std::strlen(text));
    }
}

// CBOR-wire-encoding-specific: major-type-1 magnitude M means the actual
// value is -(M+1), which can go as low as -2^64 -- wider than any integer
// type -- so this doesn't fit the generic jsonb_numeric_from_* helpers
// above and stays local to CBOR's decode path.
static Numeric jsonb_numeric_from_cbor_negative(uint64_t head_value)
{
    if (head_value <= static_cast<uint64_t>(INT64_MAX)) {
        return jsonb_numeric_from_int64(-1 - static_cast<int64_t>(head_value));
    }
    if (head_value == UINT64_MAX) {
        // -2^64 exactly; no integer type holds the magnitude at all, but
        // it's one fixed literal, so a direct numeric_in call (not a
        // generic text-formatting path) is fine here.
        return DatumGetNumeric(DirectFunctionCall3(numeric_in,
            CStringGetDatum("-18446744073709551616"),
            ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1)));
    }
    // head_value+1 fits in uint64 (checked above) but not int64 -- get its
    // magnitude via the existing >INT64_MAX path in jsonb_numeric_from_
    // uint64, then negate directly via PostgreSQL's own numeric_uminus
    // rather than another text round trip.
    Numeric magnitude = jsonb_numeric_from_uint64(head_value + 1);
    return DatumGetNumeric(DirectFunctionCall1(numeric_uminus, NumericGetDatum(magnitude)));
}

/*
 * Populates `out` for true-scalar CBOR major types only (0/1/3/7 -- unsigned
 * int, negative int, text string, and the simple/float/bool/null major
 * type) -- never 2/4/5 (byte string/array/map), which are container-shaped
 * (a byte string emits a 3-element ["~b", base64, "base64"] array, same as
 * every other format's blob tag) and handled by cbor_value_to_jsonb below.
 * Shared between that recursive walker (nested scalars, where a pstate/
 * token is always available) and cbor_decode_to_jsonb's bare-root-scalar
 * case, which builds the JsonbValue directly via JsonbValueToJsonb without
 * ever touching pushJsonbValue/JsonbParseState.
 *
 * Unlike ZERA/FlexBuffers, cbor_parse_text always materializes into a
 * caller-owned std::string (see its own definition above) even for the
 * simple, non-chunked case -- so, unlike those two formats, CBOR's string
 * values (here) *and* map keys (in cbor_value_to_jsonb) need a blob_arena
 * entry too, not just its byte-string/blob branch.
 *
 * Returns the cursor position just past this value, same as the former
 * cbor_value_to_json -- CBOR's recursive walk is byte-cursor-driven (unlike
 * ZERA's fixed-stride ValueRefs or FlexBuffers' self-describing Reference
 * API), so, unlike those two formats' _value_to_jsonb, this return value is
 * load-bearing: callers use it to advance their own cursor and to detect
 * trailing bytes after the top-level value.
 */
static size_t cbor_scalar_to_jsonb_value(
    std::span<const uint8_t> data, size_t pos, JsonbValue& out,
    PgBlobArena& blob_arena)
{
    CborHead head = cbor_read_head(data, pos);
    if (head.major <= 1 && head.indefinite) {
        throw z::DeserializationError("indefinite CBOR integer");
    }

    switch (head.major) {
        case 0:
            out.type = jbvNumeric;
            out.val.numeric = jsonb_numeric_from_uint64(head.value);
            return head.next;
        case 1:
            out.type = jbvNumeric;
            out.val.numeric = jsonb_numeric_from_cbor_negative(head.value);
            return head.next;
        case 3:
        {
            std::string text_value;
            const size_t next = cbor_parse_text(data, pos, &text_value);
            PgArenaString stored = blob_arena.store(text_value);
            std::string_view sv(stored);
            validate_jsonb_string(sv);
            out.type = jbvString;
            out.val.string.val = stored.data();
            out.val.string.len = static_cast<int>(stored.size());
            return next;
        }
        case 7:
            if (head.indefinite) {
                throw z::DeserializationError("unexpected CBOR break marker");
            }
            if (head.additional == 20 || head.additional == 21) {
                out.type = jbvBool;
                out.val.boolean = (head.additional == 21);
                return head.next;
            }
            if (head.additional == 22) {
                out.type = jbvNull;
                return head.next;
            }
            if (head.additional == 25) {
                cbor_float_to_jsonb_value(
                    cbor_decode_half(static_cast<uint16_t>(head.value)), out);
                return head.next;
            }
            if (head.additional == 26) {
                cbor_float_to_jsonb_value(
                    std::bit_cast<float>(static_cast<uint32_t>(head.value)), out);
                return head.next;
            }
            if (head.additional == 27) {
                cbor_float_to_jsonb_value(std::bit_cast<double>(head.value), out);
                return head.next;
            }
            throw z::DeserializationError("unsupported CBOR simple value");
        default:
            pg_unreachable();
    }
}

/*
 * Recursive CBOR-to-JsonbValue-tree walker: mirrors the former
 * cbor_value_to_json's exact structure (indefinite-length handling for
 * byte strings/text strings/arrays/maps, duplicate-key check) but pushes
 * JsonbValues via pushJsonbValue instead of appending JSON text, so callers
 * avoid the jsonb_in lex/parse round trip entirely. True scalars (major
 * 0/1/3/7) delegate to cbor_scalar_to_jsonb_value above rather than
 * duplicating that logic. Fills *out_value with the pushed JsonbValue*,
 * same purpose as reader_value_to_jsonb/zera_value_to_jsonb's return value
 * for those formats -- returned via an out-param here because the
 * function's actual return value is the consumed-bytes cursor (see
 * cbor_scalar_to_jsonb_value's comment above for why that's load-bearing
 * for CBOR specifically).
 */
static size_t cbor_value_to_jsonb(
    std::span<const uint8_t> data, size_t pos,
    JsonbParseState** pstate, JsonbIteratorToken scalar_token,
    PgBlobArena& blob_arena, JsonbValue** out_value)
{
    pgz_check_stack_depth();
    CborHead head = cbor_read_head(data, pos);

    if (head.major <= 1 && head.indefinite) {
        throw z::DeserializationError("indefinite CBOR integer");
    }

    switch (head.major) {
        case 0:
        case 1:
        case 3:
        case 7:
        {
            JsonbValue v;
            const size_t next = cbor_scalar_to_jsonb_value(data, pos, v, blob_arena);
            *out_value = pushJsonbValue(pstate, scalar_token, &v);
            return next;
        }
        case 2:
        {
            std::vector<std::byte> bytes;
            const size_t next = cbor_parse_bytes(data, pos, &bytes);

            pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);
            JsonbValue tag_v;
            tag_v.type = jbvString;
            tag_v.val.string.val = const_cast<char*>("~b");
            tag_v.val.string.len = 2;
            pushJsonbValue(pstate, WJB_ELEM, &tag_v);

            PgArenaString encoded = blob_arena.store(z::base64Encode(bytes));
            JsonbValue enc_v;
            enc_v.type = jbvString;
            enc_v.val.string.val = encoded.data();
            enc_v.val.string.len = static_cast<int>(encoded.size());
            pushJsonbValue(pstate, WJB_ELEM, &enc_v);

            JsonbValue fmt_v;
            fmt_v.type = jbvString;
            fmt_v.val.string.val = const_cast<char*>("base64");
            fmt_v.val.string.len = 6;
            pushJsonbValue(pstate, WJB_ELEM, &fmt_v);
            *out_value = pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
            return next;
        }
        case 4:
        {
            pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);
            size_t cursor = head.next;
            uint64_t index = 0;
            JsonbValue* child = nullptr;
            if (head.indefinite) {
                while (true) {
                    cbor_require_bytes(data, cursor, 1);
                    if (data[cursor] == 0xff) {
                        cursor++;
                        break;
                    }
                    index++;
                    cursor = cbor_value_to_jsonb(
                        data, cursor, pstate, WJB_ELEM, blob_arena, &child);
                }
            } else {
                for (; index < head.value; index++) {
                    cursor = cbor_value_to_jsonb(
                        data, cursor, pstate, WJB_ELEM, blob_arena, &child);
                }
            }
            *out_value = pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
            return cursor;
        }
        case 5:
        {
            pushJsonbValue(pstate, WJB_BEGIN_OBJECT, nullptr);
            size_t cursor = head.next;
            uint64_t index = 0;
            std::unordered_set<std::string_view> keys;
            JsonbValue* child = nullptr;
            auto append_entry = [&]() {
                std::string key;
                cursor = cbor_parse_text(data, cursor, &key);
                PgArenaString key_stored = blob_arena.store(key);
                std::string_view key_view(key_stored);
                if (!keys.insert(key_view).second) {
                    throw z::DeserializationError("duplicate CBOR map key");
                }
                validate_jsonb_string(key_view);
                JsonbValue keyv;
                keyv.type = jbvString;
                keyv.val.string.val = key_stored.data();
                keyv.val.string.len = static_cast<int>(key_stored.size());
                pushJsonbValue(pstate, WJB_KEY, &keyv);
                index++;
                cursor = cbor_value_to_jsonb(
                    data, cursor, pstate, WJB_VALUE, blob_arena, &child);
            };

            if (head.indefinite) {
                while (true) {
                    cbor_require_bytes(data, cursor, 1);
                    if (data[cursor] == 0xff) {
                        cursor++;
                        break;
                    }
                    append_entry();
                }
            } else {
                while (index < head.value) append_entry();
            }
            *out_value = pushJsonbValue(pstate, WJB_END_OBJECT, nullptr);
            return cursor;
        }
        case 6:
            throw z::DeserializationError("CBOR semantic tags are not supported");
        default:
            pg_unreachable();
    }
}

struct ZeraDecodeContext {
    std::span<const uint8_t> envelope;
    std::span<const uint8_t> arena;
    std::unordered_set<uint32_t> active_refs;
};

static inline void zera_require_span(
    std::span<const uint8_t> data, size_t offset, size_t length,
    const char* message)
{
    if (offset > data.size() || length > data.size() - offset) {
        throw z::DeserializationError(message);
    }
}

/*
 * Populates `out` for scalar ZERA tags only (Null/Bool/I64/U64/F64/String)
 * -- never Array/Object/TypedArray, which are container-shaped and handled
 * by zera_value_to_jsonb below. Shared between that recursive walker (for
 * nested scalars, where a pstate/token is always available to push into)
 * and zera_decode_to_jsonb's bare-root-scalar case, which builds the
 * JsonbValue directly via JsonbValueToJsonb without ever touching
 * pushJsonbValue/JsonbParseState.
 */
static void zera_scalar_to_jsonb_value(
    ZeraDecodeContext& context, uint32_t ref_offset, JsonbValue& out)
{
    zera_require_span(
        context.envelope, ref_offset, 16, "ZERA ValueRef is out of bounds");
    const uint8_t* ref = context.envelope.data() + ref_offset;
    const auto tag = static_cast<z::zera::Tag>(ref[0]);
    const uint8_t flags = ref[1];
    const uint16_t aux = z::zera::read_u16_le(ref + 2);
    const uint32_t a = z::zera::read_u32_le(ref + 4);
    const uint32_t b = z::zera::read_u32_le(ref + 8);

    auto require_no_flags = [&]() {
        if (flags != 0) {
            throw z::DeserializationError("non-string ZERA value has flags");
        }
    };

    switch (tag) {
        case z::zera::Tag::Null:
            require_no_flags();
            out.type = jbvNull;
            return;
        case z::zera::Tag::Bool:
            require_no_flags();
            if (aux > 1) throw z::DeserializationError("invalid ZERA boolean");
            out.type = jbvBool;
            out.val.boolean = (aux == 1);
            return;
        case z::zera::Tag::I64:
        {
            require_no_flags();
            const uint64_t bits = static_cast<uint64_t>(a) |
                                  (static_cast<uint64_t>(b) << 32);
            out.type = jbvNumeric;
            out.val.numeric = jsonb_numeric_from_int64(static_cast<int64_t>(bits));
            return;
        }
        case z::zera::Tag::U64:
        {
            require_no_flags();
            const uint64_t value = static_cast<uint64_t>(a) |
                                   (static_cast<uint64_t>(b) << 32);
            out.type = jbvNumeric;
            out.val.numeric = jsonb_numeric_from_uint64(value);
            return;
        }
        case z::zera::Tag::F64:
        {
            require_no_flags();
            const uint64_t bits = static_cast<uint64_t>(a) |
                                  (static_cast<uint64_t>(b) << 32);
            const double number = std::bit_cast<double>(bits);
            if (std::isfinite(number)) {
                out.type = jbvNumeric;
                out.val.numeric = jsonb_numeric_from_double(number);
            } else if (std::isnan(number)) {
                out.type = jbvString;
                out.val.string.val = const_cast<char*>("NaN");
                out.val.string.len = 3;
            } else {
                const char* text = number > 0 ? "Infinity" : "-Infinity";
                out.type = jbvString;
                out.val.string.val = const_cast<char*>(text);
                out.val.string.len = static_cast<int>(std::strlen(text));
            }
            return;
        }
        case z::zera::Tag::String:
        {
            if ((flags & ~uint8_t{1}) != 0) {
                throw z::DeserializationError("unknown ZERA string flags");
            }
            std::string_view value;
            if ((flags & 1) != 0) {
                if (aux > z::zera::InlineMax) {
                    throw z::DeserializationError("ZERA inline string is too long");
                }
                value = std::string_view(
                    reinterpret_cast<const char*>(ref + 4), aux);
            } else {
                zera_require_span(
                    context.arena, a, b, "ZERA string arena span is out of bounds");
                value = std::string_view(
                    reinterpret_cast<const char*>(context.arena.data() + a), b);
            }
            validate_jsonb_string(value);
            out.type = jbvString;
            out.val.string.val = const_cast<char*>(value.data());
            out.val.string.len = static_cast<int>(value.size());
            return;
        }
        default:
            throw z::DeserializationError("unknown ZERA value tag");
    }
}

/*
 * Recursive ZERA-envelope-to-JsonbValue-tree walker: mirrors
 * zera_value_to_json's exact structure (bounds checks, cycle detection,
 * container recursion) but pushes JsonbValues via pushJsonbValue instead
 * of appending JSON text, so callers avoid the jsonb_in lex/parse round
 * trip entirely. ZERA's string spans (inline-in-envelope or arena-backed)
 * are already zero-copy views into the wire buffer, so unlike CBOR's
 * always-materializing parser, no blob_arena entry is needed for them --
 * only the base64-encoded TypedArray blob tag needs one.
 */
static JsonbValue* zera_value_to_jsonb(
    ZeraDecodeContext& context, uint32_t ref_offset,
    JsonbParseState** pstate, JsonbIteratorToken scalar_token,
    size_t depth, PgBlobArena& blob_arena)
{
    pgz_check_cancel();
    if (depth > 64) {
        throw z::DeserializationError("ZERA nesting depth exceeds 64");
    }
    zera_require_span(
        context.envelope, ref_offset, 16, "ZERA ValueRef is out of bounds");
    if (!context.active_refs.insert(ref_offset).second) {
        throw z::DeserializationError("cyclic ZERA envelope reference");
    }

    const uint8_t* ref = context.envelope.data() + ref_offset;
    const auto tag = static_cast<z::zera::Tag>(ref[0]);
    const uint8_t flags = ref[1];
    const uint16_t aux = z::zera::read_u16_le(ref + 2);
    const uint32_t a = z::zera::read_u32_le(ref + 4);
    const uint32_t b = z::zera::read_u32_le(ref + 8);
    const uint32_t c = z::zera::read_u32_le(ref + 12);

    auto require_no_flags = [&]() {
        if (flags != 0) {
            throw z::DeserializationError("non-string ZERA value has flags");
        }
    };

    JsonbValue* result = nullptr;
    switch (tag) {
        case z::zera::Tag::Array:
        {
            require_no_flags();
            zera_require_span(
                context.envelope, a, 4, "ZERA array payload is out of bounds");
            const uint32_t count = z::zera::read_u32_le(context.envelope.data() + a);
            const size_t values_offset = static_cast<size_t>(a) + 4;
            if (static_cast<size_t>(count) >
                (context.envelope.size() - values_offset) / 16) {
                throw z::DeserializationError("ZERA array values are out of bounds");
            }
            pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);
            for (uint32_t i = 0; i < count; i++) {
                zera_value_to_jsonb(
                    context,
                    static_cast<uint32_t>(values_offset + 16 * static_cast<size_t>(i)),
                    pstate, WJB_ELEM, depth + 1, blob_arena);
            }
            result = pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
            break;
        }
        case z::zera::Tag::Object:
        {
            require_no_flags();
            zera_require_span(
                context.envelope, a, 4, "ZERA object payload is out of bounds");
            const uint32_t count = z::zera::read_u32_le(context.envelope.data() + a);
            size_t cursor = static_cast<size_t>(a) + 4;
            std::unordered_set<std::string_view> keys;
            pushJsonbValue(pstate, WJB_BEGIN_OBJECT, nullptr);
            for (uint32_t i = 0; i < count; i++) {
                zera_require_span(
                    context.envelope, cursor, 4, "ZERA object entry is truncated");
                const uint8_t* entry = context.envelope.data() + cursor;
                const uint16_t key_length = z::zera::read_u16_le(entry);
                const uint16_t reserved = z::zera::read_u16_le(entry + 2);
                if (reserved != 0) {
                    throw z::DeserializationError("ZERA object reserved field is nonzero");
                }
                cursor += 4;
                zera_require_span(
                    context.envelope, cursor, static_cast<size_t>(key_length) + 16,
                    "ZERA object key/value is truncated");
                std::string_view key(
                    reinterpret_cast<const char*>(context.envelope.data() + cursor),
                    key_length);
                if (!keys.insert(key).second) {
                    throw z::DeserializationError("duplicate ZERA object key");
                }
                validate_jsonb_string(key);
                JsonbValue keyv;
                keyv.type = jbvString;
                keyv.val.string.val = const_cast<char*>(key.data());
                keyv.val.string.len = static_cast<int>(key.size());
                pushJsonbValue(pstate, WJB_KEY, &keyv);
                cursor += key_length;
                zera_value_to_jsonb(
                    context, static_cast<uint32_t>(cursor), pstate, WJB_VALUE,
                    depth + 1, blob_arena);
                cursor += 16;
            }
            result = pushJsonbValue(pstate, WJB_END_OBJECT, nullptr);
            break;
        }
        case z::zera::Tag::TypedArray:
        {
            require_no_flags();
            if (aux != static_cast<uint16_t>(z::zera::DType::U8)) {
                throw z::DeserializationError(
                    "non-U8 ZERA typed arrays are not supported");
            }
            zera_require_span(
                context.arena, a, b, "ZERA blob arena span is out of bounds");
            zera_require_span(
                context.envelope, c, 12, "ZERA blob shape is out of bounds");
            const uint8_t* shape = context.envelope.data() + c;
            if (z::zera::read_u32_le(shape) != 1 ||
                z::zera::read_u64_le(shape + 4) != b) {
                throw z::DeserializationError("invalid ZERA blob shape");
            }
            auto bytes = std::span<const std::byte>(
                reinterpret_cast<const std::byte*>(context.arena.data() + a), b);

            pushJsonbValue(pstate, WJB_BEGIN_ARRAY, nullptr);
            JsonbValue tag_v;
            tag_v.type = jbvString;
            tag_v.val.string.val = const_cast<char*>("~b");
            tag_v.val.string.len = 2;
            pushJsonbValue(pstate, WJB_ELEM, &tag_v);

            PgArenaString encoded = blob_arena.store(z::base64Encode(bytes));
            JsonbValue enc_v;
            enc_v.type = jbvString;
            enc_v.val.string.val = encoded.data();
            enc_v.val.string.len = static_cast<int>(encoded.size());
            pushJsonbValue(pstate, WJB_ELEM, &enc_v);

            JsonbValue fmt_v;
            fmt_v.type = jbvString;
            fmt_v.val.string.val = const_cast<char*>("base64");
            fmt_v.val.string.len = 6;
            pushJsonbValue(pstate, WJB_ELEM, &fmt_v);
            result = pushJsonbValue(pstate, WJB_END_ARRAY, nullptr);
            break;
        }
        default:
        {
            JsonbValue v;
            zera_scalar_to_jsonb_value(context, ref_offset, v);
            result = pushJsonbValue(pstate, scalar_token, &v);
            break;
        }
    }

    context.active_refs.erase(ref_offset);
    return result;
}

static z::dyn::Value jsonb_to_dynamic(Jsonb* jb)
{
    JsonbIterator* it = JsonbIteratorInit(&jb->root);
    JsonbValue v;

    if (JB_ROOT_IS_SCALAR(jb)) {
        JsonbIteratorToken tok = JsonbIteratorNext(&it, &v, false); /* begin pseudo-array */
        if (tok != WJB_BEGIN_ARRAY) {
            ereport(ERROR,
                    (errcode(ERRCODE_DATA_CORRUPTED),
                     errmsg("invalid scalar jsonb root")));
        }
        tok = JsonbIteratorNext(&it, &v, false); /* scalar elem */
        z::dyn::Value out = jsonb_token_to_dynamic(&it, tok, &v);
        (void) JsonbIteratorNext(&it, &v, false); /* end pseudo-array */
        return out;
    }

    JsonbIteratorToken tok = JsonbIteratorNext(&it, &v, false);
    return jsonb_token_to_dynamic(&it, tok, &v);
}

static inline std::string text_to_owned_string(Datum value)
{
    text* txt = DatumGetTextPP(value);
    return std::string(VARDATA_ANY(txt), static_cast<size_t>(VARSIZE_ANY_EXHDR(txt)));
}

static inline void format_uuid(Datum value, char (&out)[36])
{
    static constexpr char hex[] = "0123456789abcdef";
    const pg_uuid_t* uuid = DatumGetUUIDP(value);
    size_t pos = 0;
    for (size_t i = 0; i < UUID_LEN; ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            out[pos++] = '-';
        }
        out[pos++] = hex[uuid->data[i] >> 4];
        out[pos++] = hex[uuid->data[i] & 0x0f];
    }
}

static inline std::string uuid_to_owned_string(Datum value)
{
    char out[36];
    format_uuid(value, out);
    return std::string(out, sizeof(out));
}

static inline std::string_view name_text_view(Datum value)
{
    const char* name = NameStr(*DatumGetName(value));
    return std::string_view(name, strnlen(name, NAMEDATALEN));
}

static inline std::string char_to_owned_string(Datum value)
{
    char ch = DatumGetChar(value);
    return ch == '\0' ? std::string() : std::string(1, ch);
}

static inline std::string_view enum_label_view(Datum value)
{
    retire_stale_caches();
    Oid enum_value = DatumGetObjectId(value);
    auto cached = enum_label_cache.find(enum_value);
    if (cached != enum_label_cache.end()) {
        return cached->second;
    }

    HeapTuple tuple = SearchSysCache1(ENUMOID, ObjectIdGetDatum(enum_value));
    if (!HeapTupleIsValid(tuple)) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid internal value for enum: %u", enum_value)));
    }
    Form_pg_enum entry = (Form_pg_enum) GETSTRUCT(tuple);
    auto [it, inserted] = enum_label_cache.emplace(enum_value, NameStr(entry->enumlabel));
    (void)inserted;
    ReleaseSysCache(tuple);
    return it->second;
}

static constexpr size_t kNetworkTextCapacity =
    sizeof("xxxx:xxxx:xxxx:xxxx:xxxx:xxxx:255.255.255.255/128");

static inline std::string_view network_text_view(
    Datum value, bool is_cidr, char (&out)[kNetworkTextCapacity])
{
    inet* src = DatumGetInetPP(value);
    if (pg_inet_net_ntop(ip_family(src), ip_addr(src), ip_bits(src),
                         out, sizeof(out)) == nullptr) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("could not format inet value")));
    }

    size_t len = strlen(out);
    if (is_cidr && strchr(out, '/') == nullptr) {
        int written = snprintf(out + len, sizeof(out) - len, "/%u", ip_bits(src));
        if (written < 0 || static_cast<size_t>(written) >= sizeof(out) - len) {
            ereport(ERROR,
                    (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                     errmsg("formatted cidr value exceeds buffer")));
        }
        len += static_cast<size_t>(written);
    }
    return std::string_view(out, len);
}

template <typename WriterT>
static inline void write_network_string(WriterT& writer, Datum value, bool is_cidr)
{
    char out[kNetworkTextCapacity];
    writer.string(network_text_view(value, is_cidr, out));
}

static inline std::string_view interval_text_view(
    Datum value, char (&out)[MAXDATELEN + 1])
{
    Interval* span = DatumGetIntervalP(value);
#if PG_VERSION_NUM >= 170000
    if (INTERVAL_IS_NOBEGIN(span)) {
        return std::string_view(EARLY, sizeof(EARLY) - 1);
    }
    if (INTERVAL_IS_NOEND(span)) {
        return std::string_view(LATE, sizeof(LATE) - 1);
    }
#endif

    struct pg_itm itm;
    interval2itm(*span, &itm);
    EncodeInterval(&itm, IntervalStyle, out);
    return std::string_view(out, strlen(out));
}

template <typename WriterT>
static inline void write_interval_string(WriterT& writer, Datum value)
{
    char out[MAXDATELEN + 1];
    writer.string(interval_text_view(value, out));
}

template <typename WriterT>
static inline void write_output_string(WriterT& writer, Oid typoutput, Datum value)
{
    char* str = OidOutputFunctionCall(typoutput, value);
    writer.string(std::string_view(str));
    pfree(str);
}

/*
 * Convert a PostgreSQL Datum to a zerialize dyn::Value
 */
static z::dyn::Value datum_to_dynamic(Datum value, Oid typid, bool isnull)
{
    pgz_check_cancel();
    if (isnull) {
        return z::dyn::Value();  // null value
    }

    // Check if this is an array type
    if (OidIsValid(get_element_type(typid))) {
        return array_to_dynamic(value, typid);
    }

    switch (typid) {
        case INT2OID:
            return z::dyn::Value(static_cast<int64_t>(DatumGetInt16(value)));

        case INT4OID:
            return z::dyn::Value(static_cast<int64_t>(DatumGetInt32(value)));

        case INT8OID:
            return z::dyn::Value(static_cast<int64_t>(DatumGetInt64(value)));

        case FLOAT4OID:
            return z::dyn::Value(static_cast<double>(DatumGetFloat4(value)));

        case FLOAT8OID:
            return z::dyn::Value(DatumGetFloat8(value));

        case BOOLOID:
            return z::dyn::Value(DatumGetBool(value));

        case TEXTOID:
        case VARCHAROID:
        case BPCHAROID:
        case JSONOID:
        {
            return z::dyn::Value(text_to_owned_string(value));
        }

        case UUIDOID:
            return z::dyn::Value(uuid_to_owned_string(value));
        case NAMEOID:
            return z::dyn::Value(std::string(name_text_view(value)));
        case CHAROID:
            return z::dyn::Value(char_to_owned_string(value));

        case NUMERICOID:
            return numeric_to_dynamic_fast(value);
        case DATEOID:
            return z::dyn::Value(static_cast<int64_t>(DatumGetDateADT(value)));
        case TIMESTAMPOID:
            return z::dyn::Value(static_cast<int64_t>(DatumGetTimestamp(value)));
        case TIMESTAMPTZOID:
            return z::dyn::Value(static_cast<int64_t>(DatumGetTimestampTz(value)));
        case JSONBOID:
            return z::dyn::Value::blob(datum_jsonb_span(value));
        case BYTEAOID:
            return z::dyn::Value::blob(datum_bytea_span(value));

        default:
        {
            if (typid == RECORDOID || get_typtype(typid) == TYPTYPE_COMPOSITE) {
                return record_to_dynamic_map(DatumGetHeapTupleHeader(value));
            }

            // For unsupported types, convert to text representation
            Oid typoutput;
            bool typIsVarlena;
            char* str;

            getTypeOutputInfo(typid, &typoutput, &typIsVarlena);
            str = OidOutputFunctionCall(typoutput, value);
            std::string strval(str);
            pfree(str);
            return z::dyn::Value(strval);
        }
    }
}

static z::dyn::Value fallback_to_text_output(Datum value, Oid typoutput)
{
    char* str = OidOutputFunctionCall(typoutput, value);
    std::string strval(str);
    pfree(str);
    return z::dyn::Value(strval);
}

static std::string datum_to_string_output(Datum value, Oid typid)
{
    Oid typoutput;
    bool typIsVarlena;
    getTypeOutputInfo(typid, &typoutput, &typIsVarlena);
    char* str = OidOutputFunctionCall(typoutput, value);
    std::string out(str);
    pfree(str);
    return out;
}

static inline std::span<const std::byte> datum_bytea_span(Datum value)
{
    bytea* b = DatumGetByteaPP(value);
    const std::byte* ptr = reinterpret_cast<const std::byte*>(VARDATA_ANY(b));
    size_t len = static_cast<size_t>(VARSIZE_ANY_EXHDR(b));
    return std::span<const std::byte>(ptr, len);
}

static inline std::span<const std::byte> datum_jsonb_span(Datum value)
{
    Jsonb* jb = DatumGetJsonbP(value);
    const std::byte* ptr = reinterpret_cast<const std::byte*>(VARDATA_ANY(jb));
    size_t len = static_cast<size_t>(VARSIZE_ANY_EXHDR(jb));
    return std::span<const std::byte>(ptr, len);
}

static z::dyn::Value datum_to_dynamic_cached(Datum value, bool isnull, const CachedColumn& col)
{
    pgz_check_cancel();
    if (isnull) {
        return z::dyn::Value();
    }

    switch (col.kind) {
        case ConverterKind::Int2:
            return z::dyn::Value(static_cast<int64_t>(DatumGetInt16(value)));
        case ConverterKind::Int4:
            return z::dyn::Value(static_cast<int64_t>(DatumGetInt32(value)));
        case ConverterKind::Int8:
            return z::dyn::Value(static_cast<int64_t>(DatumGetInt64(value)));
        case ConverterKind::Float4:
            return z::dyn::Value(static_cast<double>(DatumGetFloat4(value)));
        case ConverterKind::Float8:
            return z::dyn::Value(DatumGetFloat8(value));
        case ConverterKind::Bool:
            return z::dyn::Value(DatumGetBool(value));
        case ConverterKind::Text:
        case ConverterKind::JsonText:
        {
            return z::dyn::Value(text_to_owned_string(value));
        }
        case ConverterKind::Uuid:
            return z::dyn::Value(uuid_to_owned_string(value));
        case ConverterKind::NameText:
            return z::dyn::Value(std::string(name_text_view(value)));
        case ConverterKind::CharText:
            return z::dyn::Value(char_to_owned_string(value));
        case ConverterKind::EnumText:
            return z::dyn::Value(std::string(enum_label_view(value)));
        case ConverterKind::InetText:
        case ConverterKind::CidrText:
        {
            char out[kNetworkTextCapacity];
            return z::dyn::Value(std::string(network_text_view(
                value, col.kind == ConverterKind::CidrText, out)));
        }
        case ConverterKind::IntervalText:
        {
            char out[MAXDATELEN + 1];
            return z::dyn::Value(std::string(interval_text_view(value, out)));
        }
        case ConverterKind::Numeric:
            return numeric_to_dynamic_fast(value);
        case ConverterKind::Date:
            return z::dyn::Value(static_cast<int64_t>(DatumGetDateADT(value)));
        case ConverterKind::Timestamp:
            return z::dyn::Value(static_cast<int64_t>(DatumGetTimestamp(value)));
        case ConverterKind::Timestamptz:
            return z::dyn::Value(static_cast<int64_t>(DatumGetTimestampTz(value)));
        case ConverterKind::Jsonb:
            return z::dyn::Value::blob(datum_jsonb_span(value));
        case ConverterKind::Bytea:
            return z::dyn::Value::blob(datum_bytea_span(value));
        case ConverterKind::Array:
            return array_to_dynamic(value, col.typid);
        case ConverterKind::Composite:
            return record_to_dynamic_map(DatumGetHeapTupleHeader(value));
        case ConverterKind::Fallback:
            return fallback_to_text_output(value, col.typoutput);
    }

    return z::dyn::Value();
}

static bool is_fast_kind(ConverterKind kind)
{
    switch (kind) {
        case ConverterKind::Int2:
        case ConverterKind::Int4:
        case ConverterKind::Int8:
        case ConverterKind::Float4:
        case ConverterKind::Float8:
        case ConverterKind::Bool:
        case ConverterKind::Text:
        case ConverterKind::JsonText:
        case ConverterKind::Uuid:
        case ConverterKind::NameText:
        case ConverterKind::CharText:
        case ConverterKind::EnumText:
        case ConverterKind::InetText:
        case ConverterKind::CidrText:
        case ConverterKind::IntervalText:
        case ConverterKind::Numeric:
        case ConverterKind::Date:
        case ConverterKind::Timestamp:
        case ConverterKind::Timestamptz:
        case ConverterKind::Jsonb:
        case ConverterKind::Bytea:
        case ConverterKind::Fallback:
        case ConverterKind::Composite:
            return true;
        default:
            return false;
    }
}

static bool is_fast_array_element_kind(ConverterKind kind)
{
    switch (kind) {
        case ConverterKind::Int2:
        case ConverterKind::Int4:
        case ConverterKind::Int8:
        case ConverterKind::Float4:
        case ConverterKind::Float8:
        case ConverterKind::Bool:
        case ConverterKind::Text:
        case ConverterKind::JsonText:
        case ConverterKind::Uuid:
        case ConverterKind::NameText:
        case ConverterKind::CharText:
        case ConverterKind::EnumText:
        case ConverterKind::InetText:
        case ConverterKind::CidrText:
        case ConverterKind::IntervalText:
        case ConverterKind::Numeric:
        case ConverterKind::Date:
        case ConverterKind::Timestamp:
        case ConverterKind::Timestamptz:
        case ConverterKind::Jsonb:
        case ConverterKind::Bytea:
        case ConverterKind::Fallback:
        case ConverterKind::Composite:
            return true;
        default:
            return false;
    }
}

static bool is_fast_column(const CachedColumn& col)
{
    if (col.kind != ConverterKind::Array) {
        return is_fast_kind(col.kind);
    }
    return OidIsValid(col.array_element_typid) &&
           is_fast_array_element_kind(col.array_element_kind);
}

static std::vector<uint8_t> encode_msgpack_string_key(std::string_view key)
{
    std::vector<uint8_t> out;
    const size_t n = key.size();

    if (n <= 31) {
        out.reserve(1 + n);
        out.push_back(static_cast<uint8_t>(0xA0u | static_cast<uint8_t>(n)));
    } else if (n <= 0xFFu) {
        out.reserve(2 + n);
        out.push_back(0xD9u);
        out.push_back(static_cast<uint8_t>(n));
    } else if (n <= 0xFFFFu) {
        out.reserve(3 + n);
        out.push_back(0xDAu);
        out.push_back(static_cast<uint8_t>((n >> 8) & 0xFFu));
        out.push_back(static_cast<uint8_t>(n & 0xFFu));
    } else if (n <= 0xFFFFFFFFu) {
        out.reserve(5 + n);
        out.push_back(0xDBu);
        out.push_back(static_cast<uint8_t>((n >> 24) & 0xFFu));
        out.push_back(static_cast<uint8_t>((n >> 16) & 0xFFu));
        out.push_back(static_cast<uint8_t>((n >> 8) & 0xFFu));
        out.push_back(static_cast<uint8_t>(n & 0xFFu));
    } else {
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("map key length exceeds MessagePack limits")));
    }

    out.insert(out.end(), key.begin(), key.end());
    return out;
}

static std::vector<uint8_t> encode_msgpack_map_header(size_t n)
{
    std::vector<uint8_t> out;
    if (n <= 15u) {
        out.reserve(1);
        out.push_back(static_cast<uint8_t>(0x80u | static_cast<uint8_t>(n)));
        return out;
    }

    if (n <= 0xFFFFu) {
        out.reserve(3);
        out.push_back(0xDEu);
        out.push_back(static_cast<uint8_t>((n >> 8) & 0xFFu));
        out.push_back(static_cast<uint8_t>(n & 0xFFu));
        return out;
    }

    if (n <= 0xFFFFFFFFu) {
        out.reserve(5);
        out.push_back(0xDFu);
        out.push_back(static_cast<uint8_t>((n >> 24) & 0xFFu));
        out.push_back(static_cast<uint8_t>((n >> 16) & 0xFFu));
        out.push_back(static_cast<uint8_t>((n >> 8) & 0xFFu));
        out.push_back(static_cast<uint8_t>(n & 0xFFu));
        return out;
    }

    ereport(ERROR,
            (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
             errmsg("map field count exceeds MessagePack limits")));
}

static std::vector<uint8_t> encode_zera_key(std::string_view key)
{
    if (key.size() > 0xFFFFu) {
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("map key length exceeds ZERA key limit")));
    }

    std::vector<uint8_t> out;
    out.reserve(4 + key.size());
    const uint16_t len = static_cast<uint16_t>(key.size());
    out.push_back(static_cast<uint8_t>(len & 0xFFu));
    out.push_back(static_cast<uint8_t>((len >> 8) & 0xFFu));
    out.push_back(0);
    out.push_back(0);
    out.insert(out.end(), key.begin(), key.end());
    return out;
}

static inline void msgpack_write_text(z::MsgPackSerializer& writer, Datum value)
{
    text* txt = DatumGetTextPP(value);
    const char* ptr = VARDATA_ANY(txt);
    int len = VARSIZE_ANY_EXHDR(txt);
    writer.string(std::string_view(ptr, static_cast<size_t>(len)));
}

static inline void msgpack_write_record_map(
    z::MsgPackSerializer& writer,
    HeapTupleHeader rec,
    const CachedSchema& schema,
    TupleDeformScratch* scratch);

static inline void msgpack_array_elem_unsupported(
    z::MsgPackSerializer& writer,
    Datum value,
    bool isnull)
{
    (void)writer;
    (void)value;
    (void)isnull;
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("unsupported array element type for fast MessagePack path")));
}

static inline void msgpack_array_elem_composite(
    z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    HeapTupleHeader rec = DatumGetHeapTupleHeader(value);
    const CachedSchema& schema = get_cached_schema(
        HeapTupleHeaderGetTypeId(rec), HeapTupleHeaderGetTypMod(rec));
    TupleDeformScratch scratch;
    msgpack_write_record_map(writer, rec, schema, &scratch);
}

static inline void msgpack_array_elem_int2(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetInt16(value)));
}

static inline void msgpack_array_elem_int4(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetInt32(value)));
}

static inline void msgpack_array_elem_int8(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetInt64(value)));
}

static inline void msgpack_array_elem_float4(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.double_(static_cast<double>(DatumGetFloat4(value)));
}

static inline void msgpack_array_elem_float8(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.double_(DatumGetFloat8(value));
}

static inline void msgpack_array_elem_bool(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.boolean(DatumGetBool(value));
}

static inline void msgpack_array_elem_text(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    msgpack_write_text(writer, value);
}

static inline void msgpack_array_elem_uuid(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    char out[36];
    format_uuid(value, out);
    writer.string(std::string_view(out, sizeof(out)));
}

static inline void msgpack_array_elem_name(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.string(name_text_view(value));
}

static inline void msgpack_array_elem_char(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    char ch = DatumGetChar(value);
    writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
}

static inline void msgpack_array_elem_enum(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.string(enum_label_view(value));
}

static inline void msgpack_array_elem_inet(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    write_network_string(writer, value, false);
}

static inline void msgpack_array_elem_cidr(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    write_network_string(writer, value, true);
}

static inline void msgpack_array_elem_interval(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    write_interval_string(writer, value);
}

static inline void msgpack_array_elem_numeric(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    numeric_write_fast(writer, value);
}

static inline void msgpack_array_elem_date(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetDateADT(value)));
}

static inline void msgpack_array_elem_timestamp(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetTimestamp(value)));
}

static inline void msgpack_array_elem_timestamptz(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetTimestampTz(value)));
}

static inline void msgpack_array_elem_jsonb(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.binary(datum_jsonb_span(value));
}

static inline void msgpack_array_elem_bytea(z::MsgPackSerializer& writer, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.binary(datum_bytea_span(value));
}

static MsgpackArrayElemWriterFn select_msgpack_array_elem_writer(ConverterKind kind)
{
    switch (kind) {
        case ConverterKind::Int2: return &msgpack_array_elem_int2;
        case ConverterKind::Int4: return &msgpack_array_elem_int4;
        case ConverterKind::Int8: return &msgpack_array_elem_int8;
        case ConverterKind::Float4: return &msgpack_array_elem_float4;
        case ConverterKind::Float8: return &msgpack_array_elem_float8;
        case ConverterKind::Bool: return &msgpack_array_elem_bool;
        case ConverterKind::Text:
        case ConverterKind::JsonText:
            return &msgpack_array_elem_text;
        case ConverterKind::Uuid: return &msgpack_array_elem_uuid;
        case ConverterKind::NameText: return &msgpack_array_elem_name;
        case ConverterKind::CharText: return &msgpack_array_elem_char;
        case ConverterKind::EnumText: return &msgpack_array_elem_enum;
        case ConverterKind::InetText: return &msgpack_array_elem_inet;
        case ConverterKind::CidrText: return &msgpack_array_elem_cidr;
        case ConverterKind::IntervalText: return &msgpack_array_elem_interval;
        case ConverterKind::Numeric: return &msgpack_array_elem_numeric;
        case ConverterKind::Date: return &msgpack_array_elem_date;
        case ConverterKind::Timestamp: return &msgpack_array_elem_timestamp;
        case ConverterKind::Timestamptz: return &msgpack_array_elem_timestamptz;
        case ConverterKind::Jsonb: return &msgpack_array_elem_jsonb;
        case ConverterKind::Bytea: return &msgpack_array_elem_bytea;
        case ConverterKind::Composite: return &msgpack_array_elem_composite;
        default: return &msgpack_array_elem_unsupported;
    }
}

static inline void msgpack_write_array_no_nulls(
    z::MsgPackSerializer& writer,
    ConverterKind elem_kind,
    Datum* elements,
    int nitems)
{
    switch (elem_kind) {
        case ConverterKind::Int2:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetInt16(elements[i])));
            }
            return;
        case ConverterKind::Int4:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetInt32(elements[i])));
            }
            return;
        case ConverterKind::Int8:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetInt64(elements[i])));
            }
            return;
        case ConverterKind::Float4:
            for (int i = 0; i < nitems; i++) {
                writer.double_(static_cast<double>(DatumGetFloat4(elements[i])));
            }
            return;
        case ConverterKind::Float8:
            for (int i = 0; i < nitems; i++) {
                writer.double_(DatumGetFloat8(elements[i]));
            }
            return;
        case ConverterKind::Bool:
            for (int i = 0; i < nitems; i++) {
                writer.boolean(DatumGetBool(elements[i]));
            }
            return;
        case ConverterKind::Text:
        case ConverterKind::JsonText:
            for (int i = 0; i < nitems; i++) {
                msgpack_write_text(writer, elements[i]);
            }
            return;
        case ConverterKind::Uuid:
            for (int i = 0; i < nitems; i++) {
                char out[36];
                format_uuid(elements[i], out);
                writer.string(std::string_view(out, sizeof(out)));
            }
            return;
        case ConverterKind::NameText:
            for (int i = 0; i < nitems; i++) {
                writer.string(name_text_view(elements[i]));
            }
            return;
        case ConverterKind::CharText:
            for (int i = 0; i < nitems; i++) {
                char ch = DatumGetChar(elements[i]);
                writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
            }
            return;
        case ConverterKind::EnumText:
            for (int i = 0; i < nitems; i++) {
                writer.string(enum_label_view(elements[i]));
            }
            return;
        case ConverterKind::InetText:
            for (int i = 0; i < nitems; i++) {
                write_network_string(writer, elements[i], false);
            }
            return;
        case ConverterKind::CidrText:
            for (int i = 0; i < nitems; i++) {
                write_network_string(writer, elements[i], true);
            }
            return;
        case ConverterKind::IntervalText:
            for (int i = 0; i < nitems; i++) {
                write_interval_string(writer, elements[i]);
            }
            return;
        case ConverterKind::Numeric:
            for (int i = 0; i < nitems; i++) {
                numeric_write_fast(writer, elements[i]);
            }
            return;
        case ConverterKind::Date:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetDateADT(elements[i])));
            }
            return;
        case ConverterKind::Timestamp:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetTimestamp(elements[i])));
            }
            return;
        case ConverterKind::Timestamptz:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetTimestampTz(elements[i])));
            }
            return;
        case ConverterKind::Jsonb:
            for (int i = 0; i < nitems; i++) {
                writer.binary(datum_jsonb_span(elements[i]));
            }
            return;
        case ConverterKind::Bytea:
            for (int i = 0; i < nitems; i++) {
                writer.binary(datum_bytea_span(elements[i]));
            }
            return;
        case ConverterKind::Composite:
            for (int i = 0; i < nitems; i++) {
                msgpack_array_elem_composite(writer, elements[i], false);
            }
            return;
        default:
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("unsupported array element type for fast MessagePack path")));
    }
}

static inline void msgpack_store_be16(uint8_t* out, uint16_t value)
{
    out[0] = static_cast<uint8_t>(value >> 8);
    out[1] = static_cast<uint8_t>(value);
}

static inline void msgpack_store_be32(uint8_t* out, uint32_t value)
{
    out[0] = static_cast<uint8_t>(value >> 24);
    out[1] = static_cast<uint8_t>(value >> 16);
    out[2] = static_cast<uint8_t>(value >> 8);
    out[3] = static_cast<uint8_t>(value);
}

static inline void msgpack_store_be64(uint8_t* out, uint64_t value)
{
    msgpack_store_be32(out, static_cast<uint32_t>(value >> 32));
    msgpack_store_be32(out + 4, static_cast<uint32_t>(value));
}

static inline uint8_t* msgpack_encode_int64(uint8_t* out, int64_t value)
{
    if (value >= 0) {
        uint64_t unsigned_value = static_cast<uint64_t>(value);
        if (unsigned_value <= 0x7f) {
            *out++ = static_cast<uint8_t>(unsigned_value);
        } else if (unsigned_value <= UINT8_MAX) {
            *out++ = 0xcc;
            *out++ = static_cast<uint8_t>(unsigned_value);
        } else if (unsigned_value <= UINT16_MAX) {
            *out++ = 0xcd;
            msgpack_store_be16(out, static_cast<uint16_t>(unsigned_value));
            out += 2;
        } else if (unsigned_value <= UINT32_MAX) {
            *out++ = 0xce;
            msgpack_store_be32(out, static_cast<uint32_t>(unsigned_value));
            out += 4;
        } else {
            *out++ = 0xcf;
            msgpack_store_be64(out, unsigned_value);
            out += 8;
        }
    } else if (value >= -32) {
        *out++ = static_cast<uint8_t>(value);
    } else if (value >= INT8_MIN) {
        *out++ = 0xd0;
        *out++ = static_cast<uint8_t>(value);
    } else if (value >= INT16_MIN) {
        *out++ = 0xd1;
        msgpack_store_be16(out, static_cast<uint16_t>(value));
        out += 2;
    } else if (value >= INT32_MIN) {
        *out++ = 0xd2;
        msgpack_store_be32(out, static_cast<uint32_t>(value));
        out += 4;
    } else {
        *out++ = 0xd3;
        msgpack_store_be64(out, static_cast<uint64_t>(value));
        out += 8;
    }
    return out;
}

template <typename ValueT>
static inline void msgpack_write_int64_sequence(
    z::MsgPackSerializer& writer, const ValueT* values, int nitems)
{
    uint8_t* begin = writer.reserve_raw_append(static_cast<size_t>(nitems) * 9);
    uint8_t* out = begin;
    for (int i = 0; i < nitems; i++) {
        out = msgpack_encode_int64(out, static_cast<int64_t>(values[i]));
    }
    writer.commit_raw_append(static_cast<size_t>(out - begin));
}

template <typename ValueT>
static inline void msgpack_write_double_sequence(
    z::MsgPackSerializer& writer, const ValueT* values, int nitems)
{
    uint8_t* begin = writer.reserve_raw_append(static_cast<size_t>(nitems) * 9);
    uint8_t* out = begin;
    for (int i = 0; i < nitems; i++) {
        *out++ = 0xcb;
        uint64_t bits = std::bit_cast<uint64_t>(static_cast<double>(values[i]));
        msgpack_store_be64(out, bits);
        out += 8;
    }
    writer.commit_raw_append(static_cast<size_t>(out - begin));
}

static inline void msgpack_write_bool_sequence(
    z::MsgPackSerializer& writer, const bool* values, int nitems)
{
    uint8_t* begin = writer.reserve_raw_append(static_cast<size_t>(nitems));
    for (int i = 0; i < nitems; i++) {
        begin[i] = values[i] ? 0xc3 : 0xc2;
    }
    writer.commit_raw_append(static_cast<size_t>(nitems));
}

static inline bool msgpack_write_fixed_array_no_nulls(
    z::MsgPackSerializer& writer,
    ConverterKind elem_kind,
    ArrayType* arr,
    int nitems)
{
    switch (elem_kind) {
        case ConverterKind::Int2:
        case ConverterKind::Int4:
        case ConverterKind::Int8:
        case ConverterKind::Float4:
        case ConverterKind::Float8:
        case ConverterKind::Bool:
        case ConverterKind::Uuid:
        case ConverterKind::NameText:
        case ConverterKind::CharText:
        case ConverterKind::EnumText:
        case ConverterKind::IntervalText:
        case ConverterKind::Date:
        case ConverterKind::Timestamp:
        case ConverterKind::Timestamptz:
            break;
        default:
            return false;
    }

    const char* data = ARR_DATA_PTR(arr);
    writer.begin_array(static_cast<size_t>(nitems));
    switch (elem_kind) {
        case ConverterKind::Int2:
        {
            const int16* values = reinterpret_cast<const int16*>(data);
            msgpack_write_int64_sequence(writer, values, nitems);
            break;
        }
        case ConverterKind::Int4:
        {
            const int32* values = reinterpret_cast<const int32*>(data);
            msgpack_write_int64_sequence(writer, values, nitems);
            break;
        }
        case ConverterKind::Int8:
        {
            const int64* values = reinterpret_cast<const int64*>(data);
            msgpack_write_int64_sequence(writer, values, nitems);
            break;
        }
        case ConverterKind::Float4:
        {
            const float4* values = reinterpret_cast<const float4*>(data);
            msgpack_write_double_sequence(writer, values, nitems);
            break;
        }
        case ConverterKind::Float8:
        {
            const float8* values = reinterpret_cast<const float8*>(data);
            msgpack_write_double_sequence(writer, values, nitems);
            break;
        }
        case ConverterKind::Bool:
        {
            const bool* values = reinterpret_cast<const bool*>(data);
            msgpack_write_bool_sequence(writer, values, nitems);
            break;
        }
        case ConverterKind::Uuid:
        {
            const pg_uuid_t* values = reinterpret_cast<const pg_uuid_t*>(data);
            for (int i = 0; i < nitems; i++) {
                char out[36];
                format_uuid(PointerGetDatum(&values[i]), out);
                writer.string(std::string_view(out, sizeof(out)));
            }
            break;
        }
        case ConverterKind::NameText:
        {
            const NameData* values = reinterpret_cast<const NameData*>(data);
            for (int i = 0; i < nitems; i++) writer.string(name_text_view(NameGetDatum(&values[i])));
            break;
        }
        case ConverterKind::CharText:
            for (int i = 0; i < nitems; i++) {
                char ch = data[i];
                writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
            }
            break;
        case ConverterKind::EnumText:
        {
            const Oid* values = reinterpret_cast<const Oid*>(data);
            for (int i = 0; i < nitems; i++) writer.string(enum_label_view(ObjectIdGetDatum(values[i])));
            break;
        }
        case ConverterKind::IntervalText:
        {
            const Interval* values = reinterpret_cast<const Interval*>(data);
            for (int i = 0; i < nitems; i++) write_interval_string(writer, PointerGetDatum(&values[i]));
            break;
        }
        case ConverterKind::Date:
        {
            const DateADT* values = reinterpret_cast<const DateADT*>(data);
            msgpack_write_int64_sequence(writer, values, nitems);
            break;
        }
        case ConverterKind::Timestamp:
        case ConverterKind::Timestamptz:
        {
            const int64* values = reinterpret_cast<const int64*>(data);
            msgpack_write_int64_sequence(writer, values, nitems);
            break;
        }
        default:
            pg_unreachable();
    }
    writer.end_array();
    return true;
}

// Recursively writes one dimension level of a multidimensional array,
// reusing the same per-kind element writer as the 1-D fast path below
// (including recursion into composite/array-of-composite elements via
// elem_writer) so a runtime N-D value gets the same fast treatment as a 1-D
// one. PostgreSQL arrays have no declared dimensionality in the type system
// (any int[] column can hold an N-D value at runtime), so this is decided
// per-value rather than per-schema.
static void msgpack_write_array_dim(
    z::MsgPackSerializer& writer,
    const CachedColumn& col,
    MsgpackArrayElemWriterFn elem_writer,
    Datum* elements,
    bool* nulls,
    const int* dims,
    int ndim,
    int depth,
    int* offset)
{
    writer.begin_array(static_cast<size_t>(dims[depth]));
    if (depth == ndim - 1) {
        if (col.array_element_kind == ConverterKind::Fallback) {
            for (int i = 0; i < dims[depth]; i++, (*offset)++) {
                if (nulls[*offset]) {
                    writer.null();
                } else {
                    write_output_string(writer, col.array_element_typoutput, elements[*offset]);
                }
            }
        } else {
            for (int i = 0; i < dims[depth]; i++, (*offset)++) {
                elem_writer(writer, elements[*offset], nulls[*offset]);
            }
        }
    } else {
        for (int i = 0; i < dims[depth]; i++) {
            msgpack_write_array_dim(writer, col, elem_writer, elements, nulls, dims, ndim, depth + 1, offset);
        }
    }
    writer.end_array();
}

static inline void msgpack_write_array(
    z::MsgPackSerializer& writer,
    const CachedColumn& col,
    Datum value)
{
    pgz_check_cancel();
    ArrayType* arr = DatumGetArrayTypeP(value);
    int ndim = ARR_NDIM(arr);

    if (ndim == 0) {
        writer.begin_array(0);
        writer.end_array();
        return;
    }

    if (ndim != 1) {
        Datum* elements;
        bool* nulls;
        int nitems;
        deconstruct_array(arr,
                          col.array_element_typid,
                          col.array_typlen,
                          col.array_typbyval,
                          col.array_typalign,
                          &elements,
                          &nulls,
                          &nitems);

        MsgpackArrayElemWriterFn elem_writer = col.msgpack_array_elem_writer;
        if (elem_writer == nullptr) {
            elem_writer = &msgpack_array_elem_unsupported;
        }

        int offset = 0;
        msgpack_write_array_dim(writer, col, elem_writer, elements, nulls, ARR_DIMS(arr), ndim, 0, &offset);

        pfree(elements);
        pfree(nulls);
        return;
    }

    int nitems = ArrayGetNItems(ndim, ARR_DIMS(arr));
    if (!ARR_HASNULL(arr) &&
        msgpack_write_fixed_array_no_nulls(writer, col.array_element_kind, arr, nitems)) {
        return;
    }

    Datum* elements;
    bool* nulls;
    deconstruct_array(arr,
                      col.array_element_typid,
                      col.array_typlen,
                      col.array_typbyval,
                      col.array_typalign,
                      &elements,
                      &nulls,
                      &nitems);

    MsgpackArrayElemWriterFn elem_writer = col.msgpack_array_elem_writer;
    if (elem_writer == nullptr) {
        elem_writer = &msgpack_array_elem_unsupported;
    }

    writer.begin_array(static_cast<size_t>(nitems));
    if (col.array_element_kind == ConverterKind::Fallback) {
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                write_output_string(writer, col.array_element_typoutput, elements[i]);
            }
        }
    } else if (!ARR_HASNULL(arr)) {
        msgpack_write_array_no_nulls(writer, col.array_element_kind, elements, nitems);
    } else {
        for (int i = 0; i < nitems; i++) {
            elem_writer(writer, elements[i], nulls[i]);
        }
    }
    writer.end_array();

    pfree(elements);
    pfree(nulls);
}

static inline void msgpack_scalar_unsupported(
    z::MsgPackSerializer& writer,
    const CachedColumn& col,
    Datum value,
    bool isnull)
{
    (void)writer;
    (void)value;
    (void)isnull;
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("unsupported type for fast MessagePack path"),
             errdetail("column type OID %u", col.typid)));
}

static inline void msgpack_scalar_composite(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    HeapTupleHeader rec = DatumGetHeapTupleHeader(value);
    const CachedSchema& schema = get_cached_schema(
        HeapTupleHeaderGetTypeId(rec), HeapTupleHeaderGetTypMod(rec));
    TupleDeformScratch scratch;
    msgpack_write_record_map(writer, rec, schema, &scratch);
}

static inline void msgpack_scalar_fallback(
    z::MsgPackSerializer& writer, const CachedColumn& col, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    char* str = OidOutputFunctionCall(col.typoutput, value);
    writer.string(std::string_view(str));
    pfree(str);
}

static inline void msgpack_scalar_int2(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetInt16(value)));
}

static inline void msgpack_scalar_int4(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetInt32(value)));
}

static inline void msgpack_scalar_int8(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetInt64(value)));
}

static inline void msgpack_scalar_float4(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.double_(static_cast<double>(DatumGetFloat4(value)));
}

static inline void msgpack_scalar_float8(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.double_(DatumGetFloat8(value));
}

static inline void msgpack_scalar_bool(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.boolean(DatumGetBool(value));
}

static inline void msgpack_scalar_text(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    msgpack_write_text(writer, value);
}

static inline void msgpack_scalar_numeric(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    numeric_write_fast(writer, value);
}

static inline void msgpack_scalar_date(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetDateADT(value)));
}

static inline void msgpack_scalar_timestamp(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetTimestamp(value)));
}

static inline void msgpack_scalar_timestamptz(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.int64(static_cast<int64_t>(DatumGetTimestampTz(value)));
}

static inline void msgpack_scalar_jsonb(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.binary(datum_jsonb_span(value));
}

static inline void msgpack_scalar_bytea(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.binary(datum_bytea_span(value));
}

static inline void msgpack_scalar_array(
    z::MsgPackSerializer& writer, const CachedColumn& col, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    msgpack_write_array(writer, col, value);
}

static inline void msgpack_scalar_uuid(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    char out[36];
    format_uuid(value, out);
    writer.string(std::string_view(out, sizeof(out)));
}

static inline void msgpack_scalar_name(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.string(name_text_view(value));
}

static inline void msgpack_scalar_char(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    char ch = DatumGetChar(value);
    writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
}

static inline void msgpack_scalar_enum(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    writer.string(enum_label_view(value));
}

static inline void msgpack_scalar_inet(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    write_network_string(writer, value, false);
}

static inline void msgpack_scalar_cidr(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    write_network_string(writer, value, true);
}

static inline void msgpack_scalar_interval(
    z::MsgPackSerializer& writer, const CachedColumn&, Datum value, bool isnull)
{
    if (isnull) { writer.null(); return; }
    write_interval_string(writer, value);
}

static MsgpackScalarWriterFn select_msgpack_scalar_writer(ConverterKind kind)
{
    switch (kind) {
        case ConverterKind::Int2: return &msgpack_scalar_int2;
        case ConverterKind::Int4: return &msgpack_scalar_int4;
        case ConverterKind::Int8: return &msgpack_scalar_int8;
        case ConverterKind::Float4: return &msgpack_scalar_float4;
        case ConverterKind::Float8: return &msgpack_scalar_float8;
        case ConverterKind::Bool: return &msgpack_scalar_bool;
        case ConverterKind::Text:
        case ConverterKind::JsonText:
            return &msgpack_scalar_text;
        case ConverterKind::Uuid: return &msgpack_scalar_uuid;
        case ConverterKind::NameText: return &msgpack_scalar_name;
        case ConverterKind::CharText: return &msgpack_scalar_char;
        case ConverterKind::EnumText: return &msgpack_scalar_enum;
        case ConverterKind::InetText: return &msgpack_scalar_inet;
        case ConverterKind::CidrText: return &msgpack_scalar_cidr;
        case ConverterKind::IntervalText: return &msgpack_scalar_interval;
        case ConverterKind::Numeric: return &msgpack_scalar_numeric;
        case ConverterKind::Date: return &msgpack_scalar_date;
        case ConverterKind::Timestamp: return &msgpack_scalar_timestamp;
        case ConverterKind::Timestamptz: return &msgpack_scalar_timestamptz;
        case ConverterKind::Jsonb: return &msgpack_scalar_jsonb;
        case ConverterKind::Bytea: return &msgpack_scalar_bytea;
        case ConverterKind::Array: return &msgpack_scalar_array;
        case ConverterKind::Fallback: return &msgpack_scalar_fallback;
        case ConverterKind::Composite: return &msgpack_scalar_composite;
    }
    return &msgpack_scalar_unsupported;
}

static inline void msgpack_write_record_map(
    z::MsgPackSerializer& writer,
    HeapTupleHeader rec,
    const CachedSchema& schema,
    TupleDeformScratch* scratch)
{
    pgz_check_cancel();
    HeapTupleData tuple;
    tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
    tuple.t_data = rec;

    if (schema.columns.size() > 15) {
        writer.begin_map_preencoded(schema.msgpack_map_header_ptr, schema.msgpack_map_header_len);
    } else {
        writer.begin_map(schema.columns.size());
    }
    if (!schema.use_deform_access) {
        for (const CachedColumn& col : schema.columns) {
            bool isnull;
            Datum value = heap_getattr(&tuple, col.attnum, schema.tupdesc, &isnull);
            writer.key_preencoded(col.msgpack_key_ptr, col.msgpack_key_len);
            col.msgpack_scalar_writer(writer, col, value, isnull);
        }
    } else {
        const size_t nattrs = static_cast<size_t>(schema.tupdesc->natts);
        scratch->ensure(nattrs);
        heap_deform_tuple(&tuple, schema.tupdesc, scratch->values, scratch->nulls);
        for (const CachedColumn& col : schema.columns) {
            const int idx = col.attnum - 1;
            writer.key_preencoded(col.msgpack_key_ptr, col.msgpack_key_len);
            col.msgpack_scalar_writer(writer, col, scratch->values[idx], scratch->nulls[idx]);
        }
    }
    writer.end_map();
}

// Allocates the bytea for a serialized result of `len` bytes. Called inside
// the serializers' try blocks: a result over the 1 GB varlena limit throws,
// so the C++ buffer holding it is freed by normal unwinding. palloc's own
// error would longjmp past it and leak the whole buffer.
static inline bytea* pgz_alloc_result_bytea(size_t len)
{
    if (len > MaxAllocSize - VARHDRSZ) {
        throw std::length_error("serialized result is " + std::to_string(len) +
                                " bytes, more than the 1 GB limit of a bytea");
    }
    return (bytea*) palloc(len + VARHDRSZ);
}

static inline z::MsgPackRootSerializer& msgpack_reusable_root()
{
    static z::MsgPackRootSerializer rs;
    return rs;
}

// Empties the reused MessagePack buffer, and gives its memory back if one
// call grew it past 1 MB: clearing alone keeps the capacity, so a single
// 200 MB batch kept 200 MB resident for the rest of the session.
static inline void msgpack_release_reusable_root(z::MsgPackRootSerializer& rs)
{
    constexpr size_t kKeepCapacity = 1024 * 1024;
    if (rs.sbuf.alloc > kKeepCapacity) {
        msgpack_sbuffer_destroy(&rs.sbuf);
        msgpack_sbuffer_init(&rs.sbuf);
    } else {
        msgpack_sbuffer_clear(&rs.sbuf);
    }
}

static inline bytea* msgpack_result_from_reusable_root(z::MsgPackRootSerializer& rs)
{
    size_t len = rs.sbuf.size;
    bytea* result = pgz_alloc_result_bytea(len);
    SET_VARSIZE(result, len + VARHDRSZ);
    if (len > 0) {
        memcpy(VARDATA(result), rs.sbuf.data, len);
    }
    msgpack_release_reusable_root(rs);
    return result;
}

// Shared by every protocol's try_serialize_*_row_fast/_array_fast: whether
// a schema, AND every composite/array-of-composite column it recursively
// contains, is fast-path eligible. Nothing here is protocol-specific --
// fast_supported and column kinds don't vary by wire format -- so one
// implementation serves msgpack/cbor/zera/flex/ion/bson/beve alike.
static bool schema_recursive_supported(
    const CachedSchema& schema, std::unordered_set<Oid>& active_types)
{
    if (!schema.fast_supported) {
        return false;
    }
    for (const CachedColumn& col : schema.columns) {
        Oid nested_type = InvalidOid;
        if (col.kind == ConverterKind::Composite) {
            nested_type = col.typid;
        } else if (col.kind == ConverterKind::Array &&
                   col.array_element_kind == ConverterKind::Composite) {
            nested_type = col.array_element_typid;
        }
        if (!OidIsValid(nested_type) || !active_types.insert(nested_type).second) {
            continue;
        }
        const CachedSchema& nested = get_cached_schema(nested_type, -1);
        const bool supported = schema_recursive_supported(nested, active_types);
        active_types.erase(nested_type);
        if (!supported) {
            return false;
        }
    }
    return true;
}

static bytea* try_serialize_msgpack_row_fast(HeapTupleHeader rec)
{
    Oid tupType = HeapTupleHeaderGetTypeId(rec);
    int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    if (!schema.fast_supported) {
        return nullptr;
    }
    if (schema.has_recursive_columns) {
        std::unordered_set<Oid> active_types{tupType};
        if (!schema_recursive_supported(schema, active_types)) {
            return nullptr;
        }
    }

    z::MsgPackRootSerializer& rs = msgpack_reusable_root();
    msgpack_sbuffer_clear(&rs.sbuf);

    try {
        z::MsgPackSerializer writer(rs);
        if (!schema.use_deform_access) {
            msgpack_write_record_map(writer, rec, schema, nullptr);
        } else {
            TupleDeformScratch scratch;
            msgpack_write_record_map(writer, rec, schema, &scratch);
        }

        return msgpack_result_from_reusable_root(rs);
    } catch (const std::exception& ex) {
        msgpack_release_reusable_root(rs);
        pgz_catch(ex.what());
    } catch (...) {
        msgpack_release_reusable_root(rs);
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast MessagePack row serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast MessagePack row serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_msgpack_array_fast(Datum* elements, bool* nulls, int nitems)
{
    pg_vector<const CachedSchema*> schemas;  // palloc: survives a reported error without leaking
    schemas.reserve(nitems);

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            schemas.push_back(nullptr);
            continue;
        }

        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        Oid tupType = HeapTupleHeaderGetTypeId(rec);
        int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
        const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

        if (!schema.fast_supported) {
            return nullptr;
        }
        if (schema.has_recursive_columns) {
            std::unordered_set<Oid> active_types{tupType};
            if (!schema_recursive_supported(schema, active_types)) {
                return nullptr;
            }
        }
        schemas.push_back(&schema);
    }

    z::MsgPackRootSerializer& rs = msgpack_reusable_root();
    msgpack_sbuffer_clear(&rs.sbuf);

    try {
        z::MsgPackSerializer writer(rs);
        TupleDeformScratch scratch;

        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
                msgpack_write_record_map(writer, rec, *schemas[i], &scratch);
            }
        }
        writer.end_array();

        return msgpack_result_from_reusable_root(rs);
    } catch (const std::exception& ex) {
        msgpack_release_reusable_root(rs);
        pgz_catch(ex.what());
    } catch (...) {
        msgpack_release_reusable_root(rs);
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast MessagePack batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast MessagePack batch serialization failed with unknown exception")));
    }

    return nullptr;
}

// ===== Generic Writer-concept-only fast-path writers =========================
//
// Shared by every protocol whose Serializer needs nothing beyond the
// standard zerialize Writer concept (begin_map(n)/key(sv)/int64(v)/
// double_(v)/string(sv)/binary(b)/begin_array(n)/end_array()/end_map()):
// cbor, zera (arrays only -- its record-map writer needs key_preencoded,
// see zera_write_record_map below), flex, ion, bson, beve. msgpack stays
// fully specialized (reserve_raw_append/commit_raw_append,
// begin_map_preencoded/key_preencoded, plus the raw-memory fixed-width
// array optimization with no counterpart here).
//
// Originally cbor's own fast-path writer; templatized in place once the
// same logic was confirmed identical for flex and directly reusable for
// ion/bson/beve (none of the five need anything beyond the Writer
// concept). See vendor/zerialize/UPSTREAM.md-style provenance note: this
// is not a rewrite, just the existing cbor implementation with its
// concrete Serializer type replaced by a template parameter.

template<typename Serializer>
static inline void write_text_generic(Serializer& writer, Datum value)
{
    text* txt = DatumGetTextPP(value);
    const char* ptr = VARDATA_ANY(txt);
    int len = VARSIZE_ANY_EXHDR(txt);
    writer.string(std::string_view(ptr, static_cast<size_t>(len)));
}

template<typename Serializer>
static inline void write_record_map_generic(
    Serializer& writer,
    HeapTupleHeader rec,
    const CachedSchema& schema,
    TupleDeformScratch* scratch);

template<typename Serializer>
static inline void write_array_element_generic(
    Serializer& writer,
    ConverterKind elem_kind,
    Datum value,
    bool isnull)
{
    if (isnull) {
        writer.null();
        return;
    }

    switch (elem_kind) {
        case ConverterKind::Int2:
            writer.int64(static_cast<int64_t>(DatumGetInt16(value)));
            return;
        case ConverterKind::Int4:
            writer.int64(static_cast<int64_t>(DatumGetInt32(value)));
            return;
        case ConverterKind::Int8:
            writer.int64(static_cast<int64_t>(DatumGetInt64(value)));
            return;
        case ConverterKind::Float4:
            writer.double_(static_cast<double>(DatumGetFloat4(value)));
            return;
        case ConverterKind::Float8:
            writer.double_(DatumGetFloat8(value));
            return;
        case ConverterKind::Bool:
            writer.boolean(DatumGetBool(value));
            return;
        case ConverterKind::Text:
        case ConverterKind::JsonText:
            write_text_generic(writer, value);
            return;
        case ConverterKind::Uuid:
        {
            char out[36];
            format_uuid(value, out);
            writer.string(std::string_view(out, sizeof(out)));
            return;
        }
        case ConverterKind::NameText:
            writer.string(name_text_view(value));
            return;
        case ConverterKind::CharText:
        {
            char ch = DatumGetChar(value);
            writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
            return;
        }
        case ConverterKind::EnumText:
            writer.string(enum_label_view(value));
            return;
        case ConverterKind::InetText:
            write_network_string(writer, value, false);
            return;
        case ConverterKind::CidrText:
            write_network_string(writer, value, true);
            return;
        case ConverterKind::IntervalText:
            write_interval_string(writer, value);
            return;
        case ConverterKind::Numeric:
            numeric_write_fast(writer, value);
            return;
        case ConverterKind::Date:
            writer.int64(static_cast<int64_t>(DatumGetDateADT(value)));
            return;
        case ConverterKind::Timestamp:
            writer.int64(static_cast<int64_t>(DatumGetTimestamp(value)));
            return;
        case ConverterKind::Timestamptz:
            writer.int64(static_cast<int64_t>(DatumGetTimestampTz(value)));
            return;
        case ConverterKind::Jsonb:
            writer.binary(datum_jsonb_span(value));
            return;
        case ConverterKind::Bytea:
            writer.binary(datum_bytea_span(value));
            return;
        case ConverterKind::Composite:
        {
            HeapTupleHeader rec = DatumGetHeapTupleHeader(value);
            const CachedSchema& schema = get_cached_schema(
                HeapTupleHeaderGetTypeId(rec), HeapTupleHeaderGetTypMod(rec));
            TupleDeformScratch scratch;
            write_record_map_generic(writer, rec, schema, &scratch);
            return;
        }
        default:
            break;
    }

    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("unsupported array element type for fast serialization path")));
}

// Hoists the elem_kind switch outside the loop for the common case of an
// array with no null elements, instead of re-dispatching per element inside
// write_array_element_generic. Mirrors msgpack_write_array_no_nulls.
template<typename Serializer>
static inline void write_array_no_nulls_generic(
    Serializer& writer,
    ConverterKind elem_kind,
    Datum* elements,
    int nitems)
{
    switch (elem_kind) {
        case ConverterKind::Int2:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetInt16(elements[i])));
            }
            return;
        case ConverterKind::Int4:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetInt32(elements[i])));
            }
            return;
        case ConverterKind::Int8:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetInt64(elements[i])));
            }
            return;
        case ConverterKind::Float4:
            for (int i = 0; i < nitems; i++) {
                writer.double_(static_cast<double>(DatumGetFloat4(elements[i])));
            }
            return;
        case ConverterKind::Float8:
            for (int i = 0; i < nitems; i++) {
                writer.double_(DatumGetFloat8(elements[i]));
            }
            return;
        case ConverterKind::Bool:
            for (int i = 0; i < nitems; i++) {
                writer.boolean(DatumGetBool(elements[i]));
            }
            return;
        case ConverterKind::Text:
        case ConverterKind::JsonText:
            for (int i = 0; i < nitems; i++) {
                write_text_generic(writer, elements[i]);
            }
            return;
        case ConverterKind::Uuid:
            for (int i = 0; i < nitems; i++) {
                char out[36];
                format_uuid(elements[i], out);
                writer.string(std::string_view(out, sizeof(out)));
            }
            return;
        case ConverterKind::NameText:
            for (int i = 0; i < nitems; i++) {
                writer.string(name_text_view(elements[i]));
            }
            return;
        case ConverterKind::CharText:
            for (int i = 0; i < nitems; i++) {
                char ch = DatumGetChar(elements[i]);
                writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
            }
            return;
        case ConverterKind::EnumText:
            for (int i = 0; i < nitems; i++) {
                writer.string(enum_label_view(elements[i]));
            }
            return;
        case ConverterKind::InetText:
            for (int i = 0; i < nitems; i++) {
                write_network_string(writer, elements[i], false);
            }
            return;
        case ConverterKind::CidrText:
            for (int i = 0; i < nitems; i++) {
                write_network_string(writer, elements[i], true);
            }
            return;
        case ConverterKind::IntervalText:
            for (int i = 0; i < nitems; i++) {
                write_interval_string(writer, elements[i]);
            }
            return;
        case ConverterKind::Numeric:
            for (int i = 0; i < nitems; i++) {
                numeric_write_fast(writer, elements[i]);
            }
            return;
        case ConverterKind::Date:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetDateADT(elements[i])));
            }
            return;
        case ConverterKind::Timestamp:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetTimestamp(elements[i])));
            }
            return;
        case ConverterKind::Timestamptz:
            for (int i = 0; i < nitems; i++) {
                writer.int64(static_cast<int64_t>(DatumGetTimestampTz(elements[i])));
            }
            return;
        case ConverterKind::Jsonb:
            for (int i = 0; i < nitems; i++) {
                writer.binary(datum_jsonb_span(elements[i]));
            }
            return;
        case ConverterKind::Bytea:
            for (int i = 0; i < nitems; i++) {
                writer.binary(datum_bytea_span(elements[i]));
            }
            return;
        case ConverterKind::Composite:
            for (int i = 0; i < nitems; i++) {
                write_array_element_generic(writer, ConverterKind::Composite, elements[i], false);
            }
            return;
        default:
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("unsupported array element type for fast serialization path")));
    }
}

// See msgpack_write_array_dim for why this is decided per-value, not per-schema.
template<typename Serializer>
static void write_array_dim_generic(
    Serializer& writer,
    const CachedColumn& col,
    Datum* elements,
    bool* nulls,
    const int* dims,
    int ndim,
    int depth,
    int* offset)
{
    writer.begin_array(static_cast<size_t>(dims[depth]));
    if (depth == ndim - 1) {
        for (int i = 0; i < dims[depth]; i++, (*offset)++) {
            if (nulls[*offset]) {
                writer.null();
            } else if (col.array_element_kind == ConverterKind::Fallback) {
                write_output_string(writer, col.array_element_typoutput, elements[*offset]);
            } else {
                write_array_element_generic(writer, col.array_element_kind, elements[*offset], false);
            }
        }
    } else {
        for (int i = 0; i < dims[depth]; i++) {
            write_array_dim_generic(writer, col, elements, nulls, dims, ndim, depth + 1, offset);
        }
    }
    writer.end_array();
}

template<typename Serializer>
static inline void write_array_generic(
    Serializer& writer,
    const CachedColumn& col,
    Datum value)
{
    pgz_check_cancel();
    ArrayType* arr = DatumGetArrayTypeP(value);
    int ndim = ARR_NDIM(arr);

    if (ndim == 0) {
        writer.begin_array(0);
        writer.end_array();
        return;
    }

    if (ndim != 1) {
        Datum* elements;
        bool* nulls;
        int nitems;
        deconstruct_array(arr,
                          col.array_element_typid,
                          col.array_typlen,
                          col.array_typbyval,
                          col.array_typalign,
                          &elements,
                          &nulls,
                          &nitems);

        int offset = 0;
        write_array_dim_generic(writer, col, elements, nulls, ARR_DIMS(arr), ndim, 0, &offset);

        pfree(elements);
        pfree(nulls);
        return;
    }

    Datum* elements;
    bool* nulls;
    int nitems;
    deconstruct_array(arr,
                      col.array_element_typid,
                      col.array_typlen,
                      col.array_typbyval,
                      col.array_typalign,
                      &elements,
                      &nulls,
                      &nitems);

    writer.begin_array(static_cast<size_t>(nitems));
    if (col.array_element_kind == ConverterKind::Fallback) {
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                write_output_string(writer, col.array_element_typoutput, elements[i]);
            }
        }
    } else if (!ARR_HASNULL(arr)) {
        write_array_no_nulls_generic(writer, col.array_element_kind, elements, nitems);
    } else {
        for (int i = 0; i < nitems; i++) {
            write_array_element_generic(writer, col.array_element_kind, elements[i], nulls[i]);
        }
    }
    writer.end_array();

    pfree(elements);
    pfree(nulls);
}

template<typename Serializer>
static inline void write_scalar_generic(
    Serializer& writer,
    const CachedColumn& col,
    Datum value,
    bool isnull)
{
    if (isnull) {
        writer.null();
        return;
    }

    switch (col.kind) {
        case ConverterKind::Int2:
            writer.int64(static_cast<int64_t>(DatumGetInt16(value)));
            return;
        case ConverterKind::Int4:
            writer.int64(static_cast<int64_t>(DatumGetInt32(value)));
            return;
        case ConverterKind::Int8:
            writer.int64(static_cast<int64_t>(DatumGetInt64(value)));
            return;
        case ConverterKind::Float4:
            writer.double_(static_cast<double>(DatumGetFloat4(value)));
            return;
        case ConverterKind::Float8:
            writer.double_(DatumGetFloat8(value));
            return;
        case ConverterKind::Bool:
            writer.boolean(DatumGetBool(value));
            return;
        case ConverterKind::Text:
        case ConverterKind::JsonText:
            write_text_generic(writer, value);
            return;
        case ConverterKind::Uuid:
        {
            char out[36];
            format_uuid(value, out);
            writer.string(std::string_view(out, sizeof(out)));
            return;
        }
        case ConverterKind::NameText:
            writer.string(name_text_view(value));
            return;
        case ConverterKind::CharText:
        {
            char ch = DatumGetChar(value);
            writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
            return;
        }
        case ConverterKind::EnumText:
            writer.string(enum_label_view(value));
            return;
        case ConverterKind::InetText:
            write_network_string(writer, value, false);
            return;
        case ConverterKind::CidrText:
            write_network_string(writer, value, true);
            return;
        case ConverterKind::IntervalText:
            write_interval_string(writer, value);
            return;
        case ConverterKind::Numeric:
            numeric_write_fast(writer, value);
            return;
        case ConverterKind::Date:
            writer.int64(static_cast<int64_t>(DatumGetDateADT(value)));
            return;
        case ConverterKind::Timestamp:
            writer.int64(static_cast<int64_t>(DatumGetTimestamp(value)));
            return;
        case ConverterKind::Timestamptz:
            writer.int64(static_cast<int64_t>(DatumGetTimestampTz(value)));
            return;
        case ConverterKind::Jsonb:
            writer.binary(datum_jsonb_span(value));
            return;
        case ConverterKind::Bytea:
            writer.binary(datum_bytea_span(value));
            return;
        case ConverterKind::Array:
            write_array_generic(writer, col, value);
            return;
        case ConverterKind::Composite:
        {
            HeapTupleHeader rec = DatumGetHeapTupleHeader(value);
            const CachedSchema& schema = get_cached_schema(
                HeapTupleHeaderGetTypeId(rec), HeapTupleHeaderGetTypMod(rec));
            TupleDeformScratch scratch;
            write_record_map_generic(writer, rec, schema, &scratch);
            return;
        }
        case ConverterKind::Fallback:
        {
            char* str = OidOutputFunctionCall(col.typoutput, value);
            writer.string(std::string_view(str));
            pfree(str);
            return;
        }
        default:
            break;
    }

    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("unsupported type for fast serialization path"),
             errdetail("column type OID %u", col.typid)));
}

template<typename Serializer>
static inline void write_record_map_generic(
    Serializer& writer,
    HeapTupleHeader rec,
    const CachedSchema& schema,
    TupleDeformScratch* scratch)
{
    pgz_check_cancel();
    HeapTupleData tuple;
    tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
    tuple.t_data = rec;

    writer.begin_map(schema.columns.size());
    if (!schema.use_deform_access) {
        for (const CachedColumn& col : schema.columns) {
            bool isnull;
            Datum value = heap_getattr(&tuple, col.attnum, schema.tupdesc, &isnull);
            writer.key(col.name);
            write_scalar_generic(writer, col, value, isnull);
        }
    } else {
        const size_t nattrs = static_cast<size_t>(schema.tupdesc->natts);
        scratch->ensure(nattrs);
        heap_deform_tuple(&tuple, schema.tupdesc, scratch->values, scratch->nulls);
        for (const CachedColumn& col : schema.columns) {
            const int idx = col.attnum - 1;
            writer.key(col.name);
            write_scalar_generic(writer, col, scratch->values[idx], scratch->nulls[idx]);
        }
    }
    writer.end_map();
}

static bytea* try_serialize_cbor_row_fast(HeapTupleHeader rec)
{
    Oid tupType = HeapTupleHeaderGetTypeId(rec);
    int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    if (!schema.fast_supported) {
        return nullptr;
    }
    if (schema.has_recursive_columns) {
        std::unordered_set<Oid> active_types{tupType};
        if (!schema_recursive_supported(schema, active_types)) {
            return nullptr;
        }
    }

    try {
        z::cborjc::RootSerializer rs;
        z::cborjc::Serializer writer(rs);
        if (!schema.use_deform_access) {
            write_record_map_generic(writer, rec, schema, nullptr);
        } else {
            TupleDeformScratch scratch;
            write_record_map_generic(writer, rec, schema, &scratch);
        }

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast CBOR row serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast CBOR row serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_cbor_array_fast(Datum* elements, bool* nulls, int nitems)
{
    pg_vector<const CachedSchema*> schemas;  // palloc: survives a reported error without leaking
    schemas.reserve(nitems);

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            schemas.push_back(nullptr);
            continue;
        }

        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        Oid tupType = HeapTupleHeaderGetTypeId(rec);
        int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
        const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

        if (!schema.fast_supported) {
            return nullptr;
        }
        if (schema.has_recursive_columns) {
            std::unordered_set<Oid> active_types{tupType};
            if (!schema_recursive_supported(schema, active_types)) {
                return nullptr;
            }
        }
        schemas.push_back(&schema);
    }

    try {
        z::cborjc::RootSerializer rs;
        z::cborjc::Serializer writer(rs);
        TupleDeformScratch scratch;

        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
                write_record_map_generic(writer, rec, *schemas[i], &scratch);
            }
        }
        writer.end_array();

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast CBOR batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast CBOR batch serialization failed with unknown exception")));
    }

    return nullptr;
}

// ===== Ion / BSON / BEVE fast-path entry points ===============================
//
// All three Serializers (z::Ion::Serializer, z::Bson::Serializer,
// z::Beve::Serializer) already implement the full Writer concept used by
// write_record_map_generic/write_scalar_generic/write_array_generic above
// (see each header's own Serializer class), so unlike msgpack/zera these
// need no new vendored-header primitives -- just the same thin entry-point
// shape cbor/flex already have. BSON has no row-batch entry point: BSON's
// wire format can't distinguish a root array from a root document (see
// BSON.md and the comment above rows_to_bson's absence further down), so
// there is no rows_to_bson to back and array_to_binary<z::Bson> is never
// instantiated.

static bytea* try_serialize_ion_row_fast(HeapTupleHeader rec)
{
    Oid tupType = HeapTupleHeaderGetTypeId(rec);
    int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    if (!schema.fast_supported) {
        return nullptr;
    }
    if (schema.has_recursive_columns) {
        std::unordered_set<Oid> active_types{tupType};
        if (!schema_recursive_supported(schema, active_types)) {
            return nullptr;
        }
    }

    try {
        z::Ion::RootSerializer rs;
        z::Ion::Serializer writer(rs);
        if (!schema.use_deform_access) {
            write_record_map_generic(writer, rec, schema, nullptr);
        } else {
            TupleDeformScratch scratch;
            write_record_map_generic(writer, rec, schema, &scratch);
        }

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast Ion row serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast Ion row serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_ion_array_fast(Datum* elements, bool* nulls, int nitems)
{
    pg_vector<const CachedSchema*> schemas;  // palloc: survives a reported error without leaking
    schemas.reserve(nitems);

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            schemas.push_back(nullptr);
            continue;
        }

        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        Oid tupType = HeapTupleHeaderGetTypeId(rec);
        int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
        const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

        if (!schema.fast_supported) {
            return nullptr;
        }
        if (schema.has_recursive_columns) {
            std::unordered_set<Oid> active_types{tupType};
            if (!schema_recursive_supported(schema, active_types)) {
                return nullptr;
            }
        }
        schemas.push_back(&schema);
    }

    try {
        z::Ion::RootSerializer rs;
        z::Ion::Serializer writer(rs);
        TupleDeformScratch scratch;

        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
                write_record_map_generic(writer, rec, *schemas[i], &scratch);
            }
        }
        writer.end_array();

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast Ion batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast Ion batch serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_bson_row_fast(HeapTupleHeader rec)
{
    Oid tupType = HeapTupleHeaderGetTypeId(rec);
    int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    if (!schema.fast_supported) {
        return nullptr;
    }
    if (schema.has_recursive_columns) {
        std::unordered_set<Oid> active_types{tupType};
        if (!schema_recursive_supported(schema, active_types)) {
            return nullptr;
        }
    }

    try {
        z::Bson::RootSerializer rs;
        z::Bson::Serializer writer(rs);
        if (!schema.use_deform_access) {
            write_record_map_generic(writer, rec, schema, nullptr);
        } else {
            TupleDeformScratch scratch;
            write_record_map_generic(writer, rec, schema, &scratch);
        }

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast BSON row serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast BSON row serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_beve_row_fast(HeapTupleHeader rec)
{
    Oid tupType = HeapTupleHeaderGetTypeId(rec);
    int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    if (!schema.fast_supported) {
        return nullptr;
    }
    if (schema.has_recursive_columns) {
        std::unordered_set<Oid> active_types{tupType};
        if (!schema_recursive_supported(schema, active_types)) {
            return nullptr;
        }
    }

    try {
        z::Beve::RootSerializer rs;
        z::Beve::Serializer writer(rs);
        if (!schema.use_deform_access) {
            write_record_map_generic(writer, rec, schema, nullptr);
        } else {
            TupleDeformScratch scratch;
            write_record_map_generic(writer, rec, schema, &scratch);
        }

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast BEVE row serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast BEVE row serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_beve_array_fast(Datum* elements, bool* nulls, int nitems)
{
    pg_vector<const CachedSchema*> schemas;  // palloc: survives a reported error without leaking
    schemas.reserve(nitems);

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            schemas.push_back(nullptr);
            continue;
        }

        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        Oid tupType = HeapTupleHeaderGetTypeId(rec);
        int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
        const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

        if (!schema.fast_supported) {
            return nullptr;
        }
        if (schema.has_recursive_columns) {
            std::unordered_set<Oid> active_types{tupType};
            if (!schema_recursive_supported(schema, active_types)) {
                return nullptr;
            }
        }
        schemas.push_back(&schema);
    }

    try {
        z::Beve::RootSerializer rs;
        z::Beve::Serializer writer(rs);
        TupleDeformScratch scratch;

        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
                write_record_map_generic(writer, rec, *schemas[i], &scratch);
            }
        }
        writer.end_array();

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast BEVE batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast BEVE batch serialization failed with unknown exception")));
    }

    return nullptr;
}

static inline void zera_write_text(z::zera::Serializer& writer, Datum value)
{
    text* txt = DatumGetTextPP(value);
    const char* ptr = VARDATA_ANY(txt);
    int len = VARSIZE_ANY_EXHDR(txt);
    writer.string(std::string_view(ptr, static_cast<size_t>(len)));
}

static inline void zera_write_record_map(
    z::zera::Serializer& writer,
    HeapTupleHeader rec,
    const CachedSchema& schema,
    TupleDeformScratch* scratch);

static inline void zera_write_scalar(
    z::zera::Serializer& writer,
    const CachedColumn& col,
    Datum value,
    bool isnull)
{
    if (isnull) {
        writer.null();
        return;
    }

    switch (col.kind) {
        case ConverterKind::Int2:
            writer.int64(static_cast<int64_t>(DatumGetInt16(value)));
            return;
        case ConverterKind::Int4:
            writer.int64(static_cast<int64_t>(DatumGetInt32(value)));
            return;
        case ConverterKind::Int8:
            writer.int64(static_cast<int64_t>(DatumGetInt64(value)));
            return;
        case ConverterKind::Float4:
            writer.double_(static_cast<double>(DatumGetFloat4(value)));
            return;
        case ConverterKind::Float8:
            writer.double_(DatumGetFloat8(value));
            return;
        case ConverterKind::Bool:
            writer.boolean(DatumGetBool(value));
            return;
        case ConverterKind::Text:
        case ConverterKind::JsonText:
            zera_write_text(writer, value);
            return;
        case ConverterKind::Uuid:
        {
            char out[36];
            format_uuid(value, out);
            writer.string(std::string_view(out, sizeof(out)));
            return;
        }
        case ConverterKind::NameText:
            writer.string(name_text_view(value));
            return;
        case ConverterKind::CharText:
        {
            char ch = DatumGetChar(value);
            writer.string(std::string_view(&ch, ch == '\0' ? 0 : 1));
            return;
        }
        case ConverterKind::EnumText:
            writer.string(enum_label_view(value));
            return;
        case ConverterKind::InetText:
            write_network_string(writer, value, false);
            return;
        case ConverterKind::CidrText:
            write_network_string(writer, value, true);
            return;
        case ConverterKind::IntervalText:
            write_interval_string(writer, value);
            return;
        case ConverterKind::Numeric:
            numeric_write_fast(writer, value);
            return;
        case ConverterKind::Date:
            writer.int64(static_cast<int64_t>(DatumGetDateADT(value)));
            return;
        case ConverterKind::Timestamp:
            writer.int64(static_cast<int64_t>(DatumGetTimestamp(value)));
            return;
        case ConverterKind::Timestamptz:
            writer.int64(static_cast<int64_t>(DatumGetTimestampTz(value)));
            return;
        case ConverterKind::Jsonb:
            writer.binary(datum_jsonb_span(value));
            return;
        case ConverterKind::Bytea:
            writer.binary(datum_bytea_span(value));
            return;
        case ConverterKind::Array:
            write_array_generic(writer, col, value);
            return;
        case ConverterKind::Composite:
        {
            HeapTupleHeader rec = DatumGetHeapTupleHeader(value);
            const CachedSchema& schema = get_cached_schema(
                HeapTupleHeaderGetTypeId(rec), HeapTupleHeaderGetTypMod(rec));
            TupleDeformScratch scratch;
            zera_write_record_map(writer, rec, schema, &scratch);
            return;
        }
        case ConverterKind::Fallback:
        {
            char* str = OidOutputFunctionCall(col.typoutput, value);
            writer.string(std::string_view(str));
            pfree(str);
            return;
        }
        default:
            break;
    }

    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("unsupported type for fast ZERA path"),
             errdetail("column type OID %u", col.typid)));
}

static inline void zera_write_record_map(
    z::zera::Serializer& writer,
    HeapTupleHeader rec,
    const CachedSchema& schema,
    TupleDeformScratch* scratch)
{
    pgz_check_cancel();
    HeapTupleData tuple;
    tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
    tuple.t_data = rec;

    writer.begin_map(schema.columns.size());
    if (!schema.use_deform_access) {
        for (const CachedColumn& col : schema.columns) {
            bool isnull;
            Datum value = heap_getattr(&tuple, col.attnum, schema.tupdesc, &isnull);
            writer.key_preencoded(col.zera_key_encoded);
            zera_write_scalar(writer, col, value, isnull);
        }
    } else {
        const size_t nattrs = static_cast<size_t>(schema.tupdesc->natts);
        scratch->ensure(nattrs);
        heap_deform_tuple(&tuple, schema.tupdesc, scratch->values, scratch->nulls);
        for (const CachedColumn& col : schema.columns) {
            const int idx = col.attnum - 1;
            writer.key_preencoded(col.zera_key_encoded);
            zera_write_scalar(writer, col, scratch->values[idx], scratch->nulls[idx]);
        }
    }
    writer.end_map();
}

static bytea* try_serialize_zera_row_fast(HeapTupleHeader rec)
{
    Oid tupType = HeapTupleHeaderGetTypeId(rec);
    int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    if (!schema.fast_supported) {
        return nullptr;
    }
    if (schema.has_recursive_columns) {
        std::unordered_set<Oid> active_types{tupType};
        if (!schema_recursive_supported(schema, active_types)) {
            return nullptr;
        }
    }

    try {
        z::zera::RootSerializer rs;
        z::zera::Serializer writer(rs);
        if (!schema.use_deform_access) {
            zera_write_record_map(writer, rec, schema, nullptr);
        } else {
            TupleDeformScratch scratch;
            zera_write_record_map(writer, rec, schema, &scratch);
        }

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast ZERA row serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast ZERA row serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_zera_array_fast(Datum* elements, bool* nulls, int nitems)
{
    pg_vector<const CachedSchema*> schemas;  // palloc: survives a reported error without leaking
    schemas.reserve(nitems);

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            schemas.push_back(nullptr);
            continue;
        }

        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        Oid tupType = HeapTupleHeaderGetTypeId(rec);
        int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
        const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

        if (!schema.fast_supported) {
            return nullptr;
        }
        if (schema.has_recursive_columns) {
            std::unordered_set<Oid> active_types{tupType};
            if (!schema_recursive_supported(schema, active_types)) {
                return nullptr;
            }
        }
        schemas.push_back(&schema);
    }

    try {
        z::zera::RootSerializer rs;
        z::zera::Serializer writer(rs);
        TupleDeformScratch scratch;

        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
                zera_write_record_map(writer, rec, *schemas[i], &scratch);
            }
        }
        writer.end_array();

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast ZERA batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast ZERA batch serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_flex_row_fast(HeapTupleHeader rec)
{
    Oid tupType = HeapTupleHeaderGetTypeId(rec);
    int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    if (!schema.fast_supported) {
        return nullptr;
    }
    if (schema.has_recursive_columns) {
        std::unordered_set<Oid> active_types{tupType};
        if (!schema_recursive_supported(schema, active_types)) {
            return nullptr;
        }
    }

    try {
        z::flex::RootSerializer rs;
        z::flex::Serializer writer(rs);
        if (!schema.use_deform_access) {
            write_record_map_generic(writer, rec, schema, nullptr);
        } else {
            TupleDeformScratch scratch;
            write_record_map_generic(writer, rec, schema, &scratch);
        }

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast Flex row serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast Flex row serialization failed with unknown exception")));
    }

    return nullptr;
}

static bytea* try_serialize_flex_array_fast(Datum* elements, bool* nulls, int nitems)
{
    pg_vector<const CachedSchema*> schemas;  // palloc: survives a reported error without leaking
    schemas.reserve(nitems);

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            schemas.push_back(nullptr);
            continue;
        }

        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        Oid tupType = HeapTupleHeaderGetTypeId(rec);
        int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
        const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

        if (!schema.fast_supported) {
            return nullptr;
        }
        if (schema.has_recursive_columns) {
            std::unordered_set<Oid> active_types{tupType};
            if (!schema_recursive_supported(schema, active_types)) {
                return nullptr;
            }
        }
        schemas.push_back(&schema);
    }

    try {
        z::flex::RootSerializer rs;
        z::flex::Serializer writer(rs);
        TupleDeformScratch scratch;

        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if (nulls[i]) {
                writer.null();
            } else {
                HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
                write_record_map_generic(writer, rec, *schemas[i], &scratch);
            }
        }
        writer.end_array();

        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("fast Flex batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("fast Flex batch serialization failed with unknown exception")));
    }

    return nullptr;
}

// ===== Columnar batch serialization =========================================
//
// rows_to_<fmt>(anyarray) above produces an array of row objects -
// [{col1:v,col2:v,...}, {col1:v,col2:v,...}, ...] - which pays every
// format's fixed per-document cost (Ion's mandatory local symbol table,
// FlexBuffers' key/value deduplication + EndMap() sort, zera's per-field
// deliver_vr()+key() dispatch) once *per row*, since each row is its own
// nested document. rows_to_<fmt>_columnar(anyarray) instead produces one
// object with column-arrays as values -
// {col1:[v,v,...], col2:[v,v,...], ...} - so those fixed costs are paid
// once *per column* regardless of row count: a batch of N rows calls
// key() (and, for Ion, its symbol table's hash lookup) M times (once per
// column), not N*M times.
//
// Unlike rows_to_<fmt>, this works for BSON too: BSON's row-batch function
// doesn't exist because BSON's wire format can't distinguish a bare root
// array from a root document (see the comment above try_serialize_ion_
// row_fast) - but a columnar batch's root is always an object, the exact
// shape row_to_bson already produces for a single row, just with
// array-valued fields instead of scalar-valued ones. No such restriction
// applies here.
//
// Scope, deliberately: fast-path only, homogeneous non-null rows (all the
// same composite type - checked, not assumed), no recursive columns
// (composite/array-of-composite) - the same real table shapes rows_to_<fmt>
// already targets. Rather than silently falling back to a slow generic
// path for anything more exotic (the whole point of this feature is a
// throughput win for the common case; a slow columnar path would double
// this feature's engineering/testing surface for a case nothing here has
// actually needed), an ineligible schema is a clear ERROR instead.
//
// Column alignment is inherent to this design, not something that needs
// separate enforcement the way the jsonb_agg()-based approach in
// nats_publish_from_sql.py needed an explicit shared ORDER BY: every
// column array here is built from the *same* pre-deformed per-row Datum/
// null buffer, walked in the same row order, so column[i] for every
// column always belongs to the same source row i by construction.

template<typename Serializer>
static inline void write_columnar_generic(
    Serializer& writer,
    Datum* elements, bool* nulls, int nitems,
    const CachedSchema& schema)
{
    const size_t nattrs = static_cast<size_t>(schema.tupdesc->natts);
    const size_t total = static_cast<size_t>(nitems) * nattrs;
    std::vector<Datum> all_values(total);
    std::unique_ptr<bool[]> all_nulls = std::make_unique<bool[]>(total);
    std::fill(all_nulls.get(), all_nulls.get() + total, true);

    for (int i = 0; i < nitems; i++) {
        if ((i & 1023) == 0) {
            pgz_check_cancel();
        }
        if (nulls[i]) {
            continue; // leaves this row's slice all-null (the null-row case)
        }
        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        HeapTupleData tuple;
        tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
        tuple.t_data = rec;
        heap_deform_tuple(&tuple, schema.tupdesc,
                          &all_values[static_cast<size_t>(i) * nattrs],
                          &all_nulls[static_cast<size_t>(i) * nattrs]);
    }

    writer.begin_map(schema.columns.size());
    for (const CachedColumn& col : schema.columns) {
        const int idx = col.attnum - 1;
        writer.key(col.name);
        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if ((i & 1023) == 0) {
                pgz_check_cancel();
            }
            const size_t off = static_cast<size_t>(i) * nattrs + static_cast<size_t>(idx);
            write_scalar_generic(writer, col, all_values[off], all_nulls[off]);
        }
        writer.end_array();
    }
    writer.end_map();
}

static inline void msgpack_write_columnar(
    z::MsgPackSerializer& writer,
    Datum* elements, bool* nulls, int nitems,
    const CachedSchema& schema)
{
    const size_t nattrs = static_cast<size_t>(schema.tupdesc->natts);
    const size_t total = static_cast<size_t>(nitems) * nattrs;
    std::vector<Datum> all_values(total);
    std::unique_ptr<bool[]> all_nulls = std::make_unique<bool[]>(total);
    std::fill(all_nulls.get(), all_nulls.get() + total, true);

    for (int i = 0; i < nitems; i++) {
        if ((i & 1023) == 0) {
            pgz_check_cancel();
        }
        if (nulls[i]) {
            continue;
        }
        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        HeapTupleData tuple;
        tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
        tuple.t_data = rec;
        heap_deform_tuple(&tuple, schema.tupdesc,
                          &all_values[static_cast<size_t>(i) * nattrs],
                          &all_nulls[static_cast<size_t>(i) * nattrs]);
    }

    if (schema.columns.size() > 15) {
        writer.begin_map_preencoded(schema.msgpack_map_header_ptr, schema.msgpack_map_header_len);
    } else {
        writer.begin_map(schema.columns.size());
    }
    for (const CachedColumn& col : schema.columns) {
        const int idx = col.attnum - 1;
        writer.key_preencoded(col.msgpack_key_ptr, col.msgpack_key_len);
        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if ((i & 1023) == 0) {
                pgz_check_cancel();
            }
            const size_t off = static_cast<size_t>(i) * nattrs + static_cast<size_t>(idx);
            col.msgpack_scalar_writer(writer, col, all_values[off], all_nulls[off]);
        }
        writer.end_array();
    }
    writer.end_map();
}

static inline void zera_write_columnar(
    z::zera::Serializer& writer,
    Datum* elements, bool* nulls, int nitems,
    const CachedSchema& schema)
{
    const size_t nattrs = static_cast<size_t>(schema.tupdesc->natts);
    const size_t total = static_cast<size_t>(nitems) * nattrs;
    std::vector<Datum> all_values(total);
    std::unique_ptr<bool[]> all_nulls = std::make_unique<bool[]>(total);
    std::fill(all_nulls.get(), all_nulls.get() + total, true);

    for (int i = 0; i < nitems; i++) {
        if ((i & 1023) == 0) {
            pgz_check_cancel();
        }
        if (nulls[i]) {
            continue;
        }
        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        HeapTupleData tuple;
        tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
        tuple.t_data = rec;
        heap_deform_tuple(&tuple, schema.tupdesc,
                          &all_values[static_cast<size_t>(i) * nattrs],
                          &all_nulls[static_cast<size_t>(i) * nattrs]);
    }

    writer.begin_map(schema.columns.size());
    for (const CachedColumn& col : schema.columns) {
        const int idx = col.attnum - 1;
        writer.key_preencoded(col.zera_key_encoded);
        writer.begin_array(static_cast<size_t>(nitems));
        for (int i = 0; i < nitems; i++) {
            if ((i & 1023) == 0) {
                pgz_check_cancel();
            }
            const size_t off = static_cast<size_t>(i) * nattrs + static_cast<size_t>(idx);
            zera_write_scalar(writer, col, all_values[off], all_nulls[off]);
        }
        writer.end_array();
    }
    writer.end_map();
}

// Finds the schema shared by every non-null element of a columnar batch
// input, or raises a clear error - unlike rows_to_<fmt>'s per-row schema
// list (supporting heterogeneous element types), a columnar batch has one
// fixed column set for the whole message, so every non-null row must
// share the same composite type.
static const CachedSchema* columnar_batch_schema(Datum* elements, bool* nulls, int nitems)
{
    const CachedSchema* schema = nullptr;
    Oid schema_type = InvalidOid;
    int32 schema_typmod = -1;
    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            continue;
        }
        HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
        Oid tupType = HeapTupleHeaderGetTypeId(rec);
        // The typmod matters as much as the OID: every anonymous record
        // shares RECORDOID and is told apart only by its typmod, and
        // ARRAY[ROW(1, 'a'::text), ROW(2, 3)] is a valid record[]. Each row
        // is deformed with the first row's tuple descriptor, so a row of a
        // different shape would be read with the wrong column types.
        int32 tupTypmod = HeapTupleHeaderGetTypMod(rec);
        if (!schema) {
            schema = &get_cached_schema(tupType, tupTypmod);
            schema_type = tupType;
            schema_typmod = tupTypmod;
        } else if (tupType != schema_type || tupTypmod != schema_typmod) {
            ereport(ERROR,
                    (errcode(ERRCODE_DATATYPE_MISMATCH),
                     errmsg("columnar batch serialization requires all rows to share the same composite type"),
                     errdetail("Row %d has a different row type than earlier rows.", i + 1)));
        }
    }
    if (!schema) {
        ereport(ERROR,
                (errcode(ERRCODE_DATATYPE_MISMATCH),
                 errmsg("columnar batch serialization requires at least one non-null row "
                        "to determine the column schema")));
    }
    if (!schema->fast_supported || schema->has_recursive_columns) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("columnar batch serialization does not support this row's column types"),
                 errdetail("Contains a column type outside the fast columnar path's scope "
                          "(e.g. a nested composite or array-of-composite column).")));
    }
    return schema;
}

static bytea* try_serialize_msgpack_columnar_fast(Datum* elements, bool* nulls, int nitems)
{
    const CachedSchema& schema = *columnar_batch_schema(elements, nulls, nitems);
    try {
        z::MsgPackRootSerializer rs;
        z::MsgPackSerializer writer(rs);
        msgpack_write_columnar(writer, elements, nulls, nitems, schema);
        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("columnar MessagePack batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("columnar MessagePack batch serialization failed with unknown exception")));
    }
    return nullptr;
}

static bytea* try_serialize_zera_columnar_fast(Datum* elements, bool* nulls, int nitems)
{
    const CachedSchema& schema = *columnar_batch_schema(elements, nulls, nitems);
    try {
        z::zera::RootSerializer rs;
        z::zera::Serializer writer(rs);
        zera_write_columnar(writer, elements, nulls, nitems, schema);
        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("columnar ZERA batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("columnar ZERA batch serialization failed with unknown exception")));
    }
    return nullptr;
}

// Shared entry point for the five formats using write_columnar_generic<>
// (cbor/flex/ion/bson/beve) - only the concrete RootSerializer/Serializer
// types and the error message's format name differ per format.
template<typename Protocol>
static bytea* try_serialize_columnar_generic_fast(
    Datum* elements, bool* nulls, int nitems, const char* format_name)
{
    const CachedSchema& schema = *columnar_batch_schema(elements, nulls, nitems);
    try {
        typename Protocol::RootSerializer rs;
        typename Protocol::Serializer writer(rs);
        write_columnar_generic(writer, elements, nulls, nitems, schema);
        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("columnar %s batch serialization failed", format_name),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("columnar %s batch serialization failed with unknown exception", format_name)));
    }
    return nullptr;
}

template<typename Protocol>
static bytea* array_to_binary_columnar(ArrayType* arr, const char* format_name)
{
    Oid element_type = ARR_ELEMTYPE(arr);
    int ndim = ARR_NDIM(arr);

    if (ndim == 0 || ArrayGetNItems(ndim, ARR_DIMS(arr)) == 0) {
        // Empty input -> an empty object (zero columns, zero rows) - the
        // columnar counterpart of array_to_binary's empty-array handling.
        typename Protocol::RootSerializer rs;
        typename Protocol::Serializer writer(rs);
        writer.begin_map(0);
        writer.end_map();
        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = (bytea*) palloc(len + VARHDRSZ);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    }

    if (ndim > 1) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("multidimensional arrays not supported for columnar batch serialization")));
    }

    if (element_type != RECORDOID && get_typtype(element_type) != TYPTYPE_COMPOSITE) {
        ereport(ERROR,
                (errcode(ERRCODE_DATATYPE_MISMATCH),
                 errmsg("columnar batch serialization requires an array of composite records"),
                 errdetail("Got array element type OID %u.", element_type)));
    }

    int16 typlen;
    bool typbyval;
    char typalign;
    get_typlenbyvalalign(element_type, &typlen, &typbyval, &typalign);

    Datum* elements;
    bool* nulls;
    int nitems;
    deconstruct_array(arr, element_type, typlen, typbyval, typalign, &elements, &nulls, &nitems);

    bytea* result;
    if constexpr (std::is_same_v<Protocol, z::MsgPack>) {
        result = try_serialize_msgpack_columnar_fast(elements, nulls, nitems);
    } else if constexpr (std::is_same_v<Protocol, z::Zera>) {
        result = try_serialize_zera_columnar_fast(elements, nulls, nitems);
    } else {
        result = try_serialize_columnar_generic_fast<Protocol>(elements, nulls, nitems, format_name);
    }

    pfree(elements);
    pfree(nulls);
    return result;
}

// ===== Column aggregates ====================================================
//
// <fmt>_columnar_agg(names text[], VARIADIC "any") builds the same document
// as rows_to_<fmt>_columnar(array_agg(row)) - {"name1": [v,v,...], ...}, one
// array per column, values in aggregation order - from the column values
// themselves:
//
//     SELECT msgpack_columnar_agg(ARRAY['price', 'exchange'], price, exchange)
//     FROM trades GROUP BY ...
//
// rows_to_<fmt>_columnar(array_agg(t)) makes PostgreSQL form a composite
// datum for every row (the whole-row reference), copy it into the array,
// and build the array; the encoder then takes the array apart and deforms
// every row again. Here each value is copied once, into this aggregate's
// per-column buffers, and encoded from there.
//
// Column names come from the first argument, which must be a constant (a
// literal or a parameter), so every row uses the same names. Argument types
// must be known (cast an untyped literal). Column types are those
// rows_to_<fmt>_columnar accepts: no composite or array-of-composite
// columns. No rows gives NULL, as array_agg does.

struct ColumnarAggState {
    const CachedSchema* schema;  // agg_schema_cache entry; see the cache's comment
    int ncols;
    int nrows;
    int capacity;
    Datum** values;  // [ncols][capacity]
    bool** nulls;    // [ncols][capacity]
    bool* typbyval;
    int16* typlen;
    MemoryContext ctx;  // the aggregate's memory context
    char* arena;        // bump allocator for copied by-reference values
    size_t arena_left;
};

// Values copied into the arena are packed into blocks of this size; a value
// larger than kColumnarAggBigValue gets its own allocation.
static constexpr size_t kColumnarAggArenaBlock = 64 * 1024;
static constexpr size_t kColumnarAggBigValue = 8 * 1024;

static void* columnar_agg_alloc(ColumnarAggState* st, size_t len)
{
    len = MAXALIGN(len);
    if (len > kColumnarAggBigValue) {
        return MemoryContextAlloc(st->ctx, len);
    }
    if (len > st->arena_left) {
        st->arena = (char*) MemoryContextAlloc(st->ctx, kColumnarAggArenaBlock);
        st->arena_left = kColumnarAggArenaBlock;
    }
    void* p = st->arena;
    st->arena += len;
    st->arena_left -= len;
    return p;
}

// The cached schema for these column names and types, built on first use.
// Returns nullptr if a C++ exception was caught (reported by the caller).
static const CachedSchema* columnar_agg_schema(const char* const* names, const Oid* types, int ncols)
{
    retire_stale_caches();
    std::string key;
    for (int i = 0; i < ncols; i++) {
        key.append(reinterpret_cast<const char*>(&types[i]), sizeof(Oid));
        key.append(names[i]);
        key.push_back('\0');
    }
    auto it = agg_schema_cache.find(key);
    if (it != agg_schema_cache.end()) {
        return &it->second;
    }
    CachedSchema schema;
    schema.tupdesc = nullptr;
    schema.use_deform_access = false;
    schema.has_recursive_columns = false;
    schema.fast_supported = true;
    schema.columns.reserve(static_cast<size_t>(ncols));
    for (int i = 0; i < ncols; i++) {
        CachedColumn col = build_cached_column(names[i], i + 1, types[i]);
        if (!is_fast_column(col)) {
            schema.fast_supported = false;
        }
        if (column_is_recursive(col)) {
            schema.has_recursive_columns = true;
        }
        schema.columns.push_back(std::move(col));
        CachedColumn& back = schema.columns.back();
        back.msgpack_key_view = back.msgpack_key_encoded;
        back.msgpack_key_ptr = back.msgpack_key_encoded.data();
        back.msgpack_key_len = back.msgpack_key_encoded.size();
    }
    schema.msgpack_map_header_encoded = encode_msgpack_map_header(schema.columns.size());
    schema.msgpack_map_header_ptr = schema.msgpack_map_header_encoded.data();
    schema.msgpack_map_header_len = schema.msgpack_map_header_encoded.size();
    auto [inserted_it, inserted] = agg_schema_cache.emplace(std::move(key), std::move(schema));
    (void)inserted;
    return &inserted_it->second;
}

static ColumnarAggState* columnar_agg_init(FunctionCallInfo fcinfo, MemoryContext aggctx)
{
    if (PG_ARGISNULL(1)) {
        ereport(ERROR,
                (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                 errmsg("column names must not be NULL")));
    }
    // Inside a transition function the arguments are executor parameters,
    // so check the aggregate call itself: its first argument must be a
    // constant (planning folds ARRAY['a', 'b'] into one) or a query
    // parameter.
    Aggref* aggref = AggGetAggref(fcinfo);
    Node* names_expr = (aggref && aggref->args != NIL)
                           ? (Node*) ((TargetEntry*) linitial(aggref->args))->expr
                           : nullptr;
    if (!names_expr || !(IsA(names_expr, Const) ||
                         (IsA(names_expr, Param) &&
                          ((Param*) names_expr)->paramkind == PARAM_EXTERN))) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("column names must be a constant"),
                 errhint("Pass them as an array literal, e.g. ARRAY['price', 'exchange'].")));
    }
    if (get_fn_expr_variadic(fcinfo->flinfo)) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("column values must be passed as separate arguments, not as a VARIADIC array")));
    }
    const int ncols = PG_NARGS() - 2;
    if (ncols < 1) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("at least one column value is required")));
    }

    ArrayType* names_arr = PG_GETARG_ARRAYTYPE_P(1);
    Datum* name_datums;
    bool* name_nulls;
    int nnames;
    if (ARR_NDIM(names_arr) > 1) {
        ereport(ERROR,
                (errcode(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                 errmsg("column names must be a one-dimensional array")));
    }
    deconstruct_array_builtin(names_arr, TEXTOID, &name_datums, &name_nulls, &nnames);
    if (nnames != ncols) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("%d column name(s) given for %d column value(s)", nnames, ncols)));
    }
    const char** names = (const char**) palloc(sizeof(char*) * ncols);
    Oid* types = (Oid*) palloc(sizeof(Oid) * ncols);
    for (int i = 0; i < ncols; i++) {
        if (name_nulls[i]) {
            ereport(ERROR,
                    (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                     errmsg("column name %d is NULL", i + 1)));
        }
        names[i] = TextDatumGetCString(name_datums[i]);
        for (int j = 0; j < i; j++) {
            if (strcmp(names[i], names[j]) == 0) {
                ereport(ERROR,
                        (errcode(ERRCODE_DUPLICATE_COLUMN),
                         errmsg("column name \"%s\" is given more than once", names[i])));
            }
        }
        types[i] = get_fn_expr_argtype(fcinfo->flinfo, i + 2);
        if (!OidIsValid(types[i]) || types[i] == UNKNOWNOID) {
            ereport(ERROR,
                    (errcode(ERRCODE_INDETERMINATE_DATATYPE),
                     errmsg("could not determine the data type of column \"%s\"", names[i]),
                     errhint("Add an explicit cast to the value.")));
        }
    }

    const CachedSchema* schema = nullptr;
    try {
        schema = columnar_agg_schema(names, types, ncols);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("columnar aggregate setup failed"),
                 pgz_caught_what() ? errdetail("%s", pgz_caught_what()) : 0));
    }
    if (!schema->fast_supported || schema->has_recursive_columns) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("columnar aggregation does not support these column types"),
                 errdetail("Contains a column type outside the columnar path's scope "
                           "(e.g. a composite or array-of-composite column).")));
    }

    ColumnarAggState* st = (ColumnarAggState*) MemoryContextAllocZero(aggctx, sizeof(ColumnarAggState));
    st->schema = schema;
    st->ncols = ncols;
    st->capacity = 64;
    st->ctx = aggctx;
    st->values = (Datum**) MemoryContextAlloc(aggctx, sizeof(Datum*) * ncols);
    st->nulls = (bool**) MemoryContextAlloc(aggctx, sizeof(bool*) * ncols);
    st->typbyval = (bool*) MemoryContextAlloc(aggctx, sizeof(bool) * ncols);
    st->typlen = (int16*) MemoryContextAlloc(aggctx, sizeof(int16) * ncols);
    for (int i = 0; i < ncols; i++) {
        st->values[i] = (Datum*) MemoryContextAlloc(aggctx, sizeof(Datum) * st->capacity);
        st->nulls[i] = (bool*) MemoryContextAlloc(aggctx, sizeof(bool) * st->capacity);
        get_typlenbyval(types[i], &st->typlen[i], &st->typbyval[i]);
    }
    pfree(names);
    pfree(types);
    return st;
}

Datum
columnar_agg_transfn(PG_FUNCTION_ARGS)
{
    MemoryContext aggctx;
    if (!AggCheckCallContext(fcinfo, &aggctx)) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("columnar_agg_transfn called in non-aggregate context")));
    }
    ColumnarAggState* st = PG_ARGISNULL(0) ? columnar_agg_init(fcinfo, aggctx)
                                           : (ColumnarAggState*) PG_GETARG_POINTER(0);

    if (st->nrows == st->capacity) {
        if (st->capacity > (int) (MaxAllocSize / sizeof(Datum) / 2)) {
            ereport(ERROR,
                    (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                     errmsg("too many rows in one columnar aggregate group")));
        }
        st->capacity *= 2;
        for (int c = 0; c < st->ncols; c++) {
            st->values[c] = (Datum*) repalloc(st->values[c], sizeof(Datum) * st->capacity);
            st->nulls[c] = (bool*) repalloc(st->nulls[c], sizeof(bool) * st->capacity);
        }
    }

    const int r = st->nrows;
    for (int c = 0; c < st->ncols; c++) {
        const int argno = c + 2;
        if (PG_ARGISNULL(argno)) {
            st->values[c][r] = (Datum) 0;
            st->nulls[c][r] = true;
            continue;
        }
        Datum v = PG_GETARG_DATUM(argno);
        st->nulls[c][r] = false;
        if (st->typbyval[c]) {
            st->values[c][r] = v;
        } else if (st->typlen[c] == -1) {
            // Detoasts compressed or out-of-line values; a short in-line
            // value is kept with its 1-byte header, as the writers accept.
            struct varlena* src = (struct varlena*) DatumGetPointer(v);
            struct varlena* flat = pg_detoast_datum_packed(src);
            const size_t len = VARSIZE_ANY(flat);
            void* dst = columnar_agg_alloc(st, len);
            memcpy(dst, flat, len);
            if (flat != src) {
                pfree(flat);
            }
            st->values[c][r] = PointerGetDatum(dst);
        } else {
            const size_t len = st->typlen[c] == -2 ? strlen(DatumGetCString(v)) + 1
                                                   : (size_t) st->typlen[c];
            void* dst = columnar_agg_alloc(st, len);
            memcpy(dst, DatumGetPointer(v), len);
            st->values[c][r] = PointerGetDatum(dst);
        }
    }
    st->nrows++;
    PG_RETURN_POINTER(st);
}

static void msgpack_write_columnar_agg(z::MsgPackSerializer& writer, const ColumnarAggState* st)
{
    const CachedSchema& schema = *st->schema;
    if (schema.columns.size() > 15) {
        writer.begin_map_preencoded(schema.msgpack_map_header_ptr, schema.msgpack_map_header_len);
    } else {
        writer.begin_map(schema.columns.size());
    }
    for (int c = 0; c < st->ncols; c++) {
        const CachedColumn& col = schema.columns[static_cast<size_t>(c)];
        writer.key_preencoded(col.msgpack_key_ptr, col.msgpack_key_len);
        writer.begin_array(static_cast<size_t>(st->nrows));
        const Datum* values = st->values[c];
        const bool* nulls = st->nulls[c];
        for (int r = 0; r < st->nrows; r++) {
            if ((r & 1023) == 0) {
                pgz_check_cancel();
            }
            col.msgpack_scalar_writer(writer, col, values[r], nulls[r]);
        }
        writer.end_array();
    }
    writer.end_map();
}

static void zera_write_columnar_agg(z::zera::Serializer& writer, const ColumnarAggState* st)
{
    const CachedSchema& schema = *st->schema;
    writer.begin_map(schema.columns.size());
    for (int c = 0; c < st->ncols; c++) {
        const CachedColumn& col = schema.columns[static_cast<size_t>(c)];
        writer.key_preencoded(col.zera_key_encoded);
        writer.begin_array(static_cast<size_t>(st->nrows));
        for (int r = 0; r < st->nrows; r++) {
            if ((r & 1023) == 0) {
                pgz_check_cancel();
            }
            zera_write_scalar(writer, col, st->values[c][r], st->nulls[c][r]);
        }
        writer.end_array();
    }
    writer.end_map();
}

template<typename Serializer>
static void write_columnar_agg_generic(Serializer& writer, const ColumnarAggState* st)
{
    const CachedSchema& schema = *st->schema;
    writer.begin_map(schema.columns.size());
    for (int c = 0; c < st->ncols; c++) {
        const CachedColumn& col = schema.columns[static_cast<size_t>(c)];
        writer.key(col.name);
        writer.begin_array(static_cast<size_t>(st->nrows));
        for (int r = 0; r < st->nrows; r++) {
            if ((r & 1023) == 0) {
                pgz_check_cancel();
            }
            write_scalar_generic(writer, col, st->values[c][r], st->nulls[c][r]);
        }
        writer.end_array();
    }
    writer.end_map();
}

template<typename Protocol>
static Datum columnar_agg_final(FunctionCallInfo fcinfo, const char* format_name)
{
    if (PG_ARGISNULL(0)) {
        PG_RETURN_NULL();
    }
    // Final functions may run more than once per group (e.g. in a window
    // aggregate); the state is only read here.
    const ColumnarAggState* st = (const ColumnarAggState*) PG_GETARG_POINTER(0);
    bytea* result = nullptr;
    try {
        typename Protocol::RootSerializer rs;
        typename Protocol::Serializer writer(rs);
        if constexpr (std::is_same_v<Protocol, z::MsgPack>) {
            msgpack_write_columnar_agg(writer, st);
        } else if constexpr (std::is_same_v<Protocol, z::Zera>) {
            zera_write_columnar_agg(writer, st);
        } else {
            write_columnar_agg_generic(writer, st);
        }
        z::ZBuffer buffer = rs.finish();
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("columnar %s aggregation failed", format_name),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("columnar %s aggregation failed with unknown exception", format_name)));
    }
    PG_RETURN_BYTEA_P(result);
}

Datum msgpack_columnar_agg_final(PG_FUNCTION_ARGS) { return columnar_agg_final<z::MsgPack>(fcinfo, "MessagePack"); }
Datum cbor_columnar_agg_final(PG_FUNCTION_ARGS) { return columnar_agg_final<z::CBOR>(fcinfo, "CBOR"); }
Datum zera_columnar_agg_final(PG_FUNCTION_ARGS) { return columnar_agg_final<z::Zera>(fcinfo, "ZERA"); }
Datum flexbuffers_columnar_agg_final(PG_FUNCTION_ARGS) { return columnar_agg_final<z::Flex>(fcinfo, "FlexBuffers"); }
Datum ion_columnar_agg_final(PG_FUNCTION_ARGS) { return columnar_agg_final<z::Ion>(fcinfo, "Ion"); }
Datum bson_columnar_agg_final(PG_FUNCTION_ARGS) { return columnar_agg_final<z::Bson>(fcinfo, "BSON"); }
Datum beve_columnar_agg_final(PG_FUNCTION_ARGS) { return columnar_agg_final<z::Beve>(fcinfo, "BEVE"); }

// tid_block(tid) -> int8: the block (page) number of a tuple identifier, for
// cutting a table into batches by physical page range, e.g.
// GROUP BY tid_block(ctid) / 40. The usual SQL spelling,
// (ctid::text::point)[0], prints the tid and parses it back as a point.
// int8 because block numbers go up to 2^32 - 1.
Datum
tid_block(PG_FUNCTION_ARGS)
{
    ItemPointer tid = PG_GETARG_ITEMPOINTER(0);
    PG_RETURN_INT64((int64) ItemPointerGetBlockNumberNoCheck(tid));
}

/*
 * Convert a PostgreSQL record (HeapTupleHeader) to a zerialize dynamic map
 * This is used by both single-record and batch processing functions
 */
static z::dyn::Value record_to_dynamic_map(HeapTupleHeader rec)
{
    Oid tupType;
    int32 tupTypmod;
    const CachedSchema* schema;
    HeapTupleData tuple;

    // Extract type info from the record
    tupType = HeapTupleHeaderGetTypeId(rec);
    tupTypmod = HeapTupleHeaderGetTypMod(rec);
    schema = &get_cached_schema(tupType, tupTypmod);
    tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
    tuple.t_data = rec;

    // Build map of column name -> value
    // Pre-allocate space to avoid reallocation overhead
    z::dyn::Value::Map entries;
    entries.reserve(schema->columns.size());

    if (!schema->use_deform_access) {
        for (const CachedColumn& col : schema->columns) {
            bool isnull;
            Datum value = heap_getattr(&tuple, col.attnum, schema->tupdesc, &isnull);
            entries.emplace_back(col.name, datum_to_dynamic_cached(value, isnull, col));
        }
    } else {
        TupleDeformScratch scratch;
        const size_t nattrs = static_cast<size_t>(schema->tupdesc->natts);
        scratch.ensure(nattrs);
        heap_deform_tuple(&tuple, schema->tupdesc, scratch.values, scratch.nulls);
        for (const CachedColumn& col : schema->columns) {
            const int idx = col.attnum - 1;
            entries.emplace_back(col.name,
                                 datum_to_dynamic_cached(scratch.values[idx], scratch.nulls[idx], col));
        }
    }

    return z::dyn::Value::map(std::move(entries));
}

/*
 * Generic helper function to convert PostgreSQL tuple to any binary format
 * Template parameter determines the serialization protocol
 */
template<typename Protocol>
static bytea* tuple_to_binary(HeapTupleHeader rec)
{
    try {
        if constexpr (std::is_same_v<Protocol, z::MsgPack>) {
            if (bytea* fast = try_serialize_msgpack_row_fast(rec)) {
                return fast;
            }
        } else if constexpr (std::is_same_v<Protocol, z::CBOR>) {
            if (bytea* fast = try_serialize_cbor_row_fast(rec)) {
                return fast;
            }
        } else if constexpr (std::is_same_v<Protocol, z::Zera>) {
            if (bytea* fast = try_serialize_zera_row_fast(rec)) {
                return fast;
            }
        } else if constexpr (std::is_same_v<Protocol, z::Flex>) {
            if (bytea* fast = try_serialize_flex_row_fast(rec)) {
                return fast;
            }
        } else if constexpr (std::is_same_v<Protocol, z::Ion>) {
            if (bytea* fast = try_serialize_ion_row_fast(rec)) {
                return fast;
            }
        } else if constexpr (std::is_same_v<Protocol, z::Bson>) {
            if (bytea* fast = try_serialize_bson_row_fast(rec)) {
                return fast;
            }
        } else if constexpr (std::is_same_v<Protocol, z::Beve>) {
            if (bytea* fast = try_serialize_beve_row_fast(rec)) {
                return fast;
            }
        }

        // Convert record to dynamic map
        z::dyn::Value map = record_to_dynamic_map(rec);

        // Serialize
        z::ZBuffer buffer = z::serialize<Protocol>(map);
        std::span<const uint8_t> data = buffer.buf();

        // Allocate PostgreSQL bytea with actual size
        // (Estimation helps zerialize internally, allocation uses actual size)
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);

        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("serialization failed with unknown exception")));
    }

    return nullptr;
}

template<typename Protocol>
static bytea* tuple_to_binary_slow(HeapTupleHeader rec)
{
    try {
        z::dyn::Value map = record_to_dynamic_map(rec);
        z::ZBuffer buffer = z::serialize<Protocol>(map);
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("slow-path serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("slow-path serialization failed with unknown exception")));
    }
    return nullptr;
}

template<typename Protocol>
static bytea* dynamic_to_binary(const z::dyn::Value& v)
{
    try {
        z::ZBuffer buffer = z::serialize<Protocol>(v);
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("%s serialization failed", Protocol::Name),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("%s serialization failed with unknown exception", Protocol::Name)));
    }
    return nullptr;
}

static inline bytea* dynamic_to_msgpack_binary(const z::dyn::Value& v)
{
    return dynamic_to_binary<z::MsgPack>(v);
}

static inline bytea* dynamic_to_ion_binary(const z::dyn::Value& v)
{
    return dynamic_to_binary<z::Ion>(v);
}

static inline bytea* dynamic_to_bson_binary(const z::dyn::Value& v)
{
    return dynamic_to_binary<z::Bson>(v);
}

static inline bytea* dynamic_to_beve_binary(const z::dyn::Value& v)
{
    return dynamic_to_binary<z::Beve>(v);
}

/*
 * Generic helper function to convert array of PostgreSQL tuples to binary format
 * This is the batch processing version for improved performance
 * Template parameter determines the serialization protocol
 */
template<typename Protocol>
static bytea* array_to_binary(ArrayType* arr)
{
    // Get array element type (should be a record type)
    Oid element_type = ARR_ELEMTYPE(arr);
    int ndim = ARR_NDIM(arr);

    // Handle empty arrays
    if (ndim == 0 || ArrayGetNItems(ndim, ARR_DIMS(arr)) == 0) {
        // Return empty array
        z::ZBuffer buffer = z::serialize<Protocol>(z::dyn::Value::array(z::dyn::Value::Array()));
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = (bytea*) palloc(len + VARHDRSZ);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    }

    // For now, handle 1D arrays (covers most use cases)
    if (ndim > 1) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("multidimensional arrays not supported for batch serialization")));
    }

    // Batch functions only support arrays of records/composite values.
    if (element_type != RECORDOID && get_typtype(element_type) != TYPTYPE_COMPOSITE) {
        ereport(ERROR,
                (errcode(ERRCODE_DATATYPE_MISMATCH),
                 errmsg("batch serialization requires an array of composite records"),
                 errdetail("Got array element type OID %u.", element_type)));
    }

    // Get array element info
    int16 typlen;
    bool typbyval;
    char typalign;
    get_typlenbyvalalign(element_type, &typlen, &typbyval, &typalign);

    // Deconstruct array into elements
    Datum* elements;
    bool* nulls;
    int nitems;

    deconstruct_array(arr, element_type, typlen, typbyval, typalign,
                     &elements, &nulls, &nitems);

    if constexpr (std::is_same_v<Protocol, z::MsgPack>) {
        if (bytea* fast = try_serialize_msgpack_array_fast(elements, nulls, nitems)) {
            pfree(elements);
            pfree(nulls);
            return fast;
        }
    } else if constexpr (std::is_same_v<Protocol, z::CBOR>) {
        if (bytea* fast = try_serialize_cbor_array_fast(elements, nulls, nitems)) {
            pfree(elements);
            pfree(nulls);
            return fast;
        }
    } else if constexpr (std::is_same_v<Protocol, z::Zera>) {
        if (bytea* fast = try_serialize_zera_array_fast(elements, nulls, nitems)) {
            pfree(elements);
            pfree(nulls);
            return fast;
        }
    } else if constexpr (std::is_same_v<Protocol, z::Flex>) {
        if (bytea* fast = try_serialize_flex_array_fast(elements, nulls, nitems)) {
            pfree(elements);
            pfree(nulls);
            return fast;
        }
    } else if constexpr (std::is_same_v<Protocol, z::Ion>) {
        if (bytea* fast = try_serialize_ion_array_fast(elements, nulls, nitems)) {
            pfree(elements);
            pfree(nulls);
            return fast;
        }
    } else if constexpr (std::is_same_v<Protocol, z::Beve>) {
        if (bytea* fast = try_serialize_beve_array_fast(elements, nulls, nitems)) {
            pfree(elements);
            pfree(nulls);
            return fast;
        }
    }
    // No z::Bson branch: array_to_binary<z::Bson> is never instantiated --
    // there is no rows_to_bson (BSON's wire format can't distinguish a bare
    // root array from a root document, see BSON.md and try_serialize_bson_
    // row_fast's comment above).

    // Build array of record maps with pre-allocated capacity
    z::dyn::Value::Array result_array;
    result_array.reserve(nitems);  // Pre-allocate array capacity

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            // Add null for NULL records
            result_array.push_back(z::dyn::Value());
        } else {
            // Convert record to map
            HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
            result_array.push_back(record_to_dynamic_map(rec));
        }
    }

    pfree(elements);
    pfree(nulls);

    try {
        // Serialize the array
        z::ZBuffer buffer = z::serialize<Protocol>(z::dyn::Value::array(std::move(result_array)));
        std::span<const uint8_t> data = buffer.buf();

        // Copy to PostgreSQL bytea
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);

        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("batch serialization failed with unknown exception")));
    }

    return nullptr;
}

template<typename Protocol>
static bytea* array_to_binary_slow(ArrayType* arr)
{
    Oid element_type = ARR_ELEMTYPE(arr);
    int ndim = ARR_NDIM(arr);

    if (ndim == 0 || ArrayGetNItems(ndim, ARR_DIMS(arr)) == 0) {
        z::ZBuffer buffer = z::serialize<Protocol>(z::dyn::Value::array(z::dyn::Value::Array()));
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = (bytea*) palloc(len + VARHDRSZ);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    }

    if (ndim > 1) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("multidimensional arrays not supported for batch serialization")));
    }

    if (element_type != RECORDOID && get_typtype(element_type) != TYPTYPE_COMPOSITE) {
        ereport(ERROR,
                (errcode(ERRCODE_DATATYPE_MISMATCH),
                 errmsg("batch serialization requires an array of composite records"),
                 errdetail("Got array element type OID %u.", element_type)));
    }

    int16 typlen;
    bool typbyval;
    char typalign;
    get_typlenbyvalalign(element_type, &typlen, &typbyval, &typalign);

    Datum* elements;
    bool* nulls;
    int nitems;
    deconstruct_array(arr, element_type, typlen, typbyval, typalign, &elements, &nulls, &nitems);

    z::dyn::Value::Array result_array;
    result_array.reserve(nitems);

    for (int i = 0; i < nitems; i++) {
        if (nulls[i]) {
            result_array.push_back(z::dyn::Value());
        } else {
            HeapTupleHeader rec = DatumGetHeapTupleHeader(elements[i]);
            result_array.push_back(record_to_dynamic_map(rec));
        }
    }

    pfree(elements);
    pfree(nulls);

    try {
        z::ZBuffer buffer = z::serialize<Protocol>(z::dyn::Value::array(std::move(result_array)));
        std::span<const uint8_t> data = buffer.buf();
        size_t len = data.size();
        bytea* result = pgz_alloc_result_bytea(len);
        SET_VARSIZE(result, len + VARHDRSZ);
        memcpy(VARDATA(result), data.data(), len);
        return result;
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INTERNAL_ERROR),
                     errmsg("slow-path batch serialization failed"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("slow-path batch serialization failed with unknown exception")));
    }

    return nullptr;
}

/*
 * Single record serialization functions
 */

/*
 * row_to_flexbuffers - Convert PostgreSQL record to FlexBuffers binary format
 */
extern "C" Datum
row_to_flexbuffers(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    // Get the record argument
    rec = PG_GETARG_HEAPTUPLEHEADER(0);

    // Convert to FlexBuffers
    result = tuple_to_binary<z::Flex>(rec);

    PG_RETURN_BYTEA_P(result);
}

/*
 * row_to_msgpack - Convert PostgreSQL record to MessagePack binary format
 */
extern "C" Datum
row_to_msgpack(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    // Get the record argument
    rec = PG_GETARG_HEAPTUPLEHEADER(0);

    // Convert to MessagePack
    result = tuple_to_binary<z::MsgPack>(rec);

    PG_RETURN_BYTEA_P(result);
}

/*
 * row_to_msgpack_slow - Convert PostgreSQL record to MessagePack via generic dynamic path
 * Useful for parity/correctness testing against fast path.
 */
extern "C" Datum
row_to_msgpack_slow(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    rec = PG_GETARG_HEAPTUPLEHEADER(0);
    result = tuple_to_binary_slow<z::MsgPack>(rec);
    PG_RETURN_BYTEA_P(result);
}

/*
 * msgpack_from_jsonb - Convert nested jsonb to nested MessagePack.
 * This is the core bridge for SQL builder parity workflows.
 */
extern "C" Datum
msgpack_from_jsonb(PG_FUNCTION_ARGS)
{
    return pgz_guarded("msgpack_from_jsonb", [&]() -> Datum {
        Jsonb* jb = PG_GETARG_JSONB_P(0);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_msgpack_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * Shared decode core for msgpack_to_jsonb/msgpack_populate_record(set):
 * validates one complete MessagePack value and decodes it straight to a
 * Jsonb* via reader_to_jsonb -- no JSON-text/lexer round trip. Throws
 * z::DeserializationError (or lets one propagate) on any invalid input.
 */
static Jsonb* msgpack_decode_to_jsonb(std::span<const uint8_t> data)
{
    const size_t consumed = msgpack_validate_value(data, 0);
    if (consumed != data.size()) {
        throw z::DeserializationError("trailing bytes after MessagePack value");
    }
    z::MsgPackDeserializer reader(data);
    return reader_to_jsonb(reader);
}

/*
 * msgpack_to_jsonb - Safely decode one complete MessagePack value to jsonb.
 */
extern "C" Datum
msgpack_to_jsonb(PG_FUNCTION_ARGS)
{
    bytea* input = PG_GETARG_BYTEA_PP(0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* result = msgpack_decode_to_jsonb(data);
        PG_FREE_IF_COPY(input, 0);
        PG_RETURN_JSONB_P(result);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid MessagePack input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid MessagePack input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode core for flexbuffers_to_jsonb/flexbuffers_populate_record
 * (set): decodes straight to a Jsonb* via flex_value_to_jsonb -- no
 * JSON-text/lexer round trip.
 *
 * A bare-scalar-root FlexBuffer document (jsonb permits a scalar document)
 * is special-cased here rather than relying on flex_value_to_jsonb's
 * pushJsonbValue(pstate, token, &v) path with a still-NULL pstate: that
 * exact combination isn't something this code depends on, since
 * JsonbValueToJsonb's documented raw-scalar path is the confirmed-safe
 * route instead.
 */
static Jsonb* flex_decode_to_jsonb(const uint8_t* bytes, size_t length)
{
    if (!::flexbuffers::VerifyBuffer(bytes, length)) {
        throw z::DeserializationError("FlexBuffer verification failed");
    }

    ::flexbuffers::Reference root = ::flexbuffers::GetRoot(bytes, length);
    if (!root.IsMap() && !root.IsAnyVector() && !root.IsBlob()) {
        JsonbValue v;
        flex_scalar_to_jsonb_value(root, v);
        return JsonbValueToJsonb(&v);
    }

    JsonbParseState* pstate = nullptr;
    PgBlobArena blob_arena;
    JsonbValue* result = flex_value_to_jsonb(root, &pstate, WJB_VALUE, blob_arena);
    return JsonbValueToJsonb(result);
}

/*
 * flexbuffers_to_jsonb - Verify and decode one FlexBuffer value to jsonb.
 */
extern "C" Datum
flexbuffers_to_jsonb(PG_FUNCTION_ARGS)
{
    bytea* input = PG_GETARG_BYTEA_PP(0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));

    try {
        Jsonb* result = flex_decode_to_jsonb(bytes, length);
        PG_FREE_IF_COPY(input, 0);
        PG_RETURN_JSONB_P(result);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid FlexBuffer input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid FlexBuffer input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode core for cbor_to_jsonb/cbor_populate_record(set): decodes
 * straight to a Jsonb* via cbor_value_to_jsonb -- no JSON-text/lexer round
 * trip.
 *
 * A bare-scalar-root CBOR document (jsonb permits a scalar document) is
 * special-cased here rather than relying on cbor_value_to_jsonb's
 * pushJsonbValue(pstate, token, &v) path with a still-NULL pstate: that
 * exact combination isn't something this code depends on, since
 * JsonbValueToJsonb's documented raw-scalar path is the confirmed-safe
 * route instead. Peeking the one head byte to decide is cheap -- major type
 * alone (2/4/5 = container, 6 = unsupported tag, else = scalar) is enough,
 * no need to fully parse the value twice.
 */
static Jsonb* cbor_decode_to_jsonb(std::span<const uint8_t> data)
{
    CborHead head = cbor_read_head(data, 0);
    if (head.major == 6) {
        throw z::DeserializationError("CBOR semantic tags are not supported");
    }

    PgBlobArena blob_arena;
    if (head.major == 2 || head.major == 4 || head.major == 5) {
        JsonbParseState* pstate = nullptr;
        JsonbValue* result = nullptr;
        const size_t consumed =
            cbor_value_to_jsonb(data, 0, &pstate, WJB_VALUE, blob_arena, &result);
        if (consumed != data.size()) {
            throw z::DeserializationError("trailing bytes after CBOR value");
        }
        return JsonbValueToJsonb(result);
    }

    JsonbValue v;
    const size_t consumed = cbor_scalar_to_jsonb_value(data, 0, v, blob_arena);
    if (consumed != data.size()) {
        throw z::DeserializationError("trailing bytes after CBOR value");
    }
    return JsonbValueToJsonb(&v);
}

/*
 * cbor_to_jsonb - Strictly parse one complete CBOR value to jsonb.
 */
extern "C" Datum
cbor_to_jsonb(PG_FUNCTION_ARGS)
{
    bytea* input = PG_GETARG_BYTEA_PP(0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* result = cbor_decode_to_jsonb(data);
        PG_FREE_IF_COPY(input, 0);
        PG_RETURN_JSONB_P(result);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid CBOR input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid CBOR input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode core for zera_to_jsonb/zera_populate_record(set): decodes
 * straight to a Jsonb* via zera_value_to_jsonb -- no JSON-text/lexer round
 * trip.
 *
 * A bare-scalar-root ZERA document (jsonb permits a scalar document) is
 * special-cased here rather than relying on zera_value_to_jsonb's
 * pushJsonbValue(pstate, token, &v) path with a still-NULL pstate: that
 * exact combination isn't something this code depends on, since
 * JsonbValueToJsonb's documented raw-scalar path is the confirmed-safe
 * route instead. Peeking the one tag byte to decide is cheap.
 */
static Jsonb* zera_decode_to_jsonb(std::span<const uint8_t> data)
{
    if (data.size() < z::zera::HeaderSize) {
        throw z::DeserializationError("truncated ZERA header");
    }
    const z::zera::HeaderView header = z::zera::parse_header(data);
    if (header.magic != z::zera::Magic) {
        throw z::DeserializationError("invalid ZERA magic");
    }
    if (header.version != z::zera::Version) {
        throw z::DeserializationError("unsupported ZERA version");
    }
    if (header.flags != 1) {
        throw z::DeserializationError("invalid ZERA header flags");
    }
    if (header.env_size < 16 ||
        header.env_size > data.size() - z::zera::HeaderSize) {
        throw z::DeserializationError("invalid ZERA envelope size");
    }
    if (header.root_ofs > header.env_size - 16) {
        throw z::DeserializationError("ZERA root ValueRef is out of bounds");
    }
    const size_t envelope_end =
        z::zera::HeaderSize + static_cast<size_t>(header.env_size);
    if (header.arena_ofs < envelope_end || header.arena_ofs > data.size() ||
        header.arena_ofs % z::zera::ArenaBaseAlign != 0) {
        throw z::DeserializationError("invalid ZERA arena offset");
    }
    for (size_t i = envelope_end; i < header.arena_ofs; i++) {
        if (data[i] != 0) {
            throw z::DeserializationError("nonzero ZERA envelope padding");
        }
    }

    ZeraDecodeContext context{
        data.subspan(z::zera::HeaderSize, header.env_size),
        data.subspan(header.arena_ofs),
        {}};

    zera_require_span(
        context.envelope, header.root_ofs, 16, "ZERA root ValueRef is out of bounds");
    const auto root_tag = static_cast<z::zera::Tag>(context.envelope[header.root_ofs]);
    if (root_tag != z::zera::Tag::Array && root_tag != z::zera::Tag::Object &&
        root_tag != z::zera::Tag::TypedArray) {
        JsonbValue v;
        zera_scalar_to_jsonb_value(context, header.root_ofs, v);
        return JsonbValueToJsonb(&v);
    }

    JsonbParseState* pstate = nullptr;
    PgBlobArena blob_arena;
    JsonbValue* result = zera_value_to_jsonb(
        context, header.root_ofs, &pstate, WJB_VALUE, 0, blob_arena);
    return JsonbValueToJsonb(result);
}

/*
 * zera_to_jsonb - Validate and decode one ZERA v1 document to jsonb.
 */
extern "C" Datum
zera_to_jsonb(PG_FUNCTION_ARGS)
{
    bytea* input = PG_GETARG_BYTEA_PP(0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* result = zera_decode_to_jsonb(data);
        PG_FREE_IF_COPY(input, 0);
        PG_RETURN_JSONB_P(result);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid ZERA input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid ZERA input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode core for ion_to_jsonb/ion_populate_record(set): decodes
 * straight to a Jsonb* via reader_to_jsonb -- no JSON-text/lexer round
 * trip.
 *
 * Unlike msgpack/cbor/zera/flexbuffers -- which each encode exactly one
 * value per bytea and reject trailing bytes as corruption -- Ion's own wire
 * format legitimately allows a stream of multiple top-level values back to
 * back. IonDeserializer decodes the first one, matching standard Ion reader
 * semantics; bytes after it are not an error here.
 */
static Jsonb* ion_decode_to_jsonb(std::span<const uint8_t> data)
{
    z::Ion::Deserializer reader(data);
    return reader_to_jsonb(reader);
}

/*
 * ion_to_jsonb - Decode one Ion value (the first in the stream) to jsonb.
 */
extern "C" Datum
ion_to_jsonb(PG_FUNCTION_ARGS)
{
    bytea* input = PG_GETARG_BYTEA_PP(0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* result = ion_decode_to_jsonb(data);
        PG_FREE_IF_COPY(input, 0);
        PG_RETURN_JSONB_P(result);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid Ion input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid Ion input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode core for bson_to_jsonb/bson_populate_record: decodes
 * straight to a Jsonb* via reader_to_jsonb -- no JSON-text/lexer round
 * trip.
 *
 * A BSON document's first 4 bytes are its own little-endian total length,
 * so trailing-bytes detection is a direct read rather than a parse -- no
 * need to duplicate BsonDeserializer's own internal walk just to compute
 * how many bytes the root value consumed the way ion_decode_to_jsonb has
 * to.
 *
 * A document and a bare array are physically identical on the wire (only a
 * *parent* element's header records which one a value is, and the root has
 * no parent -- see BSON.md and the forward-declaration comment above), so
 * BsonDeserializer always decodes an unannotated root as a map, exactly
 * like jsoncons' own bson_parser. That's expected here, not a bug: this
 * extension only ever hands bson_decode_to_jsonb bytes that came from
 * row_to_bson/bson_from_jsonb/bson_build_object (always map-rooted) or an
 * external, spec-compliant BSON document (also always map-rooted, since a
 * standalone BSON document is defined to be a document, not a bare array).
 */
static void bson_check_no_trailing_bytes(std::span<const uint8_t> data)
{
    if (data.size() < 4) {
        throw z::DeserializationError("truncated BSON document");
    }
    const std::uint32_t declared_len =
        std::uint32_t(data[0]) | (std::uint32_t(data[1]) << 8) |
        (std::uint32_t(data[2]) << 16) | (std::uint32_t(data[3]) << 24);
    if (declared_len != data.size()) {
        throw z::DeserializationError("trailing bytes after BSON document");
    }
}

static Jsonb* bson_decode_to_jsonb(std::span<const uint8_t> data)
{
    bson_check_no_trailing_bytes(data);
    z::Bson::Deserializer reader(data);
    return reader_to_jsonb(reader);
}

/*
 * bson_to_jsonb - Decode one BSON document to jsonb.
 */
extern "C" Datum
bson_to_jsonb(PG_FUNCTION_ARGS)
{
    bytea* input = PG_GETARG_BYTEA_PP(0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* result = bson_decode_to_jsonb(data);
        PG_FREE_IF_COPY(input, 0);
        PG_RETURN_JSONB_P(result);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid BSON input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid BSON input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode core for beve_to_jsonb/beve_populate_record(set): decodes
 * straight to a Jsonb* via reader_to_jsonb -- no JSON-text/lexer round
 * trip.
 *
 * Unlike msgpack/cbor/zera/flexbuffers/BSON, this does NOT reject trailing
 * bytes after a complete top-level document (confirmed empirically: bytes
 * appended after a valid document are silently ignored, decoding the
 * document fine). glaze's lazy BEVE reader parses however much of the
 * buffer the declared structure needs and never checks that the buffer
 * ends there -- zerialize's beve.hpp wraps that reader as-is, and this
 * extension doesn't add a check on top of it. Same class of behavior as
 * Ion's multi-value-stream semantics, though the underlying reason differs
 * (Ion's is deliberate stream semantics; BEVE's is simply that nothing in
 * the reader looks at what's left in the buffer).
 */
static Jsonb* beve_decode_to_jsonb(std::span<const uint8_t> data)
{
    z::Beve::Deserializer reader(data);
    return reader_to_jsonb(reader);
}

/*
 * beve_to_jsonb - Decode one BEVE document to jsonb.
 */
extern "C" Datum
beve_to_jsonb(PG_FUNCTION_ARGS)
{
    bytea* input = PG_GETARG_BYTEA_PP(0);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* result = beve_decode_to_jsonb(data);
        PG_FREE_IF_COPY(input, 0);
        PG_RETURN_JSONB_P(result);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid BEVE input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid BEVE input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode-to-composite core for X_populate_record. Reuses each
 * protocol's own X_decode_to_jsonb() -- already validated/tested via
 * X_to_jsonb -- to get a Jsonb*, then walks that Jsonb tree directly into a
 * PostgreSQL composite Datum using the same CachedSchema/CachedColumn
 * metadata the encode side uses, mirroring jsonb_populate_record's
 * base-row-fallback and tag-decoding semantics.
 */
static Datum populate_composite_from_jsonb_container(
    JsonbContainer* container, Oid tupType, int32 tupTypmod, HeapTupleHeader base_rec);

struct JsonbTag {
    std::string_view tag;
    std::string_view payload;
    std::string_view encoding;
};

static bool jsonb_container_try_tag(JsonbContainer* container, JsonbTag* out)
{
    if (!JsonContainerIsArray(container) || JsonContainerIsScalar(container) ||
        JsonContainerSize(container) != 3) {
        return false;
    }
    JsonbValue* e0 = getIthJsonbValueFromContainer(container, 0);
    JsonbValue* e1 = getIthJsonbValueFromContainer(container, 1);
    JsonbValue* e2 = getIthJsonbValueFromContainer(container, 2);
    if (e0->type != jbvString || e1->type != jbvString || e2->type != jbvString) {
        return false;
    }
    out->tag = std::string_view(e0->val.string.val, e0->val.string.len);
    out->payload = std::string_view(e1->val.string.val, e1->val.string.len);
    out->encoding = std::string_view(e2->val.string.val, e2->val.string.len);
    return true;
}

/*
 * Reverses datum_bytea_span/datum_jsonb_span: both bytea and jsonb store a
 * raw byte payload directly after the varlena header, so one palloc+memcpy
 * reconstructs either from the decoded "~b" tag payload.
 */
static Datum jsonb_tagged_binary_to_datum(std::string_view base64_text)
{
    std::vector<std::byte> decoded = z::base64Decode(base64_text);
    bytea* result = static_cast<bytea*>(palloc(VARHDRSZ + decoded.size()));
    SET_VARSIZE(result, VARHDRSZ + decoded.size());
    if (!decoded.empty()) {
        memcpy(VARDATA(result), decoded.data(), decoded.size());
    }
    return PointerGetDatum(result);
}

/*
 * Converts one non-null JsonbValue to a scalar Datum for target_typid.
 * Tag detection is gated on target_typid so a coincidental 3-element JSON
 * array/object in a genuine array or object column is never misread as a
 * pg_zerialize tag.
 */
static Datum jsonb_value_to_scalar_datum(JsonbValue* jbv, Oid target_typid, int32 target_typmod)
{
    if (jbv->type == jbvBinary && (target_typid == BYTEAOID || target_typid == JSONBOID)) {
        JsonbTag tag;
        if (jsonb_container_try_tag(jbv->val.binary.data, &tag) &&
            tag.tag == "~b" && tag.encoding == "base64") {
            return jsonb_tagged_binary_to_datum(tag.payload);
        }
    }

    /*
     * Every write path (row_to_X, X_build_object/array, X_agg) encodes
     * date/timestamp/timestamptz as a raw PG-internal epoch integer, not
     * text (see datum_to_dynamic's Date/Timestamp/Timestamptz cases) -
     * reconstruct the Datum directly rather than routing "0" through
     * date_in/timestamp_in. A hand-built document with a text date for one
     * of these columns still works via the jbvString fallback below.
     */
    if (jbv->type == jbvNumeric &&
        (target_typid == DATEOID || target_typid == TIMESTAMPOID || target_typid == TIMESTAMPTZOID)) {
        int64 raw = DatumGetInt64(DirectFunctionCall1(numeric_int8, NumericGetDatum(jbv->val.numeric)));
        if (target_typid == DATEOID) {
            return DateADTGetDatum(static_cast<DateADT>(raw));
        }
        if (target_typid == TIMESTAMPOID) {
            return TimestampGetDatum(static_cast<Timestamp>(raw));
        }
        return TimestampTzGetDatum(static_cast<TimestampTz>(raw));
    }

    // palloc'd, not std::string: the type input function below raises an
    // error on bad input, and its longjmp would skip a std::string's
    // destructor (leaking the whole value on every failed call).
    char* text = nullptr;
    switch (jbv->type) {
        case jbvString:
            text = pnstrdup(jbv->val.string.val, jbv->val.string.len);
            break;
        case jbvNumeric:
            text = DatumGetCString(DirectFunctionCall1(numeric_out, NumericGetDatum(jbv->val.numeric)));
            break;
        case jbvBool:
            text = pstrdup(jbv->val.boolean ? "true" : "false");
            break;
        case jbvBinary: {
            JsonbTag tag;
            if (target_typid == NUMERICOID &&
                jsonb_container_try_tag(jbv->val.binary.data, &tag) &&
                tag.tag == "~n" && tag.encoding == "decimal") {
                text = pnstrdup(tag.payload.data(), tag.payload.size());
                break;
            }
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                     errmsg("cannot convert a JSON array or object to a scalar column")));
        }
        default:
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                     errmsg("cannot convert JSON value to scalar column")));
    }

    Oid typinput, typioparam;
    getTypeInputInfo(target_typid, &typinput, &typioparam);
    return OidInputFunctionCall(typinput, text, typioparam, target_typmod);
}

struct JsonbArrayBuild {
    pg_vector<Datum> values;
    pg_vector<uint8_t> nulls;
    pg_vector<int> dims;
};

/*
 * Recursively walks a (possibly nested) JSON array into flat row-major
 * values/nulls plus one dims[] entry per nesting depth, mirroring
 * array_level_to_dynamic in reverse. Validates that the array is
 * rectangular, matching construct_md_array's requirements.
 */
static void jsonb_array_dim_collect(
    JsonbContainer* container, int depth, const CachedColumn& col, JsonbArrayBuild& out)
{
    const int n = (int) JsonContainerSize(container);
    if ((int) out.dims.size() <= depth) {
        out.dims.push_back(n);
    } else if (out.dims[depth] != n) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                 errmsg("malformed array literal: subarrays have inconsistent sizes for column \"%s\"",
                        col.name.c_str())));
    }

    for (int i = 0; i < n; i++) {
        JsonbValue* elem = getIthJsonbValueFromContainer(container, i);
        if (elem->type == jbvNull) {
            out.values.push_back((Datum) 0);
            out.nulls.push_back(1);
            continue;
        }
        if (elem->type == jbvBinary && JsonContainerIsArray(elem->val.binary.data) &&
            !JsonContainerIsScalar(elem->val.binary.data)) {
            jsonb_array_dim_collect(elem->val.binary.data, depth + 1, col, out);
            continue;
        }
        if (elem->type == jbvBinary && JsonContainerIsObject(elem->val.binary.data)) {
            if (col.array_element_kind != ConverterKind::Composite) {
                ereport(ERROR,
                        (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                         errmsg("unexpected JSON object in array column \"%s\"", col.name.c_str())));
            }
            Datum d = populate_composite_from_jsonb_container(
                elem->val.binary.data, col.array_element_typid, -1, nullptr);
            out.values.push_back(d);
            out.nulls.push_back(0);
            continue;
        }
        out.values.push_back(jsonb_value_to_scalar_datum(elem, col.array_element_typid, -1));
        out.nulls.push_back(0);
    }
}

static HeapTuple populate_heaptuple_from_jsonb_container(
    JsonbContainer* container, Oid tupType, int32 tupTypmod, HeapTupleHeader base_rec)
{
    pgz_check_cancel();
    if (!JsonContainerIsObject(container)) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                 errmsg("cannot populate a composite value from a non-object JSON value")));
    }

    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);
    const int natts = schema.tupdesc->natts;

    // palloc'd, not new[]: the conversions below can raise PostgreSQL
    // errors, whose longjmp would skip a unique_ptr's destructor.
    pg_vector<Datum> values(natts);
    bool* nulls = static_cast<bool*>(palloc(sizeof(bool) * natts));

    if (base_rec != nullptr) {
        HeapTupleData tuple;
        tuple.t_len = HeapTupleHeaderGetDatumLength(base_rec);
        tuple.t_data = base_rec;
        heap_deform_tuple(&tuple, schema.tupdesc, values.data(), nulls);
    } else {
        for (int i = 0; i < natts; i++) {
            nulls[i] = true;
        }
    }

    for (const CachedColumn& col : schema.columns) {
        const int idx = col.attnum - 1;
        JsonbValue key_result;
        JsonbValue* found = getKeyJsonValueFromContainer(
            container, col.name.data(), (int) col.name.size(), &key_result);
        if (found == nullptr) {
            continue;
        }
        if (found->type == jbvNull) {
            values[idx] = (Datum) 0;
            nulls[idx] = true;
            continue;
        }

        Form_pg_attribute att = TupleDescAttr(schema.tupdesc, idx);

        if (col.kind == ConverterKind::Composite) {
            if (found->type != jbvBinary || !JsonContainerIsObject(found->val.binary.data)) {
                ereport(ERROR,
                        (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                         errmsg("expected a JSON object for composite column \"%s\"", col.name.c_str())));
            }
            values[idx] = populate_composite_from_jsonb_container(
                found->val.binary.data, col.typid, att->atttypmod, nullptr);
            nulls[idx] = false;
        } else if (col.kind == ConverterKind::Array) {
            if (found->type != jbvBinary || !JsonContainerIsArray(found->val.binary.data)) {
                ereport(ERROR,
                        (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                         errmsg("expected a JSON array for array column \"%s\"", col.name.c_str())));
            }
            JsonbArrayBuild build;
            jsonb_array_dim_collect(found->val.binary.data, 0, col, build);
            if (build.values.empty()) {
                values[idx] = PointerGetDatum(construct_empty_array(col.array_element_typid));
            } else {
                const int ndims = (int) build.dims.size();
                pg_vector<int> lbs(ndims, 1);
                bool* elem_nulls = static_cast<bool*>(
                    palloc_extended(sizeof(bool) * build.nulls.size(), MCXT_ALLOC_HUGE));
                for (size_t i = 0; i < build.nulls.size(); i++) {
                    elem_nulls[i] = build.nulls[i] != 0;
                }
                values[idx] = PointerGetDatum(construct_md_array(
                    build.values.data(), elem_nulls, ndims, build.dims.data(), lbs.data(),
                    col.array_element_typid, col.array_typlen, col.array_typbyval, col.array_typalign));
            }
            nulls[idx] = false;
        } else {
            values[idx] = jsonb_value_to_scalar_datum(found, att->atttypid, att->atttypmod);
            nulls[idx] = false;
        }
    }

    return heap_form_tuple(schema.tupdesc, values.data(), nulls);
}

static Datum populate_composite_from_jsonb_container(
    JsonbContainer* container, Oid tupType, int32 tupTypmod, HeapTupleHeader base_rec)
{
    HeapTuple result = populate_heaptuple_from_jsonb_container(container, tupType, tupTypmod, base_rec);
    return HeapTupleGetDatum(result);
}

/*
 * Resolves the target composite type/typmod and base row for an
 * X_populate_record(base anyelement, data bytea) call, following
 * jsonb_populate_record's own anyelement-polymorphism pattern.
 */
static void populate_record_resolve_target(
    FunctionCallInfo fcinfo, Oid* tupType, int32* tupTypmod, HeapTupleHeader* base_rec)
{
    if (!PG_ARGISNULL(0)) {
        *base_rec = PG_GETARG_HEAPTUPLEHEADER(0);
        *tupType = HeapTupleHeaderGetTypeId(*base_rec);
        *tupTypmod = HeapTupleHeaderGetTypMod(*base_rec);
        return;
    }

    *base_rec = nullptr;
    *tupType = get_fn_expr_argtype(fcinfo->flinfo, 0);
    *tupTypmod = -1;
    if (!OidIsValid(*tupType) || *tupType == RECORDOID) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("could not determine row type for result")));
    }
}

static Datum populate_record_null_data(Oid tupType, int32 tupTypmod, HeapTupleHeader base_rec)
{
    if (base_rec != nullptr) {
        return HeapTupleHeaderGetDatum(base_rec);
    }
    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);
    const int natts = schema.tupdesc->natts;
    std::unique_ptr<Datum[]> values(new Datum[natts]());
    std::unique_ptr<bool[]> nulls(new bool[natts]);
    for (int i = 0; i < natts; i++) {
        nulls[i] = true;
    }
    HeapTuple result = heap_form_tuple(schema.tupdesc, values.get(), nulls.get());
    return HeapTupleGetDatum(result);
}

/*
 * msgpack_populate_record - Decode a MessagePack document into a typed
 * composite, falling back to base's columns for keys the document omits.
 */
extern "C" Datum
msgpack_populate_record(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    if (PG_ARGISNULL(1)) {
        PG_RETURN_DATUM(populate_record_null_data(tupType, tupTypmod, base_rec));
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = msgpack_decode_to_jsonb(data);
        PG_RETURN_DATUM(populate_composite_from_jsonb_container(&jb->root, tupType, tupTypmod, base_rec));
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid MessagePack input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid MessagePack input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * cbor_populate_record - Decode a CBOR document into a typed composite,
 * falling back to base's columns for keys the document omits.
 */
extern "C" Datum
cbor_populate_record(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    if (PG_ARGISNULL(1)) {
        PG_RETURN_DATUM(populate_record_null_data(tupType, tupTypmod, base_rec));
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = cbor_decode_to_jsonb(data);
        PG_RETURN_DATUM(populate_composite_from_jsonb_container(&jb->root, tupType, tupTypmod, base_rec));
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid CBOR input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid CBOR input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * ion_populate_record - Decode an Ion document into a typed composite,
 * falling back to base's columns for keys the document omits.
 */
extern "C" Datum
ion_populate_record(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    if (PG_ARGISNULL(1)) {
        PG_RETURN_DATUM(populate_record_null_data(tupType, tupTypmod, base_rec));
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = ion_decode_to_jsonb(data);
        PG_RETURN_DATUM(populate_composite_from_jsonb_container(&jb->root, tupType, tupTypmod, base_rec));
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid Ion input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid Ion input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * bson_populate_record - Decode a BSON document into a typed composite,
 * falling back to base's columns for keys the document omits.
 */
extern "C" Datum
bson_populate_record(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    if (PG_ARGISNULL(1)) {
        PG_RETURN_DATUM(populate_record_null_data(tupType, tupTypmod, base_rec));
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = bson_decode_to_jsonb(data);
        PG_RETURN_DATUM(populate_composite_from_jsonb_container(&jb->root, tupType, tupTypmod, base_rec));
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid BSON input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid BSON input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * beve_populate_record - Decode a BEVE document into a typed composite,
 * falling back to base's columns for keys the document omits.
 */
extern "C" Datum
beve_populate_record(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    if (PG_ARGISNULL(1)) {
        PG_RETURN_DATUM(populate_record_null_data(tupType, tupTypmod, base_rec));
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = beve_decode_to_jsonb(data);
        PG_RETURN_DATUM(populate_composite_from_jsonb_container(&jb->root, tupType, tupTypmod, base_rec));
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid BEVE input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid BEVE input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * zera_populate_record - Decode a ZERA document into a typed composite,
 * falling back to base's columns for keys the document omits.
 */
extern "C" Datum
zera_populate_record(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    if (PG_ARGISNULL(1)) {
        PG_RETURN_DATUM(populate_record_null_data(tupType, tupTypmod, base_rec));
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = zera_decode_to_jsonb(data);
        PG_RETURN_DATUM(populate_composite_from_jsonb_container(&jb->root, tupType, tupTypmod, base_rec));
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid ZERA input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid ZERA input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * flexbuffers_populate_record - Decode a FlexBuffer document into a typed
 * composite, falling back to base's columns for keys the document omits.
 */
extern "C" Datum
flexbuffers_populate_record(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    if (PG_ARGISNULL(1)) {
        PG_RETURN_DATUM(populate_record_null_data(tupType, tupTypmod, base_rec));
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));

    try {
        Jsonb* jb = flex_decode_to_jsonb(bytes, length);
        PG_RETURN_DATUM(populate_composite_from_jsonb_container(&jb->root, tupType, tupTypmod, base_rec));
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid FlexBuffer input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid FlexBuffer input"),
                 errdetail("unknown decoding error")));
    }

    PG_RETURN_NULL();
}

/*
 * Shared decode-to-SETOF core for X_populate_recordset. Mirrors
 * jsonb_populate_recordset: the document's root must be a JSON array of
 * objects, each decoded via populate_heaptuple_from_jsonb_container with
 * the same base row/type resolved once for the whole call.
 */
static Tuplestorestate* populate_recordset_begin(FunctionCallInfo fcinfo, Oid tupType, int32 tupTypmod)
{
    ReturnSetInfo* rsinfo = (ReturnSetInfo*) fcinfo->resultinfo;
    if (rsinfo == nullptr || !IsA(rsinfo, ReturnSetInfo)) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("set-valued function called in context that cannot accept a set")));
    }
    if (!(rsinfo->allowedModes & SFRM_Materialize)) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("materialize mode required, but it is not allowed in this context")));
    }

    const CachedSchema& schema = get_cached_schema(tupType, tupTypmod);

    MemoryContext oldcontext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
    Tuplestorestate* tupstore = tuplestore_begin_heap(false, false, work_mem);
    rsinfo->returnMode = SFRM_Materialize;
    rsinfo->setResult = tupstore;
    rsinfo->setDesc = CreateTupleDescCopy(schema.tupdesc);
    MemoryContextSwitchTo(oldcontext);

    return tupstore;
}

static void populate_recordset_from_jsonb_container(
    Tuplestorestate* tupstore, Oid tupType, int32 tupTypmod, HeapTupleHeader base_rec, JsonbContainer* root)
{
    if (!JsonContainerIsArray(root) || JsonContainerIsScalar(root)) {
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                 errmsg("cannot populate a recordset from a non-array JSON value")));
    }

    const int n = (int) JsonContainerSize(root);
    for (int i = 0; i < n; i++) {
        JsonbValue* elem = getIthJsonbValueFromContainer(root, i);
        if (elem->type != jbvBinary || !JsonContainerIsObject(elem->val.binary.data)) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
                     errmsg("recordset element %d is not a JSON object", i + 1)));
        }
        HeapTuple tuple = populate_heaptuple_from_jsonb_container(
            elem->val.binary.data, tupType, tupTypmod, base_rec);
        tuplestore_puttuple(tupstore, tuple);
        heap_freetuple(tuple);
    }
}

/*
 * msgpack_populate_recordset - Decode a MessagePack array of documents into
 * a set of typed composites, using base for columns each document omits.
 */
extern "C" Datum
msgpack_populate_recordset(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    Tuplestorestate* tupstore = populate_recordset_begin(fcinfo, tupType, tupTypmod);

    if (PG_ARGISNULL(1)) {
        return (Datum) 0;
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = msgpack_decode_to_jsonb(data);
        populate_recordset_from_jsonb_container(tupstore, tupType, tupTypmod, base_rec, &jb->root);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid MessagePack input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid MessagePack input"),
                 errdetail("unknown decoding error")));
    }

    return (Datum) 0;
}

/*
 * cbor_populate_recordset - Decode a CBOR array of documents into a set of
 * typed composites, using base for columns each document omits.
 */
extern "C" Datum
cbor_populate_recordset(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    Tuplestorestate* tupstore = populate_recordset_begin(fcinfo, tupType, tupTypmod);

    if (PG_ARGISNULL(1)) {
        return (Datum) 0;
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = cbor_decode_to_jsonb(data);
        populate_recordset_from_jsonb_container(tupstore, tupType, tupTypmod, base_rec, &jb->root);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid CBOR input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid CBOR input"),
                 errdetail("unknown decoding error")));
    }

    return (Datum) 0;
}

/*
 * ion_populate_recordset - Decode an Ion array of documents into a set of
 * typed composites, using base for columns each document omits.
 *
 * No bson_populate_recordset: it would require decoding a bare-array-root
 * BSON document, which bson_decode_to_jsonb cannot distinguish from a
 * document (see BSON.md and the forward-declaration comment above).
 */
extern "C" Datum
ion_populate_recordset(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    Tuplestorestate* tupstore = populate_recordset_begin(fcinfo, tupType, tupTypmod);

    if (PG_ARGISNULL(1)) {
        return (Datum) 0;
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = ion_decode_to_jsonb(data);
        populate_recordset_from_jsonb_container(tupstore, tupType, tupTypmod, base_rec, &jb->root);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid Ion input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid Ion input"),
                 errdetail("unknown decoding error")));
    }

    return (Datum) 0;
}

/*
 * beve_populate_recordset - Decode a BEVE array of documents into a set of
 * typed composites, using base for columns each document omits.
 */
extern "C" Datum
beve_populate_recordset(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    Tuplestorestate* tupstore = populate_recordset_begin(fcinfo, tupType, tupTypmod);

    if (PG_ARGISNULL(1)) {
        return (Datum) 0;
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = beve_decode_to_jsonb(data);
        populate_recordset_from_jsonb_container(tupstore, tupType, tupTypmod, base_rec, &jb->root);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid BEVE input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid BEVE input"),
                 errdetail("unknown decoding error")));
    }

    return (Datum) 0;
}

/*
 * zera_populate_recordset - Decode a ZERA array of documents into a set of
 * typed composites, using base for columns each document omits.
 */
extern "C" Datum
zera_populate_recordset(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    Tuplestorestate* tupstore = populate_recordset_begin(fcinfo, tupType, tupTypmod);

    if (PG_ARGISNULL(1)) {
        return (Datum) 0;
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));
    std::span<const uint8_t> data(bytes, length);

    try {
        Jsonb* jb = zera_decode_to_jsonb(data);
        populate_recordset_from_jsonb_container(tupstore, tupType, tupTypmod, base_rec, &jb->root);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid ZERA input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid ZERA input"),
                 errdetail("unknown decoding error")));
    }

    return (Datum) 0;
}

/*
 * flexbuffers_populate_recordset - Decode a FlexBuffer array of documents
 * into a set of typed composites, using base for columns each document omits.
 */
extern "C" Datum
flexbuffers_populate_recordset(PG_FUNCTION_ARGS)
{
    Oid tupType;
    int32 tupTypmod;
    HeapTupleHeader base_rec;
    populate_record_resolve_target(fcinfo, &tupType, &tupTypmod, &base_rec);

    Tuplestorestate* tupstore = populate_recordset_begin(fcinfo, tupType, tupTypmod);

    if (PG_ARGISNULL(1)) {
        return (Datum) 0;
    }

    bytea* input = PG_GETARG_BYTEA_PP(1);
    const auto* bytes = reinterpret_cast<const uint8_t*>(VARDATA_ANY(input));
    const size_t length = static_cast<size_t>(VARSIZE_ANY_EXHDR(input));

    try {
        Jsonb* jb = flex_decode_to_jsonb(bytes, length);
        populate_recordset_from_jsonb_container(tupstore, tupType, tupTypmod, base_rec, &jb->root);
    } catch (const std::exception& ex) {
        pgz_catch(ex.what());
    } catch (...) {
        pgz_catch(nullptr);
    }
    if (pgz_caught()) {
        if (pgz_caught_what() != nullptr) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                     errmsg("invalid FlexBuffer input"),
                     errdetail("%s", pgz_caught_what())));
        }
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_BINARY_REPRESENTATION),
                 errmsg("invalid FlexBuffer input"),
                 errdetail("unknown decoding error")));
    }

    return (Datum) 0;
}

/*
 * msgpack_build_object - Build a MessagePack object from variadic key/value args.
 * Mirrors json_build_object semantics at SQL layer.
 */
extern "C" Datum
msgpack_build_object(PG_FUNCTION_ARGS)
{
    return pgz_guarded("msgpack_build_object", [&]() -> Datum {
        const int nargs = PG_NARGS();
        if ((nargs % 2) != 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("msgpack_build_object requires an even number of arguments")));
        }

        z::dyn::Value::Map entries;
        entries.reserve(static_cast<size_t>(nargs / 2));

        for (int i = 0; i < nargs; i += 2) {
            if (PG_ARGISNULL(i)) {
                ereport(ERROR,
                        (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                         errmsg("msgpack_build_object key must not be null")));
            }

            Oid key_typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(key_typid)) {
                key_typid = TEXTOID;
            }
            std::string key = datum_to_string_output(PG_GETARG_DATUM(i), key_typid);

            Oid val_typid = get_fn_expr_argtype(fcinfo->flinfo, i + 1);
            if (!OidIsValid(val_typid)) {
                val_typid = TEXTOID;
            }
            Datum val = (i + 1 < nargs && !PG_ARGISNULL(i + 1)) ? PG_GETARG_DATUM(i + 1) : (Datum) 0;
            entries.emplace_back(std::move(key), datum_to_dynamic(val, val_typid, PG_ARGISNULL(i + 1)));
        }

        bytea* result = dynamic_to_msgpack_binary(z::dyn::Value::map(std::move(entries)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * msgpack_build_array - Build a MessagePack array from variadic arguments.
 * Mirrors json_build_array semantics at SQL layer.
 */
extern "C" Datum
msgpack_build_array(PG_FUNCTION_ARGS)
{
    return pgz_guarded("msgpack_build_array", [&]() -> Datum {
        const int nargs = PG_NARGS();
        z::dyn::Value::Array arr;
        arr.reserve(static_cast<size_t>(nargs));

        for (int i = 0; i < nargs; i++) {
            Oid typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(typid)) {
                typid = TEXTOID;
            }
            Datum val = (!PG_ARGISNULL(i)) ? PG_GETARG_DATUM(i) : (Datum) 0;
            arr.push_back(datum_to_dynamic(val, typid, PG_ARGISNULL(i)));
        }

        bytea* result = dynamic_to_msgpack_binary(z::dyn::Value::array(std::move(arr)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * msgpack_agg_final - Finalize jsonb_agg state and convert to MessagePack.
 */
extern "C" Datum
msgpack_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("msgpack_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_msgpack_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * msgpack_object_agg_final - Finalize jsonb_object_agg state and convert.
 */
extern "C" Datum
msgpack_object_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("msgpack_object_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_object_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_msgpack_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * CBOR builder API - mirrors the msgpack_* builder family above.
 */

/*
 * cbor_from_jsonb - Convert nested jsonb to nested CBOR.
 */
extern "C" Datum
cbor_from_jsonb(PG_FUNCTION_ARGS)
{
    return pgz_guarded("cbor_from_jsonb", [&]() -> Datum {
        Jsonb* jb = PG_GETARG_JSONB_P(0);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::CBOR>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * cbor_build_object - Build a CBOR object from variadic key/value args.
 * Mirrors json_build_object semantics at SQL layer.
 */
extern "C" Datum
cbor_build_object(PG_FUNCTION_ARGS)
{
    return pgz_guarded("cbor_build_object", [&]() -> Datum {
        const int nargs = PG_NARGS();
        if ((nargs % 2) != 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("cbor_build_object requires an even number of arguments")));
        }

        z::dyn::Value::Map entries;
        entries.reserve(static_cast<size_t>(nargs / 2));

        for (int i = 0; i < nargs; i += 2) {
            if (PG_ARGISNULL(i)) {
                ereport(ERROR,
                        (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                         errmsg("cbor_build_object key must not be null")));
            }

            Oid key_typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(key_typid)) {
                key_typid = TEXTOID;
            }
            std::string key = datum_to_string_output(PG_GETARG_DATUM(i), key_typid);

            Oid val_typid = get_fn_expr_argtype(fcinfo->flinfo, i + 1);
            if (!OidIsValid(val_typid)) {
                val_typid = TEXTOID;
            }
            Datum val = (i + 1 < nargs && !PG_ARGISNULL(i + 1)) ? PG_GETARG_DATUM(i + 1) : (Datum) 0;
            entries.emplace_back(std::move(key), datum_to_dynamic(val, val_typid, PG_ARGISNULL(i + 1)));
        }

        bytea* result = dynamic_to_binary<z::CBOR>(z::dyn::Value::map(std::move(entries)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * cbor_build_array - Build a CBOR array from variadic arguments.
 * Mirrors json_build_array semantics at SQL layer.
 */
extern "C" Datum
cbor_build_array(PG_FUNCTION_ARGS)
{
    return pgz_guarded("cbor_build_array", [&]() -> Datum {
        const int nargs = PG_NARGS();
        z::dyn::Value::Array arr;
        arr.reserve(static_cast<size_t>(nargs));

        for (int i = 0; i < nargs; i++) {
            Oid typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(typid)) {
                typid = TEXTOID;
            }
            Datum val = (!PG_ARGISNULL(i)) ? PG_GETARG_DATUM(i) : (Datum) 0;
            arr.push_back(datum_to_dynamic(val, typid, PG_ARGISNULL(i)));
        }

        bytea* result = dynamic_to_binary<z::CBOR>(z::dyn::Value::array(std::move(arr)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * cbor_agg_final - Finalize jsonb_agg state and convert to CBOR.
 */
extern "C" Datum
cbor_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("cbor_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::CBOR>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * cbor_object_agg_final - Finalize jsonb_object_agg state and convert.
 */
extern "C" Datum
cbor_object_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("cbor_object_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_object_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::CBOR>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * Ion builder API - mirrors the msgpack_* builder family above.
 */

/*
 * ion_from_jsonb - Convert nested jsonb to nested Ion.
 */
extern "C" Datum
ion_from_jsonb(PG_FUNCTION_ARGS)
{
    return pgz_guarded("ion_from_jsonb", [&]() -> Datum {
        Jsonb* jb = PG_GETARG_JSONB_P(0);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_ion_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * ion_build_object - Build an Ion struct from variadic key/value args.
 * Mirrors json_build_object semantics at SQL layer.
 */
extern "C" Datum
ion_build_object(PG_FUNCTION_ARGS)
{
    return pgz_guarded("ion_build_object", [&]() -> Datum {
        const int nargs = PG_NARGS();
        if ((nargs % 2) != 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("ion_build_object requires an even number of arguments")));
        }

        z::dyn::Value::Map entries;
        entries.reserve(static_cast<size_t>(nargs / 2));

        for (int i = 0; i < nargs; i += 2) {
            if (PG_ARGISNULL(i)) {
                ereport(ERROR,
                        (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                         errmsg("ion_build_object key must not be null")));
            }

            Oid key_typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(key_typid)) {
                key_typid = TEXTOID;
            }
            std::string key = datum_to_string_output(PG_GETARG_DATUM(i), key_typid);

            Oid val_typid = get_fn_expr_argtype(fcinfo->flinfo, i + 1);
            if (!OidIsValid(val_typid)) {
                val_typid = TEXTOID;
            }
            Datum val = (i + 1 < nargs && !PG_ARGISNULL(i + 1)) ? PG_GETARG_DATUM(i + 1) : (Datum) 0;
            entries.emplace_back(std::move(key), datum_to_dynamic(val, val_typid, PG_ARGISNULL(i + 1)));
        }

        bytea* result = dynamic_to_ion_binary(z::dyn::Value::map(std::move(entries)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * ion_build_array - Build an Ion list from variadic arguments.
 * Mirrors json_build_array semantics at SQL layer.
 */
extern "C" Datum
ion_build_array(PG_FUNCTION_ARGS)
{
    return pgz_guarded("ion_build_array", [&]() -> Datum {
        const int nargs = PG_NARGS();
        z::dyn::Value::Array arr;
        arr.reserve(static_cast<size_t>(nargs));

        for (int i = 0; i < nargs; i++) {
            Oid typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(typid)) {
                typid = TEXTOID;
            }
            Datum val = (!PG_ARGISNULL(i)) ? PG_GETARG_DATUM(i) : (Datum) 0;
            arr.push_back(datum_to_dynamic(val, typid, PG_ARGISNULL(i)));
        }

        bytea* result = dynamic_to_ion_binary(z::dyn::Value::array(std::move(arr)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * ion_agg_final - Finalize jsonb_agg state and convert to Ion.
 */
extern "C" Datum
ion_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("ion_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_ion_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * ion_object_agg_final - Finalize jsonb_object_agg state and convert.
 */
extern "C" Datum
ion_object_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("ion_object_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_object_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_ion_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * BSON builder API - a reduced subset of the msgpack_* builder family
 * above. No bson_build_array and no bson_agg: both would only ever produce
 * a bare-array-root BSON document, which cannot be told apart from a
 * document on read (see BSON.md and the forward-declaration comment
 * above). bson_object_agg is unaffected -- jsonb_object_agg_finalfn always
 * produces a JSON object, so its BSON encoding is always map-rooted.
 */

/*
 * bson_from_jsonb - Convert nested jsonb to a BSON document.
 *
 * A jsonb array or scalar argument will still encode (zerialize's BSON
 * writer accepts any z::dyn::Value), but decoding the result back via
 * bson_to_jsonb will not reproduce an array (see above), and a bare scalar
 * has no BSON encoding at all -- the writer throws, surfaced here as a
 * normal serialization-failure ERROR via dynamic_to_binary<z::Bson>'s own
 * try/catch.
 */
extern "C" Datum
bson_from_jsonb(PG_FUNCTION_ARGS)
{
    return pgz_guarded("bson_from_jsonb", [&]() -> Datum {
        Jsonb* jb = PG_GETARG_JSONB_P(0);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_bson_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * bson_build_object - Build a BSON document from variadic key/value args.
 * Mirrors json_build_object semantics at SQL layer.
 */
extern "C" Datum
bson_build_object(PG_FUNCTION_ARGS)
{
    return pgz_guarded("bson_build_object", [&]() -> Datum {
        const int nargs = PG_NARGS();
        if ((nargs % 2) != 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("bson_build_object requires an even number of arguments")));
        }

        z::dyn::Value::Map entries;
        entries.reserve(static_cast<size_t>(nargs / 2));

        for (int i = 0; i < nargs; i += 2) {
            if (PG_ARGISNULL(i)) {
                ereport(ERROR,
                        (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                         errmsg("bson_build_object key must not be null")));
            }

            Oid key_typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(key_typid)) {
                key_typid = TEXTOID;
            }
            std::string key = datum_to_string_output(PG_GETARG_DATUM(i), key_typid);

            Oid val_typid = get_fn_expr_argtype(fcinfo->flinfo, i + 1);
            if (!OidIsValid(val_typid)) {
                val_typid = TEXTOID;
            }
            Datum val = (i + 1 < nargs && !PG_ARGISNULL(i + 1)) ? PG_GETARG_DATUM(i + 1) : (Datum) 0;
            entries.emplace_back(std::move(key), datum_to_dynamic(val, val_typid, PG_ARGISNULL(i + 1)));
        }

        bytea* result = dynamic_to_bson_binary(z::dyn::Value::map(std::move(entries)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * bson_object_agg_final - Finalize jsonb_object_agg state and convert.
 */
extern "C" Datum
bson_object_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("bson_object_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_object_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_bson_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * BEVE builder API - mirrors the msgpack_* builder family above.
 */

/*
 * beve_from_jsonb - Convert nested jsonb to nested BEVE.
 */
extern "C" Datum
beve_from_jsonb(PG_FUNCTION_ARGS)
{
    return pgz_guarded("beve_from_jsonb", [&]() -> Datum {
        Jsonb* jb = PG_GETARG_JSONB_P(0);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_beve_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * beve_build_object - Build a BEVE object from variadic key/value args.
 * Mirrors json_build_object semantics at SQL layer.
 */
extern "C" Datum
beve_build_object(PG_FUNCTION_ARGS)
{
    return pgz_guarded("beve_build_object", [&]() -> Datum {
        const int nargs = PG_NARGS();
        if ((nargs % 2) != 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("beve_build_object requires an even number of arguments")));
        }

        z::dyn::Value::Map entries;
        entries.reserve(static_cast<size_t>(nargs / 2));

        for (int i = 0; i < nargs; i += 2) {
            if (PG_ARGISNULL(i)) {
                ereport(ERROR,
                        (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                         errmsg("beve_build_object key must not be null")));
            }

            Oid key_typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(key_typid)) {
                key_typid = TEXTOID;
            }
            std::string key = datum_to_string_output(PG_GETARG_DATUM(i), key_typid);

            Oid val_typid = get_fn_expr_argtype(fcinfo->flinfo, i + 1);
            if (!OidIsValid(val_typid)) {
                val_typid = TEXTOID;
            }
            Datum val = (i + 1 < nargs && !PG_ARGISNULL(i + 1)) ? PG_GETARG_DATUM(i + 1) : (Datum) 0;
            entries.emplace_back(std::move(key), datum_to_dynamic(val, val_typid, PG_ARGISNULL(i + 1)));
        }

        bytea* result = dynamic_to_beve_binary(z::dyn::Value::map(std::move(entries)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * beve_build_array - Build a BEVE array from variadic arguments.
 * Mirrors json_build_array semantics at SQL layer.
 */
extern "C" Datum
beve_build_array(PG_FUNCTION_ARGS)
{
    return pgz_guarded("beve_build_array", [&]() -> Datum {
        const int nargs = PG_NARGS();
        z::dyn::Value::Array arr;
        arr.reserve(static_cast<size_t>(nargs));

        for (int i = 0; i < nargs; i++) {
            Oid typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(typid)) {
                typid = TEXTOID;
            }
            Datum val = (!PG_ARGISNULL(i)) ? PG_GETARG_DATUM(i) : (Datum) 0;
            arr.push_back(datum_to_dynamic(val, typid, PG_ARGISNULL(i)));
        }

        bytea* result = dynamic_to_beve_binary(z::dyn::Value::array(std::move(arr)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * beve_agg_final - Finalize jsonb_agg state and convert to BEVE.
 */
extern "C" Datum
beve_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("beve_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_beve_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * beve_object_agg_final - Finalize jsonb_object_agg state and convert.
 */
extern "C" Datum
beve_object_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("beve_object_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_object_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_beve_binary(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * ZERA builder API - mirrors the msgpack_* builder family above.
 */

/*
 * zera_from_jsonb - Convert nested jsonb to nested ZERA.
 */
extern "C" Datum
zera_from_jsonb(PG_FUNCTION_ARGS)
{
    return pgz_guarded("zera_from_jsonb", [&]() -> Datum {
        Jsonb* jb = PG_GETARG_JSONB_P(0);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::Zera>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * zera_build_object - Build a ZERA object from variadic key/value args.
 * Mirrors json_build_object semantics at SQL layer.
 */
extern "C" Datum
zera_build_object(PG_FUNCTION_ARGS)
{
    return pgz_guarded("zera_build_object", [&]() -> Datum {
        const int nargs = PG_NARGS();
        if ((nargs % 2) != 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("zera_build_object requires an even number of arguments")));
        }

        z::dyn::Value::Map entries;
        entries.reserve(static_cast<size_t>(nargs / 2));

        for (int i = 0; i < nargs; i += 2) {
            if (PG_ARGISNULL(i)) {
                ereport(ERROR,
                        (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                         errmsg("zera_build_object key must not be null")));
            }

            Oid key_typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(key_typid)) {
                key_typid = TEXTOID;
            }
            std::string key = datum_to_string_output(PG_GETARG_DATUM(i), key_typid);

            Oid val_typid = get_fn_expr_argtype(fcinfo->flinfo, i + 1);
            if (!OidIsValid(val_typid)) {
                val_typid = TEXTOID;
            }
            Datum val = (i + 1 < nargs && !PG_ARGISNULL(i + 1)) ? PG_GETARG_DATUM(i + 1) : (Datum) 0;
            entries.emplace_back(std::move(key), datum_to_dynamic(val, val_typid, PG_ARGISNULL(i + 1)));
        }

        bytea* result = dynamic_to_binary<z::Zera>(z::dyn::Value::map(std::move(entries)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * zera_build_array - Build a ZERA array from variadic arguments.
 * Mirrors json_build_array semantics at SQL layer.
 */
extern "C" Datum
zera_build_array(PG_FUNCTION_ARGS)
{
    return pgz_guarded("zera_build_array", [&]() -> Datum {
        const int nargs = PG_NARGS();
        z::dyn::Value::Array arr;
        arr.reserve(static_cast<size_t>(nargs));

        for (int i = 0; i < nargs; i++) {
            Oid typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(typid)) {
                typid = TEXTOID;
            }
            Datum val = (!PG_ARGISNULL(i)) ? PG_GETARG_DATUM(i) : (Datum) 0;
            arr.push_back(datum_to_dynamic(val, typid, PG_ARGISNULL(i)));
        }

        bytea* result = dynamic_to_binary<z::Zera>(z::dyn::Value::array(std::move(arr)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * zera_agg_final - Finalize jsonb_agg state and convert to ZERA.
 */
extern "C" Datum
zera_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("zera_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::Zera>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * zera_object_agg_final - Finalize jsonb_object_agg state and convert.
 */
extern "C" Datum
zera_object_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("zera_object_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_object_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::Zera>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * FlexBuffers builder API - mirrors the msgpack_* builder family above.
 */

/*
 * flexbuffers_from_jsonb - Convert nested jsonb to nested FlexBuffers.
 */
extern "C" Datum
flexbuffers_from_jsonb(PG_FUNCTION_ARGS)
{
    return pgz_guarded("flexbuffers_from_jsonb", [&]() -> Datum {
        Jsonb* jb = PG_GETARG_JSONB_P(0);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::Flex>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * flexbuffers_build_object - Build a FlexBuffers object from variadic key/value args.
 * Mirrors json_build_object semantics at SQL layer.
 */
extern "C" Datum
flexbuffers_build_object(PG_FUNCTION_ARGS)
{
    return pgz_guarded("flexbuffers_build_object", [&]() -> Datum {
        const int nargs = PG_NARGS();
        if ((nargs % 2) != 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("flexbuffers_build_object requires an even number of arguments")));
        }

        z::dyn::Value::Map entries;
        entries.reserve(static_cast<size_t>(nargs / 2));

        for (int i = 0; i < nargs; i += 2) {
            if (PG_ARGISNULL(i)) {
                ereport(ERROR,
                        (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                         errmsg("flexbuffers_build_object key must not be null")));
            }

            Oid key_typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(key_typid)) {
                key_typid = TEXTOID;
            }
            std::string key = datum_to_string_output(PG_GETARG_DATUM(i), key_typid);

            Oid val_typid = get_fn_expr_argtype(fcinfo->flinfo, i + 1);
            if (!OidIsValid(val_typid)) {
                val_typid = TEXTOID;
            }
            Datum val = (i + 1 < nargs && !PG_ARGISNULL(i + 1)) ? PG_GETARG_DATUM(i + 1) : (Datum) 0;
            entries.emplace_back(std::move(key), datum_to_dynamic(val, val_typid, PG_ARGISNULL(i + 1)));
        }

        bytea* result = dynamic_to_binary<z::Flex>(z::dyn::Value::map(std::move(entries)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * flexbuffers_build_array - Build a FlexBuffers array from variadic arguments.
 * Mirrors json_build_array semantics at SQL layer.
 */
extern "C" Datum
flexbuffers_build_array(PG_FUNCTION_ARGS)
{
    return pgz_guarded("flexbuffers_build_array", [&]() -> Datum {
        const int nargs = PG_NARGS();
        z::dyn::Value::Array arr;
        arr.reserve(static_cast<size_t>(nargs));

        for (int i = 0; i < nargs; i++) {
            Oid typid = get_fn_expr_argtype(fcinfo->flinfo, i);
            if (!OidIsValid(typid)) {
                typid = TEXTOID;
            }
            Datum val = (!PG_ARGISNULL(i)) ? PG_GETARG_DATUM(i) : (Datum) 0;
            arr.push_back(datum_to_dynamic(val, typid, PG_ARGISNULL(i)));
        }

        bytea* result = dynamic_to_binary<z::Flex>(z::dyn::Value::array(std::move(arr)));
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * flexbuffers_agg_final - Finalize jsonb_agg state and convert to FlexBuffers.
 */
extern "C" Datum
flexbuffers_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("flexbuffers_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::Flex>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * flexbuffers_object_agg_final - Finalize jsonb_object_agg state and convert.
 */
extern "C" Datum
flexbuffers_object_agg_final(PG_FUNCTION_ARGS)
{
    return pgz_guarded("flexbuffers_object_agg_final", [&]() -> Datum {
        if (PG_ARGISNULL(0)) {
            PG_RETURN_NULL();
        }
        Datum agg = DirectFunctionCall1(jsonb_object_agg_finalfn, PG_GETARG_DATUM(0));
        if (DatumGetPointer(agg) == nullptr) {
            PG_RETURN_NULL();
        }
        Jsonb* jb = DatumGetJsonbP(agg);
        z::dyn::Value v = jsonb_to_dynamic(jb);
        bytea* result = dynamic_to_binary<z::Flex>(v);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * row_to_cbor - Convert PostgreSQL record to CBOR binary format
 */
extern "C" Datum
row_to_cbor(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    // Get the record argument
    rec = PG_GETARG_HEAPTUPLEHEADER(0);

    // Convert to CBOR
    result = tuple_to_binary<z::CBOR>(rec);

    PG_RETURN_BYTEA_P(result);
}

/*
 * row_to_zera - Convert PostgreSQL record to ZERA binary format
 */
extern "C" Datum
row_to_zera(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    // Get the record argument
    rec = PG_GETARG_HEAPTUPLEHEADER(0);

    // Convert to ZERA
    result = tuple_to_binary<z::Zera>(rec);

    PG_RETURN_BYTEA_P(result);
}

/*
 * row_to_ion - Convert PostgreSQL record to Ion binary format
 */
extern "C" Datum
row_to_ion(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    rec = PG_GETARG_HEAPTUPLEHEADER(0);
    result = tuple_to_binary<z::Ion>(rec);

    PG_RETURN_BYTEA_P(result);
}

/*
 * row_to_bson - Convert PostgreSQL record to a BSON document
 */
extern "C" Datum
row_to_bson(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    rec = PG_GETARG_HEAPTUPLEHEADER(0);
    result = tuple_to_binary<z::Bson>(rec);

    PG_RETURN_BYTEA_P(result);
}

/*
 * row_to_beve - Convert PostgreSQL record to BEVE binary format
 */
extern "C" Datum
row_to_beve(PG_FUNCTION_ARGS)
{
    HeapTupleHeader rec;
    bytea* result;

    rec = PG_GETARG_HEAPTUPLEHEADER(0);
    result = tuple_to_binary<z::Beve>(rec);

    PG_RETURN_BYTEA_P(result);
}

/*
 * Batch processing functions (multiple records at once)
 */

/*
 * rows_to_flexbuffers - Convert array of PostgreSQL records to FlexBuffers binary format
 */
extern "C" Datum
rows_to_flexbuffers(PG_FUNCTION_ARGS)
{
    return pgz_guarded("rows_to_flexbuffers", [&]() -> Datum {
        ArrayType* arr;
        bytea* result;

        // Get the array argument
        arr = PG_GETARG_ARRAYTYPE_P(0);

        // Convert to FlexBuffers array
        result = array_to_binary<z::Flex>(arr);

        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * rows_to_msgpack - Convert array of PostgreSQL records to MessagePack binary format
 */
extern "C" Datum
rows_to_msgpack(PG_FUNCTION_ARGS)
{
    return pgz_guarded("rows_to_msgpack", [&]() -> Datum {
        ArrayType* arr;
        bytea* result;

        // Get the array argument
        arr = PG_GETARG_ARRAYTYPE_P(0);

        // Convert to MessagePack array
        result = array_to_binary<z::MsgPack>(arr);

        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * rows_to_msgpack_slow - Convert array of records via generic dynamic path
 * Useful for parity/correctness testing against fast path.
 */
extern "C" Datum
rows_to_msgpack_slow(PG_FUNCTION_ARGS)
{
    return pgz_guarded("rows_to_msgpack_slow", [&]() -> Datum {
        ArrayType* arr;
        bytea* result;

        arr = PG_GETARG_ARRAYTYPE_P(0);
        result = array_to_binary_slow<z::MsgPack>(arr);
        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * rows_to_cbor - Convert array of PostgreSQL records to CBOR binary format
 */
extern "C" Datum
rows_to_cbor(PG_FUNCTION_ARGS)
{
    return pgz_guarded("rows_to_cbor", [&]() -> Datum {
        ArrayType* arr;
        bytea* result;

        // Get the array argument
        arr = PG_GETARG_ARRAYTYPE_P(0);

        // Convert to CBOR array
        result = array_to_binary<z::CBOR>(arr);

        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * rows_to_zera - Convert array of PostgreSQL records to ZERA binary format
 */
extern "C" Datum
rows_to_zera(PG_FUNCTION_ARGS)
{
    return pgz_guarded("rows_to_zera", [&]() -> Datum {
        ArrayType* arr;
        bytea* result;

        // Get the array argument
        arr = PG_GETARG_ARRAYTYPE_P(0);

        // Convert to ZERA array
        result = array_to_binary<z::Zera>(arr);

        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * rows_to_ion - Convert array of PostgreSQL records to Ion binary format
 *
 * No rows_to_bson: array_to_binary<z::Bson> would produce a bare-array-root
 * BSON document, which bson_decode_to_jsonb (and so
 * bson_populate_recordset) cannot read back as an array -- see BSON.md and
 * the forward-declaration comment above.
 */
extern "C" Datum
rows_to_ion(PG_FUNCTION_ARGS)
{
    return pgz_guarded("rows_to_ion", [&]() -> Datum {
        ArrayType* arr;
        bytea* result;

        // Get the array argument
        arr = PG_GETARG_ARRAYTYPE_P(0);

        // Convert to Ion array
        result = array_to_binary<z::Ion>(arr);

        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * rows_to_beve - Convert array of PostgreSQL records to BEVE binary format
 */
extern "C" Datum
rows_to_beve(PG_FUNCTION_ARGS)
{
    return pgz_guarded("rows_to_beve", [&]() -> Datum {
        ArrayType* arr;
        bytea* result;

        // Get the array argument
        arr = PG_GETARG_ARRAYTYPE_P(0);

        // Convert to BEVE array
        result = array_to_binary<z::Beve>(arr);

        PG_RETURN_BYTEA_P(result);
    });
}

/*
 * rows_to_<fmt>_columnar - Convert array of PostgreSQL records to a single
 * columnar (object-of-column-arrays) binary document instead of an array
 * of per-row documents. Opt-in throughput path for batch publishing: see
 * the "Columnar batch serialization" section above array_to_binary_columnar<>.
 *
 * Unlike rows_to_<fmt>, this is available for BSON too: a columnar
 * document's root is always an object (never a bare array), so the
 * root-array limitation that rules out rows_to_bson doesn't apply here.
 */
extern "C" Datum
rows_to_msgpack_columnar(PG_FUNCTION_ARGS)
{
    ArrayType* arr = PG_GETARG_ARRAYTYPE_P(0);
    bytea* result = array_to_binary_columnar<z::MsgPack>(arr, "MessagePack");
    PG_RETURN_BYTEA_P(result);
}

extern "C" Datum
rows_to_cbor_columnar(PG_FUNCTION_ARGS)
{
    ArrayType* arr = PG_GETARG_ARRAYTYPE_P(0);
    bytea* result = array_to_binary_columnar<z::CBOR>(arr, "CBOR");
    PG_RETURN_BYTEA_P(result);
}

extern "C" Datum
rows_to_zera_columnar(PG_FUNCTION_ARGS)
{
    ArrayType* arr = PG_GETARG_ARRAYTYPE_P(0);
    bytea* result = array_to_binary_columnar<z::Zera>(arr, "ZERA");
    PG_RETURN_BYTEA_P(result);
}

extern "C" Datum
rows_to_flexbuffers_columnar(PG_FUNCTION_ARGS)
{
    ArrayType* arr = PG_GETARG_ARRAYTYPE_P(0);
    bytea* result = array_to_binary_columnar<z::Flex>(arr, "FlexBuffers");
    PG_RETURN_BYTEA_P(result);
}

extern "C" Datum
rows_to_ion_columnar(PG_FUNCTION_ARGS)
{
    ArrayType* arr = PG_GETARG_ARRAYTYPE_P(0);
    bytea* result = array_to_binary_columnar<z::Ion>(arr, "Ion");
    PG_RETURN_BYTEA_P(result);
}

extern "C" Datum
rows_to_bson_columnar(PG_FUNCTION_ARGS)
{
    ArrayType* arr = PG_GETARG_ARRAYTYPE_P(0);
    bytea* result = array_to_binary_columnar<z::Bson>(arr, "BSON");
    PG_RETURN_BYTEA_P(result);
}

extern "C" Datum
rows_to_beve_columnar(PG_FUNCTION_ARGS)
{
    ArrayType* arr = PG_GETARG_ARRAYTYPE_P(0);
    bytea* result = array_to_binary_columnar<z::Beve>(arr, "BEVE");
    PG_RETURN_BYTEA_P(result);
}
