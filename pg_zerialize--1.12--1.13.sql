-- pg_zerialize extension upgrade from 1.12 to 1.13.
--
-- Column aggregates: <fmt>_columnar_agg(names text[], VARIADIC "any") builds
-- the same {"name": [v,v,...], ...} document as
-- rows_to_<fmt>_columnar(array_agg(row)), from the column values themselves:
--
--   SELECT msgpack_columnar_agg(ARRAY['price', 'exchange'], price, exchange)
--   FROM trades GROUP BY ...
--
-- It skips forming a composite datum per row, building the array and taking
-- it apart again in the encoder; each value is copied once and encoded from
-- there. The names must be a constant; argument types must be known (cast
-- untyped literals). No rows gives NULL. See "Column aggregates" in
-- pg_zerialize.cpp.

CREATE FUNCTION columnar_agg_transfn(internal, text[], VARIADIC "any")
RETURNS internal
AS 'MODULE_PATHNAME', 'columnar_agg_transfn'
LANGUAGE C PARALLEL SAFE;

CREATE FUNCTION msgpack_columnar_agg_final(internal)
RETURNS bytea
AS 'MODULE_PATHNAME', 'msgpack_columnar_agg_final'
LANGUAGE C PARALLEL SAFE;

CREATE AGGREGATE msgpack_columnar_agg(text[], VARIADIC "any")
(
    SFUNC = columnar_agg_transfn,
    STYPE = internal,
    FINALFUNC = msgpack_columnar_agg_final
);

COMMENT ON AGGREGATE msgpack_columnar_agg(text[], VARIADIC "any") IS
'Aggregate column values into a columnar (object-of-column-arrays) MessagePack document; the first argument names the columns';

CREATE FUNCTION cbor_columnar_agg_final(internal)
RETURNS bytea
AS 'MODULE_PATHNAME', 'cbor_columnar_agg_final'
LANGUAGE C PARALLEL SAFE;

CREATE AGGREGATE cbor_columnar_agg(text[], VARIADIC "any")
(
    SFUNC = columnar_agg_transfn,
    STYPE = internal,
    FINALFUNC = cbor_columnar_agg_final
);

COMMENT ON AGGREGATE cbor_columnar_agg(text[], VARIADIC "any") IS
'Aggregate column values into a columnar (object-of-column-arrays) CBOR document; the first argument names the columns';

CREATE FUNCTION zera_columnar_agg_final(internal)
RETURNS bytea
AS 'MODULE_PATHNAME', 'zera_columnar_agg_final'
LANGUAGE C PARALLEL SAFE;

CREATE AGGREGATE zera_columnar_agg(text[], VARIADIC "any")
(
    SFUNC = columnar_agg_transfn,
    STYPE = internal,
    FINALFUNC = zera_columnar_agg_final
);

COMMENT ON AGGREGATE zera_columnar_agg(text[], VARIADIC "any") IS
'Aggregate column values into a columnar (object-of-column-arrays) ZERA document; the first argument names the columns';

CREATE FUNCTION flexbuffers_columnar_agg_final(internal)
RETURNS bytea
AS 'MODULE_PATHNAME', 'flexbuffers_columnar_agg_final'
LANGUAGE C PARALLEL SAFE;

CREATE AGGREGATE flexbuffers_columnar_agg(text[], VARIADIC "any")
(
    SFUNC = columnar_agg_transfn,
    STYPE = internal,
    FINALFUNC = flexbuffers_columnar_agg_final
);

COMMENT ON AGGREGATE flexbuffers_columnar_agg(text[], VARIADIC "any") IS
'Aggregate column values into a columnar (object-of-column-arrays) FlexBuffers document; the first argument names the columns';

CREATE FUNCTION ion_columnar_agg_final(internal)
RETURNS bytea
AS 'MODULE_PATHNAME', 'ion_columnar_agg_final'
LANGUAGE C PARALLEL SAFE;

CREATE AGGREGATE ion_columnar_agg(text[], VARIADIC "any")
(
    SFUNC = columnar_agg_transfn,
    STYPE = internal,
    FINALFUNC = ion_columnar_agg_final
);

COMMENT ON AGGREGATE ion_columnar_agg(text[], VARIADIC "any") IS
'Aggregate column values into a columnar (object-of-column-arrays) Ion document; the first argument names the columns';

CREATE FUNCTION bson_columnar_agg_final(internal)
RETURNS bytea
AS 'MODULE_PATHNAME', 'bson_columnar_agg_final'
LANGUAGE C PARALLEL SAFE;

CREATE AGGREGATE bson_columnar_agg(text[], VARIADIC "any")
(
    SFUNC = columnar_agg_transfn,
    STYPE = internal,
    FINALFUNC = bson_columnar_agg_final
);

COMMENT ON AGGREGATE bson_columnar_agg(text[], VARIADIC "any") IS
'Aggregate column values into a columnar (object-of-column-arrays) BSON document; the first argument names the columns';

CREATE FUNCTION beve_columnar_agg_final(internal)
RETURNS bytea
AS 'MODULE_PATHNAME', 'beve_columnar_agg_final'
LANGUAGE C PARALLEL SAFE;

CREATE AGGREGATE beve_columnar_agg(text[], VARIADIC "any")
(
    SFUNC = columnar_agg_transfn,
    STYPE = internal,
    FINALFUNC = beve_columnar_agg_final
);

COMMENT ON AGGREGATE beve_columnar_agg(text[], VARIADIC "any") IS
'Aggregate column values into a columnar (object-of-column-arrays) BEVE document; the first argument names the columns';
