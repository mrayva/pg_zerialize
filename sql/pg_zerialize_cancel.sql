-- Query cancel and statement_timeout stop a long encode or decode promptly
-- (they used to take effect only once the whole value was done), report
-- PostgreSQL's usual error, and leave the session usable. Each case times a
-- complete run, then a run under a short statement_timeout, and checks the
-- canceled one took less than half as long. (A canceled run still pays for
-- reading and decompressing its input before the function starts - about an
-- eighth of a complete run here - which PostgreSQL does not interrupt.)
SET client_min_messages TO warning;
DROP EXTENSION IF EXISTS pg_zerialize CASCADE;
CREATE EXTENSION pg_zerialize;

CREATE TYPE pgz_cancel_row AS (id int, name text, price numeric, ok bool);
CREATE TEMP TABLE cancel_rows AS
SELECT array_agg(ROW(g, 'name ' || g, g * 1.5, g % 2 = 0)::pgz_cancel_row) AS a
FROM generate_series(1, 400000) g;
CREATE TEMP TABLE cancel_doc AS
SELECT jsonb_agg(jsonb_build_object('id', g, 'name', 'name ' || g, 'tags', jsonb_build_array(g, 'x'))) AS d
FROM generate_series(1, 400000) g;
CREATE TEMP TABLE cancel_enc AS SELECT msgpack_from_jsonb(d) AS m FROM cancel_doc;

-- Decoding.
SELECT clock_timestamp() AS t0 \gset
SELECT length(msgpack_to_jsonb(m)::text) > 0 AS decoded FROM cancel_enc;
SELECT clock_timestamp() - :'t0'::timestamptz AS full_run \gset
SET statement_timeout = '5ms';
SELECT clock_timestamp() AS t0 \gset
SELECT length(msgpack_to_jsonb(m)::text) FROM cancel_enc;
RESET statement_timeout;
SELECT clock_timestamp() - :'t0'::timestamptz < :'full_run'::interval / 2 AS decode_stopped_early;

-- Encoding a batch of rows.
SELECT clock_timestamp() AS t0 \gset
SELECT length(rows_to_cbor(a)) > 0 AS encoded FROM cancel_rows;
SELECT clock_timestamp() - :'t0'::timestamptz AS full_run \gset
SET statement_timeout = '5ms';
SELECT clock_timestamp() AS t0 \gset
SELECT length(rows_to_cbor(a)) FROM cancel_rows;
RESET statement_timeout;
SELECT clock_timestamp() - :'t0'::timestamptz < :'full_run'::interval / 2 AS encode_stopped_early;

-- Converting jsonb.
SELECT clock_timestamp() AS t0 \gset
SELECT length(zera_from_jsonb(d)) > 0 AS converted FROM cancel_doc;
SELECT clock_timestamp() - :'t0'::timestamptz AS full_run \gset
SET statement_timeout = '5ms';
SELECT clock_timestamp() AS t0 \gset
SELECT length(zera_from_jsonb(d)) FROM cancel_doc;
RESET statement_timeout;
SELECT clock_timestamp() - :'t0'::timestamptz < :'full_run'::interval / 2 AS conversion_stopped_early;

-- Still working afterwards.
SELECT msgpack_to_jsonb(msgpack_from_jsonb('{"a": [1, 2]}')) AS still_working;

DROP TABLE cancel_rows, cancel_doc, cancel_enc;
DROP TYPE pgz_cancel_row;
DROP EXTENSION pg_zerialize;
