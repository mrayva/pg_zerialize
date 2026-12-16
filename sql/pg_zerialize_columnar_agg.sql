SET client_min_messages TO warning;
DROP EXTENSION IF EXISTS pg_zerialize CASCADE;
CREATE EXTENSION pg_zerialize;

-- <fmt>_columnar_agg(names, VARIADIC "any") must produce exactly the bytes
-- rows_to_<fmt>_columnar(array_agg(row)) produces for the same rows.

CREATE TYPE pgz_agg_mood AS ENUM ('sad', 'ok', 'happy');

CREATE TABLE pgz_agg_src (
    id int,
    i2 int2,
    i8 int8,
    f4 float4,
    f8 float8,
    num numeric,
    t text,
    vc varchar(20),
    b bool,
    d date,
    ts timestamp,
    tstz timestamptz,
    u uuid,
    by bytea,
    j jsonb,
    ia int[],
    ta text[],
    m pgz_agg_mood
);

INSERT INTO pgz_agg_src VALUES
 (1, 1, 10000000000, 1.5, 2.25, 123.456, 'alpha', 'v1', true, '2026-01-02',
  '2026-01-02 03:04:05', '2026-01-02 03:04:05+00', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11',
  '\x0102', '{"k": [1, 2]}', '{1,2,3}', '{x,y}', 'ok'),
 (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
 (3, -7, -1, -0.5, 'NaN', -0.001, '', 'v3', false, '1999-12-31',
  '1999-12-31 23:59:59.999999', '1999-12-31 23:59:59+05', '00000000-0000-0000-0000-000000000000',
  '\x', '[]', '{}', '{NULL,""}', 'happy');

-- A compressed and an out-of-line value: the aggregate must detoast them.
ALTER TABLE pgz_agg_src ALTER COLUMN t SET STORAGE EXTERNAL;
INSERT INTO pgz_agg_src (id, t) VALUES (4, repeat('long-out-of-line-', 1000));
ALTER TABLE pgz_agg_src ALTER COLUMN t SET STORAGE EXTENDED;
INSERT INTO pgz_agg_src (id, t) VALUES (5, repeat('compressible-', 2000));

CREATE FUNCTION pgz_agg_parity(fmt text) RETURNS bool LANGUAGE plpgsql AS $$
DECLARE
    by_rows bytea;
    by_agg bytea;
BEGIN
    EXECUTE format(
        'SELECT rows_to_%1$s_columnar(array_agg(s ORDER BY s.id)) FROM pgz_agg_src s', fmt)
        INTO by_rows;
    EXECUTE format(
        'SELECT %1$s_columnar_agg(ARRAY[''id'',''i2'',''i8'',''f4'',''f8'',''num'',''t'',''vc'',''b'',''d'','
        '''ts'',''tstz'',''u'',''by'',''j'',''ia'',''ta'',''m''], '
        'id, i2, i8, f4, f8, num, t, vc, b, d, ts, tstz, u, by, j, ia, ta, m ORDER BY id) '
        'FROM pgz_agg_src', fmt)
        INTO by_agg;
    RETURN by_rows = by_agg;
END
$$;

SELECT fmt, pgz_agg_parity(fmt) AS identical
FROM unnest(ARRAY['msgpack', 'cbor', 'zera', 'flexbuffers', 'ion', 'bson', 'beve']) AS fmt;

-- More than 15 columns uses msgpack's map16 header; and a bigger group,
-- grouped, exercising buffer growth and the value arena.
SELECT count(*) AS groups,
       bool_and(a = b) AS identical
FROM (
    SELECT g % 3 AS k,
           msgpack_columnar_agg(ARRAY['g', 's'], g, s ORDER BY g) AS a,
           rows_to_msgpack_columnar(array_agg(x ORDER BY g)) AS b
    FROM (SELECT g, repeat(md5(g::text), 1 + g % 300) AS s FROM generate_series(1, 20000) g) x
    GROUP BY 1
) q;

SELECT msgpack_to_jsonb(msgpack_columnar_agg(ARRAY['a', 'b', 'c'], x, NULL::text, x::text ORDER BY x))
FROM generate_series(1, 3) x;

-- No rows: NULL, like array_agg.
SELECT msgpack_columnar_agg(ARRAY['a'], x) IS NULL AS no_rows_is_null
FROM generate_series(1, 0) x;

-- Names may come from a query parameter.
PREPARE pgz_agg_param(text[]) AS
    SELECT msgpack_to_jsonb(msgpack_columnar_agg($1, x ORDER BY x)) FROM generate_series(1, 2) x;
EXECUTE pgz_agg_param(ARRAY['from_param']);

-- Errors.
SELECT msgpack_columnar_agg(CASE WHEN x > 0 THEN ARRAY['a'] END, x) FROM generate_series(1, 2) x;
SELECT msgpack_columnar_agg(NULL::text[], x) FROM generate_series(1, 2) x;
SELECT msgpack_columnar_agg(ARRAY['a', 'b'], x) FROM generate_series(1, 2) x;
SELECT msgpack_columnar_agg(ARRAY['a', 'a'], x, x) FROM generate_series(1, 2) x;
SELECT msgpack_columnar_agg(ARRAY[NULL::text], x) FROM generate_series(1, 2) x;
SELECT msgpack_columnar_agg(ARRAY['a'], 'untyped') FROM generate_series(1, 2) x;
SELECT msgpack_columnar_agg(ARRAY['a'], VARIADIC ARRAY[1, 2]) FROM generate_series(1, 2) x;
SELECT msgpack_columnar_agg(ARRAY[['a']], x) FROM generate_series(1, 2) x;
CREATE TYPE pgz_agg_pair AS (a int, b int);
SELECT msgpack_columnar_agg(ARRAY['p'], ROW(x, x)::pgz_agg_pair) FROM generate_series(1, 2) x;

DROP FUNCTION pgz_agg_parity(text);
DROP TABLE pgz_agg_src;
DROP TYPE pgz_agg_mood;
DROP TYPE pgz_agg_pair;

-- tid_block(tid): a tid's block number, including the largest one.
SELECT tid_block('(0,1)'::tid) AS b0,
       tid_block('(12345,7)'::tid) AS b12345,
       tid_block('(4294967295,65535)'::tid) AS bmax,
       tid_block(NULL) IS NULL AS null_in_null_out;
CREATE TABLE pgz_agg_pages AS SELECT g FROM generate_series(1, 5000) g;
SELECT bool_and(tid_block(ctid) = (ctid::text::point)[0]) AS matches_text_form,
       max(tid_block(ctid)) > 0 AS spans_pages
FROM pgz_agg_pages;
DROP TABLE pgz_agg_pages;
