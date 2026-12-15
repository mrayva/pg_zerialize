-- Malformed and hostile input: every case must fail cleanly (an ERROR for
-- that call only) and leave the session usable. Errors are shown without
-- their DETAIL, which comes from the decoder and may be reworded.
SET client_min_messages TO warning;
DROP EXTENSION IF EXISTS pg_zerialize CASCADE;
CREATE EXTENSION pg_zerialize;

CREATE FUNCTION pg_temp.try(fn text, input bytea) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE r jsonb;
BEGIN
    EXECUTE format('SELECT %s($1)', fn) INTO r USING input;
    RETURN 'ok: ' || left(r::text, 60);
EXCEPTION WHEN others THEN
    RETURN 'error: ' || sqlerrm;
END $$;

CREATE FUNCTION pg_temp.nest(n int) RETURNS jsonb LANGUAGE sql AS $$
    SELECT (repeat('{"k": [', n) || '1' || repeat(']}', n))::jsonb $$;

-- Nesting far beyond any limit: rejected as invalid input (it used to be a
-- "stack depth limit exceeded" error that also leaked ~1 MB per call for
-- MessagePack maps).
SELECT pg_temp.try('msgpack_to_jsonb', decode(repeat('81a161', 100000) || 'c0', 'hex')) AS msgpack_deep_maps;
SELECT pg_temp.try('msgpack_to_jsonb', decode(repeat('91', 100000) || 'c0', 'hex')) AS msgpack_deep_arrays;
SELECT pg_temp.try('cbor_to_jsonb', decode(repeat('a16161', 100000) || 'f6', 'hex')) AS cbor_deep_maps;
SELECT pg_temp.try('cbor_to_jsonb', decode(repeat('81', 100000) || 'f6', 'hex')) AS cbor_deep_arrays;
SELECT pg_temp.try('beve_to_jsonb', decode(repeat('2d04', 100000) || '00', 'hex')) AS beve_deep_arrays;

-- Lengths and counts near 2^64 must not wrap a bounds check.
SELECT pg_temp.try('cbor_to_jsonb', '\x7bffffffffffffffff61'::bytea) AS cbor_huge_text_length;
SELECT pg_temp.try('cbor_to_jsonb', '\x9bffffffffffffffff01'::bytea) AS cbor_huge_array_count;
SELECT pg_temp.try('msgpack_to_jsonb', '\xddffffffff01'::bytea) AS msgpack_huge_array_count;
SELECT pg_temp.try('msgpack_to_jsonb', '\xdbffffffff61'::bytea) AS msgpack_huge_string_length;
SELECT pg_temp.try('ion_to_jsonb', '\xe00100ea8e7f7f7f7f7f7f7f7f7f7fff'::bytea) AS ion_varuint_overflow;
SELECT pg_temp.try('beve_to_jsonb', '\x05a10f0000'::bytea) AS beve_array_count_past_data;
SELECT pg_temp.try('beve_to_jsonb', '\x3c0c08616201'::bytea) AS beve_truncated_string_array;

-- Truncation of a valid document at every length: never a crash, and an
-- error wherever the format can tell. Two formats can't always:
--  * FlexBuffers stores the root at the END of the buffer and has no length
--    or magic, so some prefixes are themselves valid (scalar) documents.
--  * Ion is a stream: a prefix holding only the version marker or the
--    symbol table contains no value yet, which reads as null.
-- BEVE used to decode truncated maps as shorter maps and cut-off strings
-- as "" (zerialize fix); it now rejects every prefix.
CREATE TEMP TABLE docs AS
SELECT f, (CASE f
        WHEN 'msgpack' THEN msgpack_from_jsonb(j)
        WHEN 'cbor' THEN cbor_from_jsonb(j)
        WHEN 'zera' THEN zera_from_jsonb(j)
        WHEN 'flexbuffers' THEN flexbuffers_from_jsonb(j)
        WHEN 'ion' THEN ion_from_jsonb(j)
        WHEN 'bson' THEN bson_from_jsonb(j)
        WHEN 'beve' THEN beve_from_jsonb(j) END) AS doc
FROM unnest(ARRAY['msgpack','cbor','zera','flexbuffers','ion','bson','beve']) f,
     (SELECT '{"id": 7, "name": "héllo", "tags": ["a", "b"], "n": {"x": 1.5, "y": null}}'::jsonb) s(j);

SELECT f,
       count(*) FILTER (WHERE r LIKE 'error: %') AS errors,
       count(*) FILTER (WHERE r LIKE 'ok: %') AS decoded
FROM docs, generate_series(0, length(doc) - 1) n,
     LATERAL pg_temp.try(f || '_to_jsonb', substr(doc, 1, n)) r
GROUP BY f ORDER BY f;

-- Legitimately deep documents (600 nesting levels, well past zerialize's default
-- limit of 128 -- see ZERIALIZE_MAX_DEPTH in the Makefile) still round-trip in the
-- formats that support that depth.
SELECT f, (CASE f
        WHEN 'msgpack' THEN msgpack_to_jsonb(msgpack_from_jsonb(pg_temp.nest(300)))
        WHEN 'cbor' THEN cbor_to_jsonb(cbor_from_jsonb(pg_temp.nest(300)))
        WHEN 'ion' THEN ion_to_jsonb(ion_from_jsonb(pg_temp.nest(300))) END) = pg_temp.nest(300) AS round_trips
FROM unnest(ARRAY['msgpack','cbor','ion']) f ORDER BY f;

-- The session is still healthy.
SELECT msgpack_to_jsonb(msgpack_from_jsonb('{"still": "working"}'::jsonb));
