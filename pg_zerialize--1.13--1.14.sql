-- pg_zerialize extension upgrade from 1.13 to 1.14.
--
-- tid_block(tid): the block (page) number of a row's ctid, for batching a
-- table by physical page range (GROUP BY tid_block(ctid) / 40) without
-- (ctid::text::point)[0]'s print-and-parse.

CREATE FUNCTION tid_block(tid)
RETURNS int8
AS 'MODULE_PATHNAME', 'tid_block'
LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE;

COMMENT ON FUNCTION tid_block(tid) IS
'Block (page) number of a tuple identifier such as ctid';
