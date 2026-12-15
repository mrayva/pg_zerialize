# Catalog invalidations that arrive in the middle of a serialization.
#
# s2 serializes rows with a nested composite column. Its first lookup of the
# nested type opens inner_tbl, which s1 holds locked; while s2 waits, s1
# commits DDL. When s2 gets the lock it processes s1's invalidations, which
# used to free the outer row's cached schema while s2 was still walking it
# (heap-use-after-free; usually a backend crash). Setup recreates the
# tables before each permutation, so s2 never has the nested type cached.

setup
{
    CREATE EXTENSION IF NOT EXISTS pg_zerialize;
    CREATE TABLE inner_tbl (a int, b text);
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
    CREATE TABLE outer_tbl (id int, n inner_tbl, ns inner_tbl[], m mood);
    INSERT INTO outer_tbl VALUES
        (1, ROW(1, 'x'), ARRAY[ROW(10, 'p')::inner_tbl], 'ok'),
        (2, ROW(2, 'y'), ARRAY[ROW(20, 'q')::inner_tbl, NULL], 'happy');
}

teardown
{
    DROP TABLE outer_tbl;
    DROP TABLE inner_tbl;
    DROP TYPE mood;
    DROP TABLE IF EXISTS junk;
}

session s1
step s1_lock   { BEGIN; LOCK TABLE inner_tbl IN ACCESS EXCLUSIVE MODE; CREATE TABLE junk (x int); }
step s1_commit { COMMIT; }

session s2
step s2_msgpack { SELECT id, msgpack_to_jsonb(row_to_msgpack(o)) FROM outer_tbl o ORDER BY id; }
step s2_cbor    { SELECT id, cbor_to_jsonb(row_to_cbor(o)) FROM outer_tbl o ORDER BY id; }
step s2_zera_rows { SELECT zera_to_jsonb(rows_to_zera(array_agg(o ORDER BY id))) FROM outer_tbl o; }

permutation s1_lock s2_msgpack s1_commit
permutation s1_lock s2_cbor s1_commit
permutation s1_lock s2_zera_rows s1_commit
