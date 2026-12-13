-- Puts `pg_catalog` first in the `search_path` of the four DLQ counter
-- functions (issue #2872 review).
--
-- Migration `20261119233037` pinned `search_path` to the app schema, then
-- `pg_catalog`, then `pg_temp`. Each function is `SECURITY DEFINER`. So a role
-- that can create objects in the app schema could define an operator, such
-- as `bigint + bigint`, that the body then calls with the rights of the
-- owner. With `pg_catalog` first, each built-in operator and function wins.
-- The tables of the app schema still resolve, because `pg_catalog` holds no
-- table of the same name.
--
-- `ALTER FUNCTION` changes the catalog only. It locks no table.
SET LOCAL lock_timeout = '5s';

DO $harvest_dead_letter_count_search_path$
DECLARE
    fn TEXT;
BEGIN
    FOREACH fn IN ARRAY ARRAY[
        'harvest_dead_letter_depth()',
        'harvest_dead_letter_fold()',
        'harvest_dead_letter_count_apply()',
        'harvest_dead_letter_recount()'
    ] LOOP
        -- lock-safety: allow lock-timeout #2872 ALTER FUNCTION locks no table
        EXECUTE pg_catalog.format(
            'ALTER FUNCTION %s SET search_path = pg_catalog, %I, pg_temp',
            fn, current_schema());
    END LOOP;
END
$harvest_dead_letter_count_search_path$;
