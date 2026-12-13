-- Keeps the safe `search_path` of the DLQ counter functions. The order of
-- `up.sql` lets a role replace an operator in a `SECURITY DEFINER` body, so
-- a rollback does not restore it.
SELECT 1;
