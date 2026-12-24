\set QUIET on
-- Run on a migrated database with short histories (11 events per run).
-- It counts the generic and custom plans of the read, with one bound and two.
prepare one(uuid,int) as select id,workflow_exec_id,event_id,event_type,event_data,timestamp from harvest_events where workflow_exec_id=$1 and event_id>=$2 order by event_id;
prepare two(uuid,int) as select id,workflow_exec_id,event_id,event_type,event_data,timestamp from harvest_events where workflow_exec_id=$1 and event_id>=$2 and event_id<=2147483647 order by event_id;
\o /dev/null
select format('execute one(md5(%L)::uuid,%s)',i,9+i%3),format('execute two(md5(%L)::uuid,%s)',i,9+i%3) from generate_series(1,2000) i \gexec
\o
select name,generic_plans,custom_plans from pg_prepared_statements order by 1;
