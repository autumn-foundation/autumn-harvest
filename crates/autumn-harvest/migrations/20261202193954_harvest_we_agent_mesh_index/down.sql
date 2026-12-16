SET LOCAL lock_timeout = '5s';

DROP STATISTICS IF EXISTS harvest_we_agent_mesh_stats;
DROP INDEX IF EXISTS idx_harvest_we_agent_mesh;
