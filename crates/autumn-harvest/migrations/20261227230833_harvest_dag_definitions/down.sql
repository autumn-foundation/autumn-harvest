-- Issue #3202: drop the stored DAG definition store.
--
-- The drop removes every stored version. A run in flight keeps its
-- document in its start input, so it still completes.
DROP TABLE IF EXISTS harvest_dag_definition_activations;
DROP TABLE IF EXISTS harvest_dag_definition_heads;
DROP TABLE IF EXISTS harvest_dag_definitions;
DROP FUNCTION IF EXISTS harvest_dag_definitions_guard_immutable();
