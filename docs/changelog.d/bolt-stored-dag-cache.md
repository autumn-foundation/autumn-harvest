## Bolt — a worker keeps the built DAG of a stored document

Each cold decision of a stored DAG run parsed, hashed and built its pinned
document again. A worker now keeps the built DAGs of recent pins, up to 128
DAGs and 1 MiB of documents. A hit needs the whole pin to be equal, so a
changed document under an old hash still fails the run. No result changes, on
Postgres or SQLite. A full cache takes near 25 MB in each process.

`stored_dag_drive_profile` (autumn-harvest-sqlite), cold: -41.52% `Ir` for 80
list-then-act pairs, and -37.50% heap blocks for 40. A run that stays resident
does not change. See `docs/performance-stored-dag-cache.md`.
