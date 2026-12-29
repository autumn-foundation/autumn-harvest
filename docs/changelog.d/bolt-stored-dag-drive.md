## Bolt — a `when` condition copies only the outputs that it reads

A stored DAG node with a `when` text cloned each upstream output, converted
the clone to a Rhai value, and cloned that value for the `upstream` map. Each
replay did this again. A condition now borrows the outputs, and converts one
only when its text names it. A `.condition(..)` closure with one upstream
also borrows its output. No result changes, on Postgres or SQLite.

`stored_dag_drive_profile` (autumn-harvest-sqlite), cold: -14.08% `Ir` for 80
list-then-act pairs, and -19.95% heap blocks for 40. A run that stays
resident gains 2% to 4% `Ir`. See `docs/performance-stored-dag-drive.md`.
