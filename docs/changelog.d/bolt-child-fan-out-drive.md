## Bolt — a SQLite parent checks its open child runs in one pass

`run_until_blocked` runs one cycle of a parent after each child ends. Each
cycle emitted the start of each open child again. The SQLite backend then
searched the history from its start for each child, and read two run states
per child. The search now goes on from the last start that it found. A start
that writes nothing needs no state read. The driver stops at the first child
that it can drive. The events and the drive order do not change.

`composition_drive_profile` (autumn-harvest-sqlite), `children`, callgrind
`Ir`: -23.41% at N=400, -31.22% at N=800. See
`docs/performance-child-fan-out-drive.md`.
