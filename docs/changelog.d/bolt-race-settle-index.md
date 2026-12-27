## Bolt — a settled deadline race does not read the history to its end

`wait_for_signal_timeout` and `spawn_child_workflow_timeout` settle each
recorded race again on every replay. Each settle walked the rest of the
history for a late fire or a late signal, so a replay of R races was O(R²).
The matcher now looks the event up by timer id or signal name
(`replay/race_index.rs`). Both backends use this matcher. The recorded
history, the commands and the results do not change.

New bench `composition_drive_profile` (autumn-harvest-sqlite), N=400, `Ir`
(callgrind): signal inbox -50.91%, child runs -30.38%, poller -18.80%. Heap
use stays within 0.2% (dhat). See `docs/performance-race-settle.md`.
