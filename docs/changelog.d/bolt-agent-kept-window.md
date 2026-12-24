## Bolt — a durable agent compares its last window in place of a hash

Each op of a durable agent checks that its window still starts with the last
sent window. That check encoded and hashed the whole prefix. A chat session on
SQLite replays each earlier op at each decision, so the check was 46% of a
session of 50 messages. The run now keeps the last window in memory and
compares the messages. A run with no kept window hashes as before. The
recorded history, the state snapshots and the digests do not change.

The hidden hook `Entity::carry_unrecorded` moves a `#[serde(skip)]` cache over
a replayed snapshot. New bench `agent_sqlite_drive_profile`
(autumn-harvest-agent), `session`, N=50: `Ir` -41.54% (callgrind). N=25: heap
bytes -6.42% (dhat). See `docs/performance-agent-sqlite-drive.md`.
