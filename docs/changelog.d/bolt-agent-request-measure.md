## Bolt — an agent turn no longer encodes its transcript to measure it

Each tool round of an agent encoded the whole transcript to JSON two times, to
check the request against its cap. The run now keeps the size of each message
and adds it up. The sizes are equal byte for byte, so each recorded run replays
the same stops. The recorded history does not change.
`agent_loop_replay_profile` (`delta`, N=100): replay `Ir` -69.00%, N=400
-78.34% (callgrind), heap bytes -70.35% (dhat). A live chat
session of 50 messages on SQLite: `Ir` -23.20%. See
`docs/performance-agent-request-measure.md`.
