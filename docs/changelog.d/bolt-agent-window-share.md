## Bolt — an agent delta turn no longer copies its whole window

Each model turn of an agent cloned the whole transcript, also when it sent
only the new messages. A run of N rounds made N copies and dropped all but the
last one unread. A delta turn now copies the new messages only, and a segment
keeps its sent window one time, at its end. The recorded history does not
change.
`agent_loop_replay_profile` (`delta`, N=100): replay `Ir` -52.47%, N=400
-81.98% (callgrind), heap bytes -52.27% (dhat). A live chat session of 50
messages on SQLite: `Ir` -15.39%. See
`docs/performance-agent-window-share.md`.
