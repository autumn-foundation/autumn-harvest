## SQLite slot fleets — outbox starts reach the slot of another host (issue #3254, part of #3195)

### Fixed

- **An outbox start reaches the slot of another host.** In a slot fleet with
  `[database.fleet.ownership]`, the outbox relay of one host sends a start
  for a slot of another host through the inbox. The owner of the slot
  applies it, and the relay marks the row delivered. Before, the relay
  backed the row off and tried it again without end. With
  `shared_control`, only the host of the control slot runs the relay, so
  each such row waited.
- Test: `host_writes::an_outbox_start_reaches_the_slot_of_another_host`.
