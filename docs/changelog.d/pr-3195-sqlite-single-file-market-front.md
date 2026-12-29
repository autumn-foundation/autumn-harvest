## SQLite parity: a task market for a single file, and a front with no control database (issue #3195)

Part of the issue #3195 follow-up to #2948. It closes three gaps of the
section "queues, several workers, several processes".

- **A single file has a task market.** A single-file deployment with a
  control database builds the task market, as slot mode does. The driver
  of the file keeps the queue rule of a driver with no market: with no
  `[harvest.worker] queues` and no role pin, it serves each queue. With a
  list, it hands each task and decision of another queue to the market. A
  standby process of the file claims the rows of its own polled queues, so
  a second process can serve a queue that the driver does not serve. The
  relay of a single file holds the market only: it routes no request and
  no child, because one file holds them all.
- **A front of a single file needs no `database.url`.** With no app
  database, a single file keeps its control database in a control file
  beside the Harvest file (`app.harvest.db` gives
  `app.harvest.control.db`). The inbox and the market live there. So a
  front, which sends each write through the inbox, now boots, as a
  Postgres API replica does. A standby gets a front handle through the
  same inbox. The worker registry lives in the same control file, so a
  market sweep sees the heartbeat of each process and leaves a live claim
  alone. A per-tenant front with no control database still fails the
  boot with an error that names `database.url`.
- **Tests.** `tests/sqlite_plugin_processes.rs` runs real processes on a
  plain single-file deployment: a front that starts, signals and reads
  runs through the driver; a standby that runs a queue that the driver
  does not serve; a driver, a standby and a front with no control
  database; and a claim that outlasts the stale window with no control
  database, which runs its body once. The per-tenant market stays open in issue #3195.
