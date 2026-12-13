## Phase — a private `/proc` in the sandbox pivot (issue #3082)

`FsIsolation::Pivot` now gives each run its own PID namespace and a new
procfs at `/proc`. Programs that read `/proc/self/exe` work in the new
root: the rustup proxies, `rustc`, `rustdoc` and `clippy-driver` through
`$ORIGIN`, the `lld` wrapper and `ps`.

- The child setup makes three processes. A relay stays in the namespace of
  the worker and exits with the status of the code, signal included. A
  small init is PID 1. It makes the mounts, starts the code and reaps each
  orphan. The code is its child, so `SIGXCPU` and `SIGPIPE` act as before.
- The procfs is `nosuid,nodev,noexec,hidepid=2`. It mounts before the old
  root leaves, as a user namespace requires. The init is not dumpable, so
  `hidepid=2` hides it and the worker command line in its memory.
- Under a root worker, `/proc/sys`, `/proc/bus`, `/proc/fs` and `/proc/irq`
  are read-only, and the runc list of kernel controls is masked.
- A kill of the run kills the init, so the kernel kills each process of the
  run, also one that called `setsid`, with no cgroup.
- Under a non-root worker, the process limit of the code adds two for the
  relay and the init, which share its uid.
- The relay and the init start each signal at its default action, so no
  handler of the worker runs in them.
- A host that refuses a new procfs, such as a rootless container with a
  masked `/proc`, runs the code with an empty `/proc`, as before.
  `fs_isolation::pivot_proc_available()` probes the host. A host that
  refuses the PID namespace fails the run closed with its own message.
- `exec::check_limits_for` checks the limits for the options, so the two
  extra processes count. `ProcessBackend` uses it.
- Known cost: the relay and the init are copies of the worker that do not
  exec, so each page that the worker writes during a run is copied.
- A worker that is PID 1 or a subreaper adopts the init of a killed run.
  The executor reaps it through a pidfd, also after a dropped run future.

No API change, no `WorkflowEvent` change and no migration. Design:
`docs/design/DESIGN-3082.md`. Tests in `sandbox::fs_isolation` and
`sandbox::pid_ns`: `a_pivot_proc_names_the_program`,
`a_pivot_proc_lists_only_the_run`, `a_pivot_runs_ps`,
`a_pivot_proc_shows_no_host_pid`,
`a_pivot_proc_is_nosuid_nodev_noexec`,
`root_a_pivot_proc_hides_the_kernel_controls`,
`a_cancel_stops_each_process_of_a_pivot_run`,
`a_killed_pivot_run_leaves_no_zombie_under_a_subreaper`,
`a_pivot_keeps_the_process_budget_without_root`,
`a_pivot_keeps_the_exit_status_of_the_code` (with `SIGXCPU` from the
CPU limit),
`a_pivot_runs_cargo_through_the_rustup_proxies` (`cargo build`, `cargo
test` with a doc test and `cargo clippy`), and the relay and init tests.
Run as root and as a non-root user.
