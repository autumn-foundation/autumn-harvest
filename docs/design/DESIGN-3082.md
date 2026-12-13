# Design — a private `/proc` in the sandbox pivot (issue #3082)

`FsIsolation::Pivot` binds nothing in `/proc`. Many programs read
`/proc/self/exe`, so they fail in the new root: the rustup proxies, each
binary with `$ORIGIN` in its run path (`rustc`, `rustdoc`,
`clippy-driver`), the `lld` wrapper and `ps`. Python `multiprocessing` also
needs `/dev/shm`, which stays out of scope.

**No migration. No new `WorkflowEvent` variant. No replay impact. No API
change.** The change is in the process executor only.

---

## 1. Facts

- A bind of the host `/proc` shows each process of the host.
  `/proc/<pid>/root` of the worker reaches the host root. So that undoes
  the pivot.
- `unshare(CLONE_NEWPID)` puts the next child of the caller, not the caller,
  in the new PID namespace. That child is its first process (PID 1).
- A procfs shows the PID namespace of the process that mounts it.
- Under a user namespace, the kernel refuses a new procfs unless the mount
  namespace already holds a fully visible one (`mount_too_revealing`). The
  worker `/proc` is there until the old root leaves.
- PID 1 ignores each signal with the default action that a process in its
  own namespace sends, `SIGXCPU` and `SIGPIPE` included. A `SIGKILL` from
  the parent namespace still kills it. When PID 1 exits, the kernel kills
  each process of the namespace.
- `ChildSetup::apply` runs between fork and exec. It makes only
  async-signal-safe system calls. The `std` spawn reports a setup error
  through a pipe, and it waits for that pipe to close.
- `run_as` never names uid 0. So the code never runs as root on the host.

## 2. Brainstorm: the options

| Option | Result | Cost |
|---|---|---|
| A. Bind the host `/proc` | The code sees the worker, and its root | Small, but unsafe |
| B. New PID namespace. The code is PID 1 | `SIGXCPU` and `SIGPIPE` no longer stop the code. A `setsid` leaves the group | Small |
| C. New PID namespace. A small init is PID 1, the code is its child | The code runs as before. A kill of the init stops the whole run | Two more processes |
| D. A `proc` flag on `Pivot` | Opt-in | Breaking change on a public variant |
| E. A new variant `PivotWithProc` | Opt-in, no break | Two names for one feature |

**Decision: C, always on for `Pivot`.** A host that refuses a new procfs
keeps the empty `/proc` of today. The new `/proc` shows only the run,
so it adds no reach. Each `Pivot` user gets it with no code change. `Mask`
and `Shared` do not change.

## 3. Reverse brainstorm: how to make it fail

| Attack or fault | Answer |
|---|---|
| The code reads the command line of the init through `/proc/1/cmdline`. It is the worker command line | Mount procfs with `hidepid=2`. The init is not dumpable and holds more capabilities than the code, so the code cannot see it |
| The code calls `setsid` and escapes the group kill | The init stays in the group. Its `SIGKILL` kills each process of the namespace |
| The init or the relay keeps the `std` error pipe open, so `spawn` hangs | Both close each descriptor but their own status pipe |
| The relay keeps a stdout pipe open, so the capture waits | The same close |
| The init exits with a code, so a signal of the code is lost | The init sends the raw wait status to the relay through a pipe. The relay exits with the same code, or kills itself with the same signal |
| The relay dumps core when it re-raises a signal | It sets `RLIMIT_CORE` to 0 first |
| A non-dumpable child cannot write its own id map | The init does the whole mount setup, as the child did before. The relay turns off its own dump flag after the fork |
| The host refuses a new procfs (a masked `/proc` in a rootless container) | The code runs with an empty `/proc`, as before. No isolation is lost. `pivot_proc_available()` probes the host |
| A handler of the worker runs in the relay or the init when the code signals them | Both start each signal at its default action |
| The relay and the init pin the memory of the worker | They do not exec, so each page that the worker writes is copied. A later change can exec a small init. The docs name the cost |
| A worker that is PID 1 does not reap the init after a kill | The relay sends the pid of the init. The executor waits for the relay, then reaps the init through a pidfd |
| The limit check does not count the relay and the init | `check_limits_for` adds them under a non-root worker |
| A root worker lets the code write `/proc/sys` or `/proc/sysrq-trigger` | Under a root worker, mask the paths and make the paths read-only, as runc does |
| A `read_only` entry names `/proc` | The walk stops at `/proc`, so it binds nothing there |
| The relay and init count against `max_processes` | The limit of the code adds two under a non-root worker, where they share its uid |

## 4. Six hats

- **White (facts).** The issue shows each failure with its message. The
  acceptance list names `readlink /proc/self/exe`, `ls /proc`, `cargo` and a
  cancel.
- **Red (feel).** An operator expects a pivot to run a toolchain. A pivot
  that breaks `cargo` feels broken, not safe.
- **Black (risk).** A leak of a worker process through `/proc` undoes the
  pivot. A hang in `spawn` blocks a worker thread. A lost signal changes
  `RunStatus`. Tests cover each one.
- **Yellow (gain).** A cancel now stops each process of the run, also
  without a cgroup. `ps` shows the run only.
- **Green (new ideas).** `hidepid=2` hides the init with no extra mounts. A
  later change can add `subset=pid` on kernels that have it.
- **Blue (process).** Red tests first, as root and as a non-root user. Then
  the smallest change in `exec.rs` and `fs_isolation.rs`.

## 5. Design

```text
executor
 └─ A  relay  (old PID namespace, pid known to the executor)
     └─ B  init  (PID 1: mounts, procfs, pivot)
         └─ C  code (exec)
```

1. A joins the cgroup, calls `setsid`, enters the user and network
   namespaces and marks the descriptors close-on-exec, as before.
2. For a `Pivot`, A makes a status pipe, calls `unshare(CLONE_NEWPID)` and
   forks B. A closes each descriptor but the read end, waits for B, reads
   the status and exits with it.
3. B runs the mount setup. Before the pivot, it mounts procfs at `proc` in
   the new root with `nosuid,nodev,noexec,hidepid=2`. Under a root worker it
   then masks and makes read-only the runc paths.
4. B forks C. B closes each descriptor but the write end, and reaps each
   child. When C exits, B writes its wait status and exits. The kernel then
   kills each other process of the namespace.
5. C sets the limits and the uid, and returns to `std`, which runs the code.

## 6. Acceptance

1. In a pivot, `readlink /proc/self/exe` names the program, and `ls /proc`
   shows only the pids of the run.
2. With `~/.rustup` and `~/.cargo` in `read_only`, `cargo build`, `cargo
   test` (with doc tests) and `cargo clippy` work through the rustup
   proxies, with the default linker and no extra env.
3. No host pid shows in `/proc`. Under a root worker, a write to `/proc/sys`
   fails.
4. A cancel stops each process of the run.
