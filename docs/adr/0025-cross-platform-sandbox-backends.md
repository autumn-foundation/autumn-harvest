# ADR 0025: Sandboxed code runs on every host, behind one isolation ladder

## Status

Proposed, 2026-12-19.

## Context

`sandbox-activities` runs code that an agent writes. Today it has two
backends, and both are Linux only:

- `FirecrackerBackend` runs each request in a new microVM. It is the
  boundary for hostile code. It needs `/dev/kvm`, the jailer, a guest
  kernel and a guest image.
- `ProcessBackend` runs the code as a host process with rlimits,
  namespaces and, with `ExecOptions::fs`, a private root. It has no
  seccomp filter and no Landlock rule. Its isolation is `Process`, which
  the default policy refuses.

So a Mac or a Windows host cannot run `run_code` at all. littleguy refuses a
`[sandbox]` section there. A Linux host without KVM, such as most cloud VMs
and every GitHub runner without the udev rule, gets only the development
backend.

`IsolationLevel` has two values, `Process < MicroVm`. Two decisions read
it:

- `SandboxPolicy::min_isolation` refuses a backend below the floor. The
  default floor is `MicroVm`.
- `SandboxTool::confined` (issue #2990) treats a run as confined only on a
  `MicroVm` with no network. A confined run skips a write approval.

### What Codex does

Codex runs agent commands under a native OS sandbox on each platform. It
has no VM tier.

| Platform | Mechanism |
|---|---|
| macOS | Seatbelt: `/usr/bin/sandbox-exec` with an SBPL profile that starts `(deny default)`. Apple marks the tool deprecated. Codex keeps it "for the foreseeable future". |
| Linux | bubblewrap for a mount and network namespace, plus a seccomp-bpf filter that blocks `connect` and `bind`, and `no_new_privs`. Codex vendors `bwrap` and prefers the system copy. |
| Windows, May 2026 | Two local users, `CodexSandboxOffline` and `CodexSandboxOnline`, made by an elevated setup step. A firewall rule blocks the offline user. A write-restricted token plus an ACL for a synthetic `sandbox-write` SID limits writes to the workspace. The runner starts as the sandbox user through `CreateProcessWithLogonW`. |
| Windows, November 2026 | Moving to Microsoft eXecution Containers (MXC). MXC takes a JSON policy: deny the file system by default, deny external egress, allow host loopback. The move removes the elevated setup and the persistent host state. |

Codex rejected AppContainer at first. AppContainer suits a program with
known, narrow needs, and Codex runs open-ended developer tools against
the user's own checkout. It also rejected integrity labels, which open a
directory to every low-integrity process, and Windows Sandbox, which is a
full VM that Windows Home does not have.

MXC went GA on 2026-10-07. It is MIT licensed, and the Rust SDK is the
`mxc-sdk` crate (1.3.0 on 2026-12-19). Its Windows process container
resolves to a native BaseContainer, or to AppContainer with LPAC, job
objects and firewall rules scoped to the package SID. It also wraps Seatbelt
and bubblewrap on the other systems.

### How a Harvest run differs from a Codex command

A Codex command works in the checkout of the user, with the tools of the
user. A Harvest run is narrower. `ExecPlan` names one runtime, stages its
files in a fresh work directory, and reads back named outputs. The run
needs read access to its interpreter and write access to one empty
directory that Harvest made. That is the shape that AppContainer was built
for, so the reason that Codex rejected it does not apply here.

## Decision

### 1. A third isolation level: `OsSandbox`

`IsolationLevel` becomes `Process < OsSandbox < MicroVm`. The wire name is
`os_sandbox`.

`OsSandbox` means a kernel-enforced policy on the host kernel. The code
cannot read outside an allow list, cannot write outside its work
directory, and has no network unless the policy allows it. A kernel bug
still escapes it. A microVM bug must escape a guest kernel first.

The default floor stays `MicroVm`. An operator lowers it to `os_sandbox`
by name, as `process` is lowered today. `SandboxTool::confined` keeps its
`>= MicroVm` test, so an OS sandbox never skips a write approval. Both
rules keep the current behaviour of every existing configuration.

### 2. One backend per host family

| Backend | Host | Level | Mechanism |
|---|---|---|---|
| `FirecrackerBackend` | Linux with KVM | `MicroVm` | Unchanged. |
| `LinuxSandboxBackend` | Linux | `OsSandbox` | The process executor with `FsIsolation::Pivot`, an empty network namespace, a seccomp-bpf filter and a Landlock rule set. |
| `SeatbeltBackend` | macOS | `OsSandbox` | `sandbox-exec` with an SBPL profile that Harvest generates for each run. |
| `AppContainerBackend` | Windows 10 1809 and later | `OsSandbox` | A per-run AppContainer, a job object and an ACL on the work directory. |
| `ProcessBackend` | Linux | `Process` | Unchanged, for development. |

Each backend implements the `SandboxBackend` trait that exists today. The
request, the policy, the outcome, the stream capture and the output reader
do not change. So history and replay do not change either.

A shared, portable executor core moves out of the Linux-only `exec.rs`. It
stages files, starts the child, captures both streams, enforces the wall
clock and reads the outputs. Each backend adds only its confinement and
its kill.

#### Linux: `LinuxSandboxBackend`

The process executor already has the namespaces and the private root. This
backend adds two layers and turns them on together:

- A seccomp-bpf filter, built before the fork and loaded after the mount
  setup. It refuses `ptrace`,
  `mount`, `umount2`, `pivot_root`, `keyctl`, `add_key`,
  `request_key`, `bpf`, `perf_event_open`, `userfaultfd`, `kexec_*`,
  `init_module`, `open_by_handle_at`, `unshare` and `setns`. With the
  network denied, it also refuses `socket` for each family but `AF_UNIX`.
- A Landlock rule set, where the kernel has one. It allows reads under the
  pivot allow list and writes under the work directory only. Landlock is
  defence in depth inside the mount namespace. A kernel without it runs
  with seccomp alone, and the backend logs that once.

The backend reports `OsSandbox` only when all four layers are on: the
private root, the empty network namespace, seccomp and no-new-privs. A
host that cannot set one of them fails closed with `SandboxUnavailable`.
It never runs at a lower level.

#### macOS: `SeatbeltBackend`

The backend writes an SBPL profile for each run and starts
`/usr/bin/sandbox-exec -f <profile> -- <argv>`. The profile:

- starts with `(deny default)`;
- allows `process-fork`, `process-exec`, `signal` to its own group and
  `sysctl-read`;
- allows `file-read*` under the system paths (`/usr`, `/bin`, `/System`,
  `/Library`, `/private/var/db/dyld`), the runtime paths of the policy
  (such as `/opt/homebrew`) and the work directory;
- allows `file-write*` under the work directory and `/dev/null` only;
- allows `network*` only when the policy is `NetworkPolicy::Allow`.

The home directory of the worker is not on the read list. So the code
cannot read `~/.ssh`, `~/.aws` or a keychain file. This is stricter than
the Codex default, which allows reads everywhere, and it is possible
because the run needs no checkout.

Limits: CPU, file size and open files are rlimits, as on Linux. macOS does
not enforce `RLIMIT_DATA` or `RLIMIT_AS` for a large mapping. A watchdog
reads the physical footprint of each process in the group with
`proc_pid_rusage` and kills the group over `memory_mib`. That is a soft
bound with a sample interval, so the outcome reports the kill as signal 9,
and the guide says so. The run ends with `killpg` on the whole group.

`sandbox-exec` is deprecated but present on every macOS release to date.
Codex and Chromium depend on the same SBPL interface. The backend checks
for the binary at start and fails with a config error when it is missing.

#### Windows: `AppContainerBackend`

The backend uses the `windows` crate and no extra service:

1. Create an AppContainer profile for the run with
   `CreateAppContainerProfile`. No elevation is needed.
2. Create the work directory and add one ACE for the package SID of the
   profile. The directory is new and empty, so the ACL write is fast. This
   avoids the slow ACL walk that Codex reported over a real checkout.
3. Start the child with `PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES`. With
   `NetworkPolicy::Deny`, the container gets no capability, so Windows
   gives it no network, loopback included. With `Allow`, it gets
   `internetClient`.
4. Put the child in a job object, created suspended, before it runs. The
   job sets `JOB_OBJECT_LIMIT_JOB_MEMORY`, the CPU time limit,
   `ActiveProcessLimit` and `KILL_ON_JOB_CLOSE`. So every limit of the
   policy is a hard limit, and no child outlives the run.
5. At the end, close the job, remove the work directory and delete the
   profile. A sweep at start deletes the profiles that a crash left.

A runtime under `C:\Program Files` is readable by `ALL APPLICATION
PACKAGES` already. A runtime elsewhere, such as a Python under a user
profile, needs a read ACE that the operator grants once with an xtask
command. The backend refuses a runtime that the container cannot read, as
a config error at start.

Least-privileged AppContainer (LPAC) is an option of the backend, off by
default. It removes the `ALL APPLICATION PACKAGES` reads, so each runtime
path then needs a grant.

### 3. Auto-selection is an operator choice

A new `SandboxBackendChoice::Auto` picks the strongest backend that the
host supports: Firecracker when `/dev/kvm` opens and the Firecracker
config is present, else the OS sandbox of the host. The policy floor still
applies after the pick. `Auto` is opt-in. An explicit backend name keeps
working, and a missing piece of an explicit backend is a start error, never
a silent fall back.

```mermaid
flowchart TD
  A[backend = auto] --> B{Linux and /dev/kvm and firecracker config?}
  B -- yes --> FC[FirecrackerBackend: micro_vm]
  B -- no --> C{host family}
  C -- linux --> L[LinuxSandboxBackend: os_sandbox]
  C -- macos --> S[SeatbeltBackend: os_sandbox]
  C -- windows --> W[AppContainerBackend: os_sandbox]
  FC --> F{level >= policy floor?}
  L --> F
  S --> F
  W --> F
  F -- yes --> R[SandboxRuntime::new]
  F -- no --> X[start error that names the floor]
```

### 4. Prove what the policy compiler emits, test what the kernel does

Each backend has a pure policy compiler: `ExecPlan` and `SandboxPolicy` in,
an SBPL profile, a seccomp program, a Landlock rule set or an ACL plan
out. The compilers carry the invariants:

- a write rule names only the work directory;
- a network rule appears only under `NetworkPolicy::Allow`;
- a read rule never names the home directory of the worker.

`formal/verus` proves those invariants over the compiler kernels, with
`mirror` markers as for the other proofs. Proptest drives each compiler
with random plans. An escape suite, one per backend, runs on its host in
CI: read `~/.ssh`, write outside the work directory, open a socket, fork
past the process limit, outlive the run. Each attempt must fail. The
Linux and macOS suites run on `ubuntu-latest` and `macos-latest`. The
Windows suite runs on `windows-latest`.

## Options not chosen

- **MXC through `mxc-sdk`.** It is the closest match and Microsoft supports
  it. It also brings `chrono`, which `deny.toml` bans in every Harvest
  crate (ADR 0018), plus `native-tls`, `ureq`, `anyhow` in a library and
  a Hyperlight micro-VM stack on x86_64. Its native BaseContainer path
  needs Windows 11 with the August 2026 update or later. Its own early
  docs said that no profile was a security boundary yet. The AppContainer
  path that it would pick on most hosts is the one this ADR builds
  directly. Revisit when the SDK splits its backends into features and
  drops chrono. An `mxc` backend can then sit beside AppContainer with no
  change to the trait.
- **The Codex May 2026 design (sandbox users and firewall).** It needs an
  elevated setup, stores two user passwords, and leaves accounts and
  firewall rules on the host. Codex is leaving it for those reasons.
- **Windows Sandbox or Hyper-V containers.** A full VM per run, with no
  Windows Home support. A Windows `MicroVm` tier is future work below.
- **bubblewrap on Linux.** The process executor already does what `bwrap`
  does, with no extra binary. Adding seccomp and Landlock to it is smaller
  than shelling out.
- **Landlock alone on Linux.** Codex used Landlock before it moved to
  bubblewrap. Landlock does not hide `/proc` or the network on older
  kernels. It is a second layer here, not the boundary.

## Consequences

- `run_code` works on a Mac, a Windows box and a Linux host without KVM, at
  the `os_sandbox` level, once the operator lowers the floor.
- Nothing changes for a current configuration. The default floor and the
  confinement rule still need a microVM.
- The outcome field `isolation` gains the value `os_sandbox`. An older
  reader parses `isolation` as an enum, so it refuses the new value.
  Upgrade each reader of a sandbox outcome before a worker records one.
  The upgrade guide says so.
- macOS memory is a soft bound. The guide states it, and a policy can
  refuse the Seatbelt backend through the floor.
- The Windows backend adds the `windows` crate to the
  `sandbox-activities` feature on Windows only. A default build gains no
  dependency.
- littleguy maps `backend = "seatbelt"`, `"appcontainer"`, `"linux"` and
  `"auto"` onto these backends at its next engine upgrade. Its `host`
  backend stays as it is, for a throwaway box.

## Future work

- A `MicroVm` tier on macOS through Apple Virtualization.framework, as the
  `apple/container` project does, and on Windows through Hyper-V or the MXC
  micro-VM backend when it leaves experimental status.
- A network allow list through a proxy outside the sandbox, as the Codex
  network proxy does. Today `NetworkPolicy` is deny or allow.

## Plan

One issue each, in this order. Each one ships its spec, its tests and its
docs together.

1. `IsolationLevel::OsSandbox`, the floor and the confinement rule, with
   tests that pin the order and the unchanged defaults.
2. The portable executor core, moved out of `exec.rs`, with no behaviour
   change on Linux.
3. `LinuxSandboxBackend`: seccomp, Landlock and the escape suite.
4. `SeatbeltBackend`: the SBPL compiler, its proof, the memory watchdog
   and the macOS escape suite.
5. `AppContainerBackend`: profile, ACL, job object, the start sweep and the
   Windows escape suite.
6. `SandboxBackendChoice::Auto` and the guide.

## Sources

- OpenAI, "Building the Codex Windows sandbox", 2026-05-13:
  <https://openai.com/index/building-codex-windows-sandbox/>
- OpenAI, "Inside the Codex sandbox", 2026-11-18:
  <https://openai.com/index/inside-the-codex-sandbox/>
- Origin, "MXC internals":
  <https://www.originhq.com/research/mxc-execution-containers-internals>
- Windows Developer Blog, "Windows platform security for AI agents",
  2026-06-02:
  <https://blogs.windows.com/windowsdeveloper/2026/06/02/windows-platform-security-for-ai-agents/>
- `mxc-sdk` on crates.io: <https://crates.io/crates/mxc-sdk>
