## Agent: the reversibility class of each native built-in tool (issue #2990)

Part of epic #2972, phase 0 ("agree the types"). This change adds
declarations only. No runtime path reads them yet, and no recorded byte
changes.

Each native built-in now declares its row of section 5.4 of
`docs/design/DESIGN-2972-0-types.md`, through the `Tool` methods of issue
#2985:

- **`load_skill`** and **`swarm_board`**: `(ReadOnly, Clean)`,
  idempotent and retriable, on the `HarnessVerified` list.
- **`memory`** (the memory store tool): `(Internal, Residue)`, idempotent
  and retriable, on the trusted R list. The clamp reads the class as
  `Irreversible` until phase 3.
- **`swarm_post`** and **`swarm_submit`**: `(Write, Irreversible)`,
  idempotent and not retriable.
- **`swarm_claim`**: `(Write, Residue)`, neither idempotent nor retriable.
- **`swarm_renew`**: `(Write, Irreversible)`, neither idempotent
  nor retriable, on the Local-by-name list. A repeat sets the lease end again. The derivation gives it no role from the name.
- **`swarm_release`**: `(Write, Irreversible)`, idempotent and retriable,
  on the trusted R list.
- **`SandboxTool`**: a microVM with no network is `(Internal, Clean)`,
  confined, and neither idempotent nor retriable. A repeat runs the code
  again on the mounted workspace. Any other sandbox is `Irreversible`, on a
  `CapabilityDerived` basis.

`autumn_harvest_agent::reversibility` adds the fixed lists
`HARNESS_VERIFIED`, `TRUSTED_RETRIABLE` and `LOCAL_BY_NAME`,
`local_by_name` and `declared_class`. `declared_class` derives the
`CallClass` that a tool declares. Only a tool with a `Confined` value of
its own, or a built-in on `HARNESS_VERIFIED`, gets `HarnessVerified`.
Only a built-in on `TRUSTED_RETRIABLE` that declares both `retriable` and
`idempotent` records `retriable`. A workspace tool that is not confined
never gets `HarnessVerified`, and with a class below `Irreversible` it gets
at best `Declared`.

The sealed markers now name the concrete type of the tool that built them,
and a `Builtin` marker also names its list entry. An app tool that copies a
built-in name, wraps a built-in and forwards its marker, or renames a
sandbox gains no trust. For that check, `Tool` now has `Any` as a
supertrait, so each tool type is `'static`. A tool behind `Arc<dyn Tool>`
already was. `skill::load_skill_tool` returns the built-in `load_skill`
tool.

Tests: the new `tests/agent_reversibility.rs` checks each built-in row:
scope, class, clamped class, basis, both declared flags, the recorded
retriable flag and the role. It also checks that an app tool named like a
built-in and a wrapper of a built-in gain no trust, that only a microVM
sandbox with no network is confined, and that an unconfined `Clean`
workspace tool gets at best `Declared`.
