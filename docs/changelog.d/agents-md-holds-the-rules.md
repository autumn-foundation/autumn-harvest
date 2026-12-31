### Changed

- `AGENTS.md` holds each rule for agents. `CLAUDE.md` only imports it with
  `@AGENTS.md`. Agents that read only `AGENTS.md` now get the parity,
  migration and engine invariant rules. `cargo xtask audit root-files` fails
  when a rule lands in `CLAUDE.md`. No rule changed.

### Fixed

- `cargo dev` with `--port 0` takes a new free port when another process
  takes the first one while Postgres starts. Before, the start failed. A port
  that the caller names is still refused when it is taken.
