### Fixed

- `run_code` returns `ErrorKind::Refused` for a request that the sandbox
  policy denies, such as an unknown runtime, a bad path or a limit over its
  ceiling (autumn-foundation/littleguy#656). Before, it returned
  `ErrorKind::Tool`. The harness reads that kind as an unknown outcome, so
  under `Enforce` one bad request held the next `run_code` call for a person.
  A denial of the backend, such as a command that does not start, stays
  `ErrorKind::Tool`. The error text is the same.
