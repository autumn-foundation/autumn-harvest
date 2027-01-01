### Added

- `test-mutants.yml` runs mutants against the changed database tests of a pull
  request, on a hosted runner. It says whether the new tests catch a fault that
  the old ones miss. It only reports. `docs/testing/test-mutants.md` has the
  rules and the limits.
- `.cargo/mutants.toml` leaves out the `HarvestResult::new(...)` mutants. They
  never compile.
