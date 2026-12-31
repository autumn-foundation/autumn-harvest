### Added

- `harvest dag` commands for stored DAGs (issue #3269): `check`, `publish`,
  `published`, `versions`, `show`, `activations`, `activate`, `rollback`
  and `run`. A document file is JSON or YAML. Without `--expected`,
  `publish --activate` and `activate` read the active version first, so
  the swap still refuses a concurrent move. See `docs/stored-dags.md`.
