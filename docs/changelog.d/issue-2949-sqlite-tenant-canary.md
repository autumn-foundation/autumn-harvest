### Added

- SQLite plugin with a Harvest per tenant: each open tenant file runs the
  synthetic canary probes. A probe is no wake deadline, so it never opens
  a closed tenant. `GET {api}/tenants/{key}/admin/canary` reports the
  probes of one tenant file.
