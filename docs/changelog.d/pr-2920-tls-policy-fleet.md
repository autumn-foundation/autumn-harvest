## Change the TLS key exchange policy across a running fleet (issue #2920)

Part of epic #2870. It builds on the `require-pq` policy of #2866.

- New table `harvest_tls_policy` on the default shard (migration
  `20261206020511_harvest_tls_policy`). It holds one row: the stored policy,
  a revision, the actor and the time of the last change.
- New `GET`, `PUT` and `DELETE /admin/tls/key-exchange-policy`. `PUT` stores
  `prefer-hybrid` or `require-pq`. `DELETE` resets, so the config decides
  again. Both are `Mutating` admin routes, and each request writes a
  `harvest_audit_log` row (`tls.key_exchange_policy.set` or `.reset`).
- A stored policy beats `[harvest.tls] key_exchange`. Each `HarvestPlugin`
  process reads the row every 5 seconds and applies it with no restart. A
  failed read keeps the policy that the process has.
- `GET /admin/config` gains a `tls` key: the policy of the process, its
  config, the stored row and the `kx_stats` counters.
- New counter `harvest_tls_key_exchange_total{class}`, with the classes
  `post_quantum`, `classical` and `refused`. The dispatch sampler sets it
  from `kx_stats`. The metrics-rs adapter and the built-in scrape endpoint
  both export it, and the starter dashboard has a panel for it.
- New `autumn_harvest::pq_tls::store` (`read`, `store`, `refresh`) and
  `pq_tls::set_config_policy`, for an embedder that runs no `HarvestPlugin`.
  A boot path now calls `set_config_policy`, so a reset knows the config.

Tests: a stored `require-pq` reaches a second process within one refresh, and
that process refuses a classical-only server. A reset returns each process to
its config. An unreadable table keeps the last policy. Through the HTTP
router, a viewer and a read token get 403 and nothing changes, a bad body is
an audited 400, and `/admin/config` carries the policy and the counters.
