## Operator policy to require post-quantum TLS key exchange (issue #2866)

Part of epic #2870. It builds on the hybrid key exchange of #2865.

- New `[harvest.tls] key_exchange` setting, `prefer-hybrid` (the default) or
  `require-pq`, with the environment variable
  `AUTUMN_HARVEST_TLS__KEY_EXCHANGE`. An unknown value or key stops the boot.
- `require-pq` refuses each classical group on every client that Harvest
  opens: Postgres, Redis, the plugin and CLI HTTP clients and the agent model
  providers. A classical-only server fails the handshake with an error that
  names the policy.
- `autumn_harvest::pq_tls::set_policy` changes the policy for every later
  handshake of the process, with no restart. Each key exchange group is
  wrapped in a gate that reads the policy when the exchange starts, because
  `reqwest` and `redis` read a process default provider that rustls installs
  once.
- The gate also withdraws the X25519 part of the hybrid share under
  `require-pq`. Without that, an X25519-only server could accept that part
  with no `HelloRetryRequest`.
- `autumn_harvest::pq_tls::kx_stats` counts the completed post-quantum and
  classical exchanges and the refusals, so an operator finds the servers that
  still fall back before turning on `require-pq`.

Tests: in-memory handshakes prove that `require-pq` refuses a `secp384r1`-only
server, an X25519-only server and a TLS 1.2-only server, and still connects
to a hybrid server. `prefer-hybrid` connects to classical servers and counts
them. A policy change reaches the next handshake of an existing provider.
Config tests cover TOML, the environment override, and the refusal of an
unknown value and an unknown key.
