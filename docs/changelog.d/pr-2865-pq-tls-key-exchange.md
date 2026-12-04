## Post-quantum TLS key exchange for every client Harvest opens (issue #2865)

Epic #2870 moves the public surfaces to post-quantum cryptography, after the
NSA advisory of 2 December 2026. This is its first change.

- New `autumn_harvest::pq_tls` module, behind the new `pq-tls` feature. The
  `tls` feature turns it on. It builds the `aws-lc-rs` rustls provider with
  the key exchange groups `X25519MLKEM768`, `MLKEM1024`, `X25519`,
  `secp256r1` and `secp384r1`, in that order.
- `pg_tls`, `harvest migrate`, the Redis adapter, the plugin HTTP client,
  the agent model providers, the CLI HTTP client and the standalone-runner
  acceptance test use it. No workspace crate selects the `ring` provider any
  more.
- A peer without ML-KEM falls back to a classical group through a
  `HelloRetryRequest`, so no existing server breaks.
- **Build change:** `aws-lc-rs` needs cmake and a C compiler. The `ring`
  provider has no post-quantum group.
- The agent `anthropic` and `openai` features no longer add a direct `rustls`
  dependency. They turn on `autumn-harvest/pq-tls`.

Tests: in-memory handshakes against a server that offers only
`X25519MLKEM768`, only `MLKEM1024`, every group, and only `secp384r1`. Each
asserts the negotiated group. A guard test fails on any workspace source that
selects the `ring` provider. It failed on six call sites before the change.
