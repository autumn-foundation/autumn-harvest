## Phase 5 — keyed digests of the write ledger (issue #3070)

Part of epic #2972, phase 5 (write ledger export). The new pure module
`autumn_harvest::ledger_digest` computes each digest of the opt-in write
ledger as an HMAC-SHA256 under a random per-execution key, never as a plain
SHA-256 (R29). It builds without the `db` feature, so the Postgres store and
the SQLite store share the same digest bytes.

- `LedgerKey` comes only from the operating system RNG. It has no byte
  constructor, no byte accessor and no `Clone`. Its bytes clear on drop, and
  `Debug` prints a placeholder. Two `compile_fail` doctests pin this.
- `LedgerKey::digest` computes
  `HMAC(key, "harvest-write-ledger-digest-v1" || u8 len role || role || u64be len value || value)`.
  A `DigestRole` is 1 to 64 bytes of `a-z`, `0-9` and `_`.
- `LedgerDigest` is a 32-byte newtype. Its `==` runs in constant time.
- `LedgerKey::seal` and `SealedLedgerKey::unseal` apply the recorded seal
  `key XOR HMAC(root, "harvest-write-ledger-seal-v1" || execution uuid)`
  under an operator-held `LedgerRoot`. So a store keeps only sealed keys.
- The domain tags differ from the audit chain tags, and no tag is a prefix
  of another.

No new `WorkflowEvent` variant, no migration, no SQL and no patch id. The
module has no caller yet. Later phase 5 tickets store, export and destroy the
keys on both backends.

Tests: 18 unit tests in `ledger_digest.rs`, among them
`a_ledger_digest_differs_from_plain_sha256` (red first against a plain
SHA-256 stub), a formula test, a pinned vector checked against an
independent HMAC, seal round trips and `Debug` redaction.
