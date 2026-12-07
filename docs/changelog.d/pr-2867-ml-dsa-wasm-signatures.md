## Post-quantum publisher signatures for WASM modules (issue #2867)

Part of epic #2870.

- A worker can trust ML-DSA-87 (FIPS 204) publisher keys beside Ed25519
  keys, with `HarvestBuilder::wasm_trusted_ml_dsa_publisher_key`. The keys
  come from `aws-lc-rs`, the audited backend of the post-quantum TLS.
- Two new signature forms: `mldsa87:<hex>`, and the composite
  `ed25519+mldsa87:<ed25519 hex>.<ml-dsa hex>`. New signing helpers are
  `wasm_signing::sign_wasm_module_ml_dsa` and
  `wasm_signing::sign_wasm_module_composite`. `MlDsaSigningKey` generates
  a seed and derives a key from it.
- `HarvestBuilder::wasm_signature_requirement` takes a
  `SignatureRequirement`. The default `Any` keeps every Ed25519 signature
  valid. `MlDsa` refuses an Ed25519-only module. `Composite` accepts only a
  module that both algorithms signed.
- Both new forms sign a v2 message with the new domain
  `harvest-wasm-module-v2` and the scheme tag. So an old signature cannot be
  replayed as a new one, and a composite cannot be stripped to one part.
- `WasmTrustPolicy::from_config` builds a policy from a `WasmTrustConfig`.
  `from_public_keys` is unchanged.

**API changes.** `WasmSignatureError` gains `SchemeRefused`, and its
`Malformed` message changes. `HarvestBuilderError` gains
`WasmTrustedMlDsaKeyInvalid` and `WasmSignatureRequirementUnmet`. The
`wasm-activities` feature now builds `aws-lc-rs`, which the lockfile already
holds through `rustls`.

No migration. The `signature` column is `TEXT`, so it holds each form.

The publisher guide in `docs/security-posture.md` covers key generation,
signing, and rotation from Ed25519.
