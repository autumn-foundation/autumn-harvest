# Upgrading: `autumn-web` 0.12

`autumn-harvest-plugin` now needs `autumn-web` 0.12. That release moves
every framework TLS config to the `aws-lc-rs` provider, with post-quantum
key exchange first (autumn#3881). Harvest needs no other part of it. This
page lists what an app must change.

---

## 1. Bump `autumn-web` with Harvest

The public API of the plugin holds `autumn-web` types, so Cargo treats 0.11
and 0.12 as different crates.

1. Bump your own `autumn-web` entry to `"0.12"` in the same change as the
   Harvest crates.
2. Check that `cargo tree -i autumn-web` shows one version.

An app on `autumn-web` 0.11 does not compile: `HarvestPlugin` implements
the 0.12 `Plugin` trait. `HarvestPlugin` also declares the range `0.12`.

No other crate that an app names moves with it. `diesel`, `diesel-async`,
`libsqlite3-sys` and `jiff` stay at the versions of `autumn-web` 0.11.
`autumn-web` 0.12 adds `jsonwebtoken` 12 and `rsa` 0.10 to the tree.
Harvest 0.12.0 moves `rusqlite` to 0.43 on its own. See the
[0.12.0 upgrade guide](0.12.0.md).

## 2. Code that the bump can break

- **`autumn_web::tenancy::CURRENT_TENANT`** holds an
  `Option<autumn_web::tenancy::TenantId>`, not an `Option<String>`. Call
  `TenantId::as_str` or `TenantId::into_string` where you read it.
  `with_tenant` takes `impl Into<TenantId>`, so a `String` still works
  there. `autumn_web::tenancy::Tenant` wraps a `TenantId`.

Harvest code needs no change. The durable route reads the tenant through
`TenantId::into_string`.

## 3. Behavior changes

- **Inbound TLS offers post-quantum key exchange (issue #2868).** The
  `[server.tls]` listener, the management API on it, mTLS and HTTP/3 offer
  `X25519MLKEM768` first. A client without ML-KEM still connects, so no
  client breaks. `[server.tls] key_exchange = "post_quantum_only"` refuses
  a client that offers no ML-KEM group. See
  [Post-quantum inbound TLS](../security-posture.md#post-quantum-inbound-tls-issue-2868).
- **The framework TLS clients use `aws-lc-rs`.** The Postgres pool TLS,
  the outbound HTTP clients, ACME renewal, mail and the Redis cache of
  `autumn-web` offer `X25519MLKEM768` first. A build with one of those
  features needs cmake and a C compiler. Harvest needs both already for
  its own `pq-tls` feature.
- **`autumn-web` can install the process crypto provider.** Its mail, ACME
  and Redis clients install the `autumn-web` provider when no provider is
  installed. That provider prefers `X25519MLKEM768`, but it accepts a
  classical group. Under `[harvest.tls] key_exchange = "require-pq"`,
  Harvest logs an error when the process provider is not the Harvest one.
  See [Requiring post-quantum key exchange](../security-posture.md#requiring-post-quantum-key-exchange-issue-2866).

## 4. Deploy order

The bump adds no migration. A rolling deploy needs no special order.

Set `[server.tls] key_exchange` only after the roll. `autumn-web` 0.11 does
not know the key. It never applies it, and its strict config check can stop
the boot.
