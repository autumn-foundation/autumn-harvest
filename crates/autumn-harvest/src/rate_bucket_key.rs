//! Keys of the dynamic rate-limit buckets.
//!
//! The module needs no database, so each backend builds the same key.

// ---------------------------------------------------------------------------
// Dynamic per-key rate-limit bucket keys (issue #699)
// ---------------------------------------------------------------------------

/// Namespace prefix for a *dynamic* per-key activity rate-limit bucket stored in
/// `harvest_rate_limit_buckets`.
///
/// It differs from a *static* `EnqueueParams::rate_limit_key` and from the
/// throttle bucket prefix (`start-throttle:`). A static key is a bare activity
/// name or an author-supplied `rate_limit_key` string. So a dynamic per-tenant
/// bucket never collides with either.
pub const DYNAMIC_RATE_PREFIX: &str = "dyn-rate";

/// Maximum bytes of one dynamic bucket-key component before a hash replaces it
/// (issue #699, btree-PK safety).
///
/// A component is the normalized expression or the resolved value. The
/// composite key is the PRIMARY KEY of `harvest_rate_limit_buckets`. A huge
/// component can exceed the Postgres btree PK size limit (~2704 bytes). Examples
/// are a giant tenant id or a non-scalar field serialized to JSON in `resolved`.
/// A very long dot-path or hand-built `ActivityInfo.rate_limit_key` does the
/// same in the expression. The enqueue transaction then aborts in a retry loop
/// and wedges the workflow. Bounding *both* components keeps the composite key
/// provably under that limit (≤ ~530 bytes). Ordinary short values stay
/// human-readable.
const MAX_KEY_COMPONENT_LEN: usize = 256;

/// Bound one dynamic-key component to [`MAX_KEY_COMPONENT_LEN`] bytes (issue #699).
///
/// The literal and hash encodings are **structurally disjoint**, so a literal
/// value never coincides with a hash encoding (issue #699 review):
///
/// - A value within the bound is emitted as a **length-tagged literal**:
///   `L{byte_len}:{value}` (starts with `L`, self-delimiting).
/// - A longer value is replaced with a deterministic, **collision-resistant
///   SHA-256** digest: `H{64hex}` (starts with `H`, fixed 65 bytes).
///
/// The digest is the full 256-bit SHA-256 of the component's UTF-8 bytes,
/// hex-encoded. It is a *cryptographic* digest, not the 64-bit `seahash` used
/// before. The component is tenant-influenced input: a resolved per-execution
/// value, or a hand-built `ActivityInfo.rate_limit_key`. Two oversized values
/// that share a 64-bit digest would silently share a `dyn-rate` bucket. The
/// `L`/`H` tags fix *format* collisions, not *digest* collisions. SHA-256 makes
/// a digest collision infeasible, so distinct oversized components get distinct
/// buckets in practice.
///
/// The `L`/`H` first-byte tags make the two forms provably disjoint. Take a
/// short literal that is a 65-byte string: `H`, then 64 hex characters. It
/// encodes to `L65:H…`, which never equals a hash encoding `H…`. Without the
/// tag, `h:{digest}` was itself a valid short literal. A long value with digest
/// `D` and the short literal `h:{D}` then gave the same component. That is
/// cross-tenant bucket sharing without a hash collision. Both the expression
/// and the resolved value use this bound, so neither can blow the composite PK
/// size. The composite key is also injective, because each component is
/// self-delimiting: an `L{len}:{len-bytes}` literal or a fixed-width `H{64hex}`
/// hash.
pub(crate) fn bound_key_component(component: &str) -> String {
    if component.len() > MAX_KEY_COMPONENT_LEN {
        use sha2::{Digest, Sha256};
        use std::fmt::Write as _;
        let digest = Sha256::digest(component.as_bytes());
        let mut out = String::with_capacity(1 + 64);
        out.push('H');
        for b in digest {
            let _ = write!(out, "{b:02x}");
        }
        out
    } else {
        format!("L{}:{}", component.len(), component)
    }
}

/// Marker for the *resolved-value* component of an unresolved dynamic bucket key.
///
/// It applies when `resolve_concurrency_key` returns `None`: a missing field,
/// null, or non-object input.
///
/// Every [`bound_key_component`] output begins with `L` or `H`, so this marker
/// is structurally disjoint from all of them. The *unresolved* fallback bucket
/// `dyn-rate:{expr}:U` thus never coincides with a *resolved* bucket. This
/// includes `dyn-rate:{expr}:L0:`, a legitimately resolved **empty-string**
/// tenant (`Some("")`). The previous `.unwrap_or_default()` at the call site
/// collapsed two values onto the same `L0:` bucket. One is `None` (unresolved
/// / missing / malformed input). The other is `Some("")` (a real empty-string
/// tenant). That cross-throttled malformed/missing executions against a
/// legitimate empty tenant (issue #699, worker.rs:4720).
const UNRESOLVED_RESOLVED_MARKER: &str = "U";

/// Build the token-bucket key for a *dynamic* per-key activity rate limit
/// (issue #699).
///
/// The key is `dyn-rate:{expr_component}:{resolved_component}`. It names both
/// the dot-path *expression* and the resolved per-execution *value*.
/// Activities that declare the same expression share one bucket per resolved
/// value. This matches the static limiter's "same key → shared bucket → must
/// agree on rps" rule. Distinct tenants get independent buckets.
///
/// `resolved` is `None` when the key expression does not resolve: missing,
/// null or non-object input. It encodes as the distinct
/// [`UNRESOLVED_RESOLVED_MARKER`] (`U`). That gives one shared fallback bucket
/// per expression (`dyn-rate:{expr}:U`), so an unkeyed execution stays bounded.
/// That unresolved bucket is **distinct** from `Some("")`, a legitimately
/// resolved empty-string tenant under `L0:` (`dyn-rate:{expr}:L0:`). The
/// `U`/`L`-tag disjointness stops a malformed or missing input from
/// cross-throttling a real empty-string tenant (issue #699).
///
/// The key strips a leading `input.` from `key_expr` (issue #699 review).
/// `resolve_concurrency_key` treats `"input.tenant_id"` and `"tenant_id"` as the
/// same field, so the two spellings must resolve to the same bucket. The strip
/// mirrors the strip in the builder's dynamic-key validation.
///
/// *Both* the normalized `expr` and the `resolved` value are byte-length-bounded
/// ([`MAX_KEY_COMPONENT_LEN`], via [`bound_key_component`]). A stable,
/// collision-resistant SHA-256 digest replaces a component over the bound. So
/// an oversized resolved tenant id never blows the btree PK size limit and
/// wedges the enqueue transaction. Nor does a very long dot-path or hand-built
/// `ActivityInfo.rate_limit_key` expression. The byte-length check matches the
/// byte-based Postgres btree PK limit. It is O(1) on the hot enqueue path.
/// With both components bounded, the composite key is provably
/// ≤ ~530 bytes, whatever the macro or a hand-built `ActivityInfo` supplies.
///
/// The key is **injective by construction**. [`bound_key_component`] emits the
/// `expr` component as a length-tagged literal `L{len}:{bytes}` or a
/// fixed-width hash `H{64hex}`. The literal is self-delimiting: after the `L`,
/// the decimal `len` up to the next `:` says how many bytes follow. The
/// `resolved` component is the same (`Some`) or the single-byte
/// [`UNRESOLVED_RESOLVED_MARKER`] (`U`, for `None`). The `L`/`H`/`U` first-byte
/// tags are structurally disjoint. So:
///
/// - a literal value equal to a hash's encoding never collides with that hash;
/// - an unresolved `U` bucket never collides with a resolved `L`/`H` bucket,
///   such as the `L0:` of `Some("")`;
/// - a `:` inside `expr` or `resolved` never splits ambiguously. A dot-path can
///   address a JSON key that contains `:`.
///
/// The pair `(expr, resolved)` maps to exactly one key and back, hashed or not.
/// Without this encoding, `key="a"` + resolved `"b:c"` and `key="a:b"` +
/// resolved `"c"` both flatten to `dyn-rate:a:b:c`. Two distinct exprs then
/// share one bucket. Their rps configs are validated independently and can
/// differ, so they collide first-writer-wins.
#[must_use]
pub fn dynamic_rate_bucket_key(key_expr: &str, resolved: Option<&str>) -> String {
    let expr = key_expr.strip_prefix("input.").unwrap_or(key_expr);
    // The expr component is self-delimiting (`L{len}:{bytes}` or `H{64hex}`);
    // the resolved component is either the same (`Some`) or the disjoint
    // single-byte `U` marker (`None`, unresolved). `None` (missing/null/
    // non-object input) is kept DISTINCT from `Some("")`. That is a
    // legitimately-resolved empty-string tenant, which encodes as `L0:`. So
    // the two never share a bucket (issue #699). The whole composite
    // key stays injective (the `L`/`H`/`U` first-byte tags are disjoint).
    let resolved_component = resolved.map_or_else(
        || UNRESOLVED_RESOLVED_MARKER.to_string(),
        bound_key_component,
    );
    format!(
        "{DYNAMIC_RATE_PREFIX}:{}:{}",
        bound_key_component(expr),
        resolved_component,
    )
}
