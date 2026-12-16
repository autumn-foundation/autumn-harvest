//! The shard choice of a workflow start.
//!
//! Every start surface of the Postgres plugin calls [`plan_start_shard`]. A
//! second backend calls it too, so a run lands on the same shard whichever
//! backend or route starts it.

use crate::shard::{ShardPlacement, ShardPlacementError, ShardRouter};
use crate::types::ShardId;

/// The most ids a start mints to find one that hashes to its target shard.
///
/// The cap is a safety backstop only. See the mint comment in
/// [`plan_start_shard_with`].
pub const MINT_CAP: u32 = 10_000;

/// What a start knows when it chooses its shard.
#[derive(Debug, Clone, Copy)]
pub struct StartPlacementInput<'a> {
    /// The workflow type of the run.
    pub workflow_name: &'a str,
    /// The workflow id that the caller sent. `None` makes the start mint one.
    pub workflow_id: Option<&'a str>,
    /// The request idempotency key, if the start has one.
    pub idempotency_key: Option<&'a str>,
    /// The placement that the caller asked for.
    pub placement: &'a ShardPlacement,
}

/// The shard choice of a start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartShardPlan {
    /// The shard that holds the run, and its dedup claim.
    pub shard: ShardId,
    /// The workflow id of the run: the caller id, or a minted one.
    pub workflow_id: String,
    /// Whether a fresh start may place new work on `shard`.
    ///
    /// The plan computes it, and the caller enforces it after the
    /// committed-replay probe. A retry of a committed keyed start must still
    /// read its claim on a pinned shard that an operator drained after the
    /// first delivery.
    pub pin_is_writable: bool,
    /// Whether the mint reached [`MINT_CAP`] with no id on `shard`.
    pub mint_exhausted: bool,
}

/// Choose the shard of a start, and mint its workflow id if it has none.
///
/// An explicit placement wins over both hash routes. With no placement, a
/// keyed start with no workflow id routes by the key, and every other start
/// routes by `(workflow_name, workflow_id)`. A keyed or pinned start with no
/// workflow id then mints an id that hashes to the chosen shard. The comments
/// in [`plan_start_shard_with`] hold the rationale of each rule.
///
/// # Errors
///
/// Returns [`ShardPlacementError`] for an unknown pinned shard, or for a
/// blank or undeclared residency key. It never re-hashes such a start.
pub fn plan_start_shard(
    router: &ShardRouter,
    input: &StartPlacementInput<'_>,
) -> Result<StartShardPlan, ShardPlacementError> {
    plan_start_shard_with(router, input, || uuid::Uuid::new_v4().to_string())
}

/// [`plan_start_shard`] with a caller-supplied id minter.
///
/// A test passes a deterministic minter. Production code calls
/// [`plan_start_shard`], which mints a random UUID v4.
///
/// # Errors
///
/// The same as [`plan_start_shard`].
pub fn plan_start_shard_with(
    router: &ShardRouter,
    input: &StartPlacementInput<'_>,
    mut mint: impl FnMut() -> String,
) -> Result<StartShardPlan, ShardPlacementError> {
    let StartPlacementInput {
        workflow_name,
        workflow_id,
        idempotency_key,
        placement,
    } = *input;
    let explicit_workflow_id = workflow_id.is_some();
    let mut workflow_id = workflow_id.map_or_else(&mut mint, str::to_owned);

    // A request-scoped `idempotency_key` routes by the KEY (rendezvous over `(workflow_name,
    // idempotency_key)`), but ONLY when the `workflow_id` was auto-generated (omitted). Then there
    // is no stable business identity to preserve. The per-request `workflow_id` varies per retry.
    // Routing by `workflow_id` would scatter same-key retries across shards in a multi-shard
    // deployment. Each shard would get its own `harvest_start_idempotency` claim row and its own
    // execution, which defeats dedup. Routing by the key co-locates them.
    //
    // When the caller supplies an EXPLICIT `workflow_id`, route by `workflow_id` instead. An
    // explicit `workflow_id` is a stable business identity. Routing by it *also* co-locates
    // same-key retries, because the `workflow_id` is constant across them. It also keeps the start
    // on the shard that owns `(workflow_name, workflow_id)`. The reuse-policy matrix and the
    // shard-local `(name, workflow_id)` uniqueness invariant depend on that. Routing a
    // keyed-and-explicit start by the key would land it on the key-derived shard. There
    // `start_or_load_workflow_execution` cannot see an existing `(name, workflow_id)` run on the
    // `workflow_id`-derived shard. That silently breaks `RejectDuplicate` / `AllowDuplicate` and
    // the uniqueness invariant.
    //
    // This branch resolves a routing tension (see docs/getting-started/06-idempotency.md). Always
    // routing by key creates a duplicate run for explicit-`workflow_id` starts. Always routing by
    // `workflow_id` breaks dedup for auto-generated ids. The two cannot coexist under the
    // shard-local, no-cross-shard-probe scope. Consistency caveat: for keyed dedup to converge, a
    // client must supply a consistent `workflow_id` across retries of the same delivery (same
    // value, or consistently omitted). A retry that changes its explicit `workflow_id` is not a
    // retry of the same delivery. It can route to a different shard.
    //
    // An explicit placement (`shard_id` or `residency_key`) OVERRIDES both hash routes below.
    // Residency is a hard placement contract: a tenant's state must land on its designated
    // database. So it outranks the keyed-dedup co-location heuristic, which is only an optimisation
    // for finding the claim row. `Auto` (the default, and the only possibility when neither field
    // is sent) leaves the two hash routes in charge.
    let shard = match (placement, idempotency_key) {
        (ShardPlacement::Auto, Some(key)) if !explicit_workflow_id => {
            router.pick_for_idempotency_key(workflow_name, key)
        }
        (ShardPlacement::Auto, _) => router.pick_for_new_workflow(workflow_name, &workflow_id),
        _ => {
            // Resolve WITHOUT the writable check here. The committed-replay probe of the caller
            // also reads this shard, and writability is a fresh-start-only concern. Enforcing it
            // now would make a retry of an already-committed keyed start return `400` instead of
            // its mandated `200` no-op. The only cause would be that the operator started draining
            // the pinned shard in between. That rejects work that creates nothing. The caller runs
            // the writable check after the probe, on the genuine fresh-start path. Every other
            // validation (unknown shard, undeclared residency key, blank key) still rejects here.
            // So an unresolvable placement can never fall through to a silent re-hash.
            router.resolve_placement_for_lookup(placement, workflow_name, &workflow_id)?
        }
    };
    let pin_is_writable = placement.is_auto() || router.is_writable(shard);

    // A keyed start that OMITS `workflow_id` gets an auto-generated one. Per the routing rule
    // above, the start routes by the KEY onto `shard`. But a random auto-generated `workflow_id`
    // hashes via `pick_for_new_workflow` to a possibly DIFFERENT shard than `shard` (the
    // key-shard). A later request may then use the RETURNED `workflow_id` explicitly. Examples are
    // a client that echoes the response's `workflow_id`, or a fresh no-key `RejectDuplicate` start
    // on that id. It routes via `pick_for_new_workflow` to the `workflow_id`-shard and cannot see
    // the execution, which lives on the key-shard. It then creates a SECOND active run with the
    // same `workflow_id`. That breaks the shard-local `(workflow_name, workflow_id)` uniqueness
    // invariant.
    //
    // So mint the auto-generated `workflow_id` by bounded rejection sampling until it hashes to the
    // key-shard. Its later explicit reuse then routes to the shard the execution lives on. Both
    // `pick_for_new_workflow` and `pick_for_idempotency_key` apply the writable-subset redirect, so
    // `shard` is comparable. Single-shard (default) converges on the first candidate, because
    // `pick_for_new_workflow` returns the one shard. Multi-shard converges in ~N expected
    // iterations (cheap seahash). The cap is a safety backstop only. Explicit client-chosen
    // `workflow_id`s (routed by `workflow_id`, subject to the documented consistency caveat) and
    // the no-key path skip this loop.
    //
    // The SAME rejection sampling applies to an explicitly PINNED start whose `workflow_id` was
    // auto-generated, for the identical reason. A pin moves the run off its hash-derived shard. A
    // later request that reuses the RETURNED `workflow_id` without repeating the pin would route by
    // hash to a different shard. It would miss the execution and create a second active run under
    // the same `workflow_id`. Minting the id onto the pinned shard closes that hole for every
    // auto-generated id. The pinned shard is always in `writable_shards` (`resolve_placement`
    // rejects a drained shard), so `pick_for_new_workflow` can return it and the loop converges.
    //
    // The hole CANNOT be closed for an EXPLICIT caller-chosen `workflow_id`, because the id is the
    // caller's business identity and cannot be re-minted. For that case the caller must pin
    // consistently across every start for a given `workflow_id`. That is the same consistency
    // contract as keyed dedup. See `docs/sharding.md`.
    //
    // `pin_is_writable` gates the loop. `pick_for_new_workflow` applies the writable-subset
    // redirect, so it can NEVER return a drained shard. Without this guard a pin at a drained shard
    // would spin the full `MINT_CAP` and warn. The fresh-start path would reject the start moments
    // later anyway. A dedup hit never uses the minted id (it returns the original execution), so
    // skipping the mint costs nothing.
    //
    // A reserved (cell) shard is writable, but unpinned placement never picks it. No minted id can
    // hash there, so the loop skips it. A cell tenant must pin every start, as ADR 0004 states.
    let mut mint_exhausted = false;
    if (idempotency_key.is_some() || !placement.is_auto())
        && !explicit_workflow_id
        && pin_is_writable
        && router.accepts_unpinned(shard)
    {
        let mut attempts = 0_u32;
        while router.pick_for_new_workflow(workflow_name, &workflow_id) != shard {
            attempts += 1;
            if attempts > MINT_CAP {
                tracing::warn!(
                    workflow_name = %workflow_name,
                    shard = ?shard,
                    "could not mint a workflow_id on the target shard after {attempts} attempts; using last candidate"
                );
                mint_exhausted = true;
                break;
            }
            workflow_id = mint();
        }
    }
    Ok(StartShardPlan {
        shard,
        workflow_id,
        pin_is_writable,
        mint_exhausted,
    })
}
