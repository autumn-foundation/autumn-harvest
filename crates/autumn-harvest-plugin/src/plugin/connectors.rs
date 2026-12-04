//! Broker connector registration, validation and consumer loops (issue #944).

#[cfg(feature = "connectors")]
use std::collections::HashMap;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest::info::WorkflowInfo;

/// One registered broker connector: a binding plus the source that feeds it.
#[cfg(feature = "connectors")]
pub struct ConnectorRegistration {
    pub(super) binding: std::sync::Arc<crate::connector::SourceBinding>,
    pub(super) source: std::sync::Arc<dyn crate::connector::EventSource>,
    pub(super) config: Option<crate::connector::ConnectorRuntimeConfig>,
}

/// A running connector consumer loop.
#[cfg(feature = "connectors")]
pub struct ConnectorRuntimeHandle {
    pub(super) shutdown: CancellationToken,
    pub(super) handle: JoinHandle<()>,
}

/// Stop every connector consumer loop, cancelling *all* of them before
/// awaiting *any*.
///
/// Cancelling and awaiting one at a time would serialize the drains.
/// Connector *N* keeps consuming while connectors *1..N* finish, so it keeps
/// accruing more in-flight work to drain. Each drain has its own bound
/// ([`ConnectorRuntime::drain_in_flight`](crate::connector::ConnectorRuntime)).
/// Serialized, those bounds *sum*, so N bindings make an N-times-longer
/// shutdown. The messages that late connectors consume meanwhile are the most
/// likely to be hard-stopped at their turn. Cancelling first starts every
/// drain deadline at the same instant. The total is then the slowest
/// connector, not their sum.
#[cfg(feature = "connectors")]
pub async fn stop_connectors(connectors: Vec<ConnectorRuntimeHandle>) {
    let draining: Vec<JoinHandle<()>> = connectors
        .into_iter()
        .map(|connector| {
            connector.shutdown.cancel();
            connector.handle
        })
        .collect();

    for handle in draining {
        if let Err(error) = handle.await
            && !error.is_cancelled()
        {
            tracing::warn!(error = %error, "harvest connector failed during shutdown");
        }
    }
}

/// Whether a `Starts` binding dedupes on broker coordinates (issue #2471).
///
/// That mode stores its claim in the Postgres start-idempotency table
/// (issue #808). SQLite has none, so a redelivery would start a second run.
#[cfg(all(feature = "sqlite", feature = "connectors"))]
pub(super) fn sqlite_coordinate_starts(
    connectors: &[ConnectorRegistration],
    workflows: &[WorkflowInfo],
) -> bool {
    let by_name = workflow_infos_by_name(workflows);
    connectors.iter().any(|connector| {
        let binding = &connector.binding;
        matches!(
            binding.target,
            crate::connector::ConnectorTarget::Starts { .. }
        ) && crate::connector::resolve_idempotency_mode(
            binding.target,
            binding.idempotency_mode,
            by_name.get(binding.target.workflow()).copied(),
        ) == crate::connector::IdempotencyMode::BrokerCoordinates
    })
}

/// Validate the broker bindings (issue #944). Both backends run it before
/// the builder is stashed, because `workflow_infos()` exists only pre-build.
/// A misconfigured binding is a startup panic, never a consumer that
/// silently dispatches nothing.
#[cfg(feature = "connectors")]
#[allow(clippy::too_many_lines)] // One check per rule, moved from `build_postgres`.
pub fn validate_connectors(connectors: &[ConnectorRegistration], builder: &HarvestBuilder) {
    if !connectors.is_empty() {
        let bindings: Vec<_> = connectors
            .iter()
            .map(|c| std::sync::Arc::clone(&c.binding))
            .collect();
        let borrowed: Vec<&crate::connector::SourceBinding> =
            bindings.iter().map(std::sync::Arc::as_ref).collect();
        let dag_names: Vec<String> = builder
            .dag_infos()
            .iter()
            .filter(|d| d.workflow_handler.is_some())
            .map(|d| d.name.to_string())
            .collect();
        // `validate_bindings` takes a slice of values; rebuild one from
        // the Arc'd registrations without cloning the mappers.
        if let Err(e) = crate::connector::validate_bindings_refs(
            &borrowed,
            builder.workflow_infos(),
            &dag_names,
        ) {
            panic!("harvest connector configuration error: {e}");
        }
        // One source per binding. Sharing one across registrations gives
        // each its own `OffsetTracker` over a single client, which loses
        // messages on Kafka and silently splits the queue on SQS.
        let identities: Vec<usize> = connectors
            .iter()
            .map(|r| std::sync::Arc::as_ptr(&r.source).cast::<()>() as usize)
            .collect();
        if let Some((i, j)) = first_shared_source(&identities) {
            panic!(
                "harvest connector bindings '{}' and '{}' share one event source: each \
                 binding gets its own consumer loop and its own offset tracker, so two \
                 loops over one client would split the stream between them -- on Kafka \
                 one tracker can commit past offsets the other has not made durable \
                 (lost on a crash), and on SQS neither target would see every message. \
                 Give each binding its own source. To fan one stream out to two targets, \
                 use two Kafka consumers with distinct group ids, or two SQS queues \
                 behind an SNS topic",
                connectors[i].binding.name, connectors[j].binding.name,
            );
        }
        // The same clash reached a different way. Two *separately
        // constructed* sources over one physical subscription have
        // distinct pointers, so the pointer check cannot see them. They
        // still compete for the same messages. An adapter that declares no
        // identity keeps the pointer check only.
        let subscriptions: Vec<Option<String>> = connectors
            .iter()
            .map(|r| r.source.subscription_identity())
            .collect();
        if let Some((i, j)) = first_shared_identity(&subscriptions) {
            panic!(
                "harvest connector bindings '{}' and '{}' consume the same physical \
                 subscription ('{}'): both receive loops compete for the same messages, \
                 so each binding sees an arbitrary SUBSET rather than the whole stream -- \
                 on SQS every receiver on a queue competes, and on Kafka two consumers in \
                 one group split the partitions between them. To fan one stream out to \
                 two targets, use two Kafka consumers with DISTINCT group ids, or two SQS \
                 queues behind an SNS topic",
                connectors[i].binding.name,
                connectors[j].binding.name,
                subscriptions[i].as_deref().unwrap_or("<unknown>"),
            );
        }
        // Two bindings on DISTINCT subscriptions can feed one logical
        // stream into one target. That is legitimate fan-in across
        // independent brokers, so it is not rejected. On one broker it
        // double-dispatches every message, because the binding name
        // namespaces each idempotency key. So warn once. This runs only
        // after the identity check passed.
        let pairs: Vec<(&str, &str, Option<&str>)> = connectors
            .iter()
            .map(|r| {
                (
                    r.binding.stream.as_str(),
                    r.binding.target.workflow(),
                    r.binding.target.signal_name(),
                )
            })
            .collect();
        if let Some((i, j)) = first_duplicate_stream_target(&pairs) {
            tracing::warn!(
                first = connectors[i].binding.name,
                second = connectors[j].binding.name,
                stream = connectors[i].binding.stream,
                workflow = connectors[i].binding.target.workflow(),
                "two harvest connector bindings consume the same stream into the same \
                 target from different subscriptions: every message is dispatched TWICE \
                 (each binding namespaces its own idempotency key by binding name, so \
                 the two do not dedupe each other). Intentional for fan-in across \
                 independent brokers; otherwise consolidate them or retarget one"
            );
        }
        // Last-wins, so this warning describes the definition the engine
        // will actually execute -- see `workflow_infos_by_name`.
        let target_infos = workflow_infos_by_name(builder.workflow_infos());
        for registration in connectors {
            assert!(
                binding_stream_matches_adapter(
                    &registration.binding.stream,
                    registration.source.stream(),
                ),
                "harvest connector binding '{}' declares stream '{}' but its adapter \
                 consumes '{}': the two must match or the consumer would silently \
                 never deliver anything",
                registration.binding.name,
                registration.binding.stream,
                registration.source.stream()
            );
            // Not fatal: a bounded dedupe guarantee is correct for most
            // deployments, and only the operator knows how far back their
            // broker can replay. But the bound is invisible otherwise, so
            // say it out loud once at startup -- naming the knob that
            // actually governs THIS binding's claim.
            match untuned_dedupe_bound(
                crate::connector::resolve_idempotency_mode(
                    registration.binding.target,
                    registration.binding.idempotency_mode,
                    target_infos
                        .get(registration.binding.target.workflow())
                        .copied(),
                ),
                registration.binding.target,
                builder.start_idempotency_window_config(),
                builder
                    .retention_config()
                    .effective_max_age(registration.binding.target.workflow()),
            ) {
                Some(UntunedDedupeBound::StartIdempotencyWindow) => {
                    tracing::warn!(
                        binding = registration.binding.name,
                        stream = registration.binding.stream,
                        "harvest connector dedupes on broker coordinates, but \
                         `start_idempotency_window` is the 24h default: a redelivery \
                         arriving after the claim is purged would start a SECOND \
                         execution. Size the window to how far back your broker can \
                         replay (Kafka retention / SQS message retention) via \
                         `HarvestBuilder::start_idempotency_window`"
                    );
                }
                Some(UntunedDedupeBound::ExecutionRetention { max_age }) => {
                    tracing::warn!(
                        binding = registration.binding.name,
                        stream = registration.binding.stream,
                        workflow = registration.binding.target.workflow(),
                        retention_secs = max_age.as_secs(),
                        "harvest connector binding's dedupe record lives with its \
                         EXECUTION ROW (a `signals_with_start` claim cascade-deletes \
                         with the run; a `workflow_id` binding passes no claim at all \
                         and dedupes on the reuse-policy attach): retention is the \
                         bound here, NOT `start_idempotency_window`, which this path \
                         never reserves. A redelivery arriving after the run is \
                         collected would start a SECOND execution. Size \
                         `RetentionConfig` for this workflow to at least how far back \
                         your broker can replay"
                    );
                }
                None => {}
            }
            assert!(
                crate::connector::broker_native_dead_letter_is_supported(
                    registration.binding.dead_letter_mode,
                    registration.source.has_native_dead_letter(),
                ),
                "harvest connector binding '{}' asks for broker-native dead-lettering, but \
                 its adapter for stream '{}' reports no dead-letter destination that \
                 abandoning a message feeds, so a poison message would be re-read forever \
                 instead of being quarantined. Kafka has no per-message nack at all. SQS \
                 needs a redrive policy on the queue: add one, or (when the source was built \
                 with `SqsSource::new`, or its `GetQueueAttributes` probe was denied) declare \
                 it with `SqsSourceConfig::has_redrive_policy(true)`. Otherwise drop \
                 `.broker_native_dead_letter()` so poison messages land in \
                 `harvest_connector_dead_letters` instead",
                registration.binding.name,
                registration.binding.stream,
            );
        }
    }
}

/// What bounds a binding's dedupe guarantee, when the operator has probably
/// not weighed that bound (issue #944).
///
/// A binding's dedupe rests on one of two records with *different lifetimes*,
/// so one knob cannot cover both.
#[cfg(feature = "connectors")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UntunedDedupeBound {
    /// A coordinate-keyed `Starts` binding reserves a
    /// `harvest_start_idempotency` row (#808), purged after
    /// `HarvestBuilder::start_idempotency_window` (default 24 h).
    StartIdempotencyWindow,
    /// The dedupe record lives on, or cascades from, the **execution row**.
    /// When retention deletes the run, it deletes the only evidence that a
    /// redelivery was already handled. `start_idempotency_window` governs a
    /// claim table this path never touches, so it does nothing here. Two
    /// bindings land here:
    ///
    /// * `SignalsWithStart`, which persists its key *only* on
    ///   `harvest_signals` (`ON DELETE CASCADE` on its execution) and never
    ///   reserves a start-idempotency claim.
    /// * Any [`IdempotencyMode::WorkflowId`][m] binding, which passes no
    ///   idempotency key at all: dedupe rests entirely on the
    ///   `(workflow_name, workflow_id)` reuse-policy attach against the
    ///   execution row.
    ///
    /// [m]: crate::connector::IdempotencyMode::WorkflowId
    ExecutionRetention {
        /// The effective retention age that bounds the claim.
        max_age: std::time::Duration,
    },
}

/// Resolve which bound — if any — is worth naming at startup for one binding.
///
/// Exactly one shape rides the start-idempotency claim table: a
/// **coordinate-keyed `Starts`** binding. Every other binding rests on the
/// execution row, and retention bounds it. That covers `SignalsWithStart` and
/// any `WorkflowId` binding, which passes no idempotency key at all.
///
/// Returns `None` when the guarantee needs no caveat:
///
/// * A coordinate-keyed `Starts` binding with an explicitly configured window:
///   an explicit value is a considered one.
/// * An execution-row-bound binding with retention **off** (harvest's
///   default). The row and its claim are never deleted. So the dedupe is
///   *unbounded*, which is stronger than the claim-table case.
///
/// An execution-row-bound binding under active retention always reports its
/// bound. Tuning `start_idempotency_window` must not silence it, because that
/// knob does not govern this path. This exists to stop a warning that names
/// the wrong remedy.
///
/// Pure so the decision is unit-testable without capturing `tracing` output.
#[cfg(feature = "connectors")]
pub(super) fn untuned_dedupe_bound(
    mode: crate::connector::IdempotencyMode,
    target: crate::connector::ConnectorTarget,
    configured_window: Option<std::time::Duration>,
    execution_retention_age: Option<std::time::Duration>,
) -> Option<UntunedDedupeBound> {
    match (mode, target) {
        (
            crate::connector::IdempotencyMode::BrokerCoordinates,
            crate::connector::ConnectorTarget::Starts { .. },
        ) => configured_window
            .is_none()
            .then_some(UntunedDedupeBound::StartIdempotencyWindow),
        _ => execution_retention_age
            .map(|max_age| UntunedDedupeBound::ExecutionRetention { max_age }),
    }
}

/// The first pair of registrations that share one event source, if any
/// (issue #944).
///
/// Each registration gets its own [`ConnectorRuntime`][r] and its own
/// `OffsetTracker`. Give the same `Arc<dyn EventSource>` to two of them, and
/// two receive loops run over **one client**. Each has its own view of what is
/// durable.
///
/// On Kafka that is a message-loss hazard. The loops split the stream
/// nondeterministically. One tracker can commit a contiguous mark over offsets
/// that the *other* loop still dispatches. A crash then skips them
/// permanently. On SQS it is a silent fan-out failure. Each message goes to
/// one of the two bindings, so neither target sees the whole queue.
///
/// Callers pass source identities (`Arc::as_ptr` addresses). Plain integers
/// keep the decision unit-testable without sources, as in
/// [`binding_stream_matches_adapter`].
///
/// [r]: crate::connector::ConnectorRuntime
#[cfg(feature = "connectors")]
pub(super) fn first_shared_source(identities: &[usize]) -> Option<(usize, usize)> {
    for (i, id) in identities.iter().enumerate() {
        if let Some(j) = identities[i + 1..].iter().position(|other| other == id) {
            return Some((i, i + 1 + j));
        }
    }
    None
}

/// Index pair of the first two entries that declare the same identity.
///
/// The sibling of [`first_shared_source`] for a *declared* identity, not an
/// object pointer. Two separately constructed sources over one physical
/// subscription have distinct pointers, so the pointer check cannot see them.
/// They still compete for the same messages.
///
/// A `None` entry declares no identity and never matches, not even another
/// `None`. An adapter that cannot name its subscription is no evidence of a
/// clash. A match on absence would reject every pair of custom adapters.
#[cfg(feature = "connectors")]
pub(super) fn first_shared_identity<T: PartialEq>(
    identities: &[Option<T>],
) -> Option<(usize, usize)> {
    for (i, id) in identities.iter().enumerate() {
        let Some(id) = id else { continue };
        if let Some(j) = identities[i + 1..]
            .iter()
            .position(|other| other.as_ref().is_some_and(|o| o == id))
        {
            return Some((i, i + 1 + j));
        }
    }
    None
}

/// Index pair of the first two bindings that consume the same logical
/// `(stream, target)` pair (issue #944).
///
/// Not an error, unlike a shared *physical* subscription. Two independent
/// brokers can expose the same stream name and legitimately feed one workflow,
/// as in active/active or a cluster migration. Only the operator knows which
/// they meant. On ONE broker it double-dispatches every message. Each binding
/// derives its own idempotency key, because the binding name namespaces it.
/// So startup warns once.
///
/// Callers pass `(stream, workflow, signal_name)` triples. Plain tuples keep
/// the decision unit-testable without bindings, as in [`first_shared_source`].
#[cfg(feature = "connectors")]
pub(super) fn first_duplicate_stream_target<'a>(
    pairs: &[(&'a str, &'a str, Option<&'a str>)],
) -> Option<(usize, usize)> {
    for (i, p) in pairs.iter().enumerate() {
        if let Some(j) = pairs[i + 1..].iter().position(|other| other == p) {
            return Some((i, i + 1 + j));
        }
    }
    None
}

/// Index registered workflows by name the way the engine itself resolves them:
/// **last-wins** (issue #944).
///
/// `HandlerRegistry` collapses the builder's `Vec<WorkflowInfo>` into a
/// `HashMap`, so a name registered twice executes under the *last* definition.
/// A `.find()` would be first-wins, and the difference matters. The target's
/// info decides the effective [`IdempotencyMode`][im]. Take a throttled
/// definition followed by a plain one. The runtime dedupes on broker
/// coordinates. A first-wins lookup describes the definition that never runs.
/// It suppresses the 24-hour claim-lifetime warning. The operator then does not
/// know that a late replay can start a second execution.
///
/// One helper so every connector path that reads a target's info agrees by
/// construction rather than by comment.
///
/// [im]: crate::connector::IdempotencyMode
#[cfg(feature = "connectors")]
pub(super) fn workflow_infos_by_name(workflows: &[WorkflowInfo]) -> HashMap<&str, &WorkflowInfo> {
    workflows.iter().map(|w| (w.name, w)).collect()
}

/// Whether a binding's declared stream matches the stream its adapter
/// actually consumes (issue #944).
///
/// A mismatch is silent and total: the consumer connects, polls forever, and
/// delivers nothing, with no error anywhere. Pure so the decision is
/// unit-testable without standing up a whole `Plugin::build`.
#[cfg(feature = "connectors")]
pub(super) const fn binding_stream_matches_adapter(declared: &str, adapter: &str) -> bool {
    // `const fn` cannot use `==` on `&str`.
    let (a, b) = (declared.as_bytes(), adapter.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(feature = "connectors")]
pub fn spawn_connectors(
    registrations: &[ConnectorRegistration],
    api_state: &crate::api::HarvestApiState,
    metrics: &std::sync::Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    workflows: &[WorkflowInfo],
    sink: &std::sync::Arc<dyn crate::connector::DeadLetterSink>,
) -> Vec<ConnectorRuntimeHandle> {
    let mut handles = Vec::with_capacity(registrations.len());

    // Last-wins, matching `HandlerRegistry` and the validation pass -- see
    // `workflow_infos_by_name` for why first-wins is a correctness bug here.
    let by_name = workflow_infos_by_name(workflows);

    for registration in registrations {
        let binding = std::sync::Arc::clone(&registration.binding);
        let info = by_name.get(binding.target.workflow()).copied();
        let runtime = crate::connector::ConnectorRuntime::for_binding(
            std::sync::Arc::clone(&binding),
            std::sync::Arc::clone(&registration.source),
            api_state.clone(),
            std::sync::Arc::clone(metrics),
            info,
        )
        .with_dead_letter_sink(std::sync::Arc::clone(sink));
        let runtime = match registration.config {
            Some(config) => runtime.with_config(config),
            None => runtime,
        };

        let shutdown = CancellationToken::new();
        let cancel = shutdown.child_token();
        let handle = tokio::spawn(async move { runtime.run(cancel).await });
        handles.push(ConnectorRuntimeHandle { shutdown, handle });
    }
    handles
}
