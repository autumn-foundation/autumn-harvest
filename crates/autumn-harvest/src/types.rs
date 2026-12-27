//! Core identity types for the workflow engine.
//!
//! All IDs are strong newtypes — raw strings and UUIDs never flow through
//! the engine untagged.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// User-provided idempotency key for a workflow execution.
///
/// This is the business-level identifier chosen by the caller (e.g.
/// `"user-123"` or `"order-456"`). It is NOT the run ID. The same
/// `WorkflowId` for the same workflow name should resolve to the same logical
/// workflow start. Until Harvest has a dedicated restart API, an explicit
/// rerun should use a fresh key.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::WorkflowId;
///
/// let id = WorkflowId::new("user-123");
/// assert_eq!(id.as_str(), "user-123");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkflowId(String);

impl WorkflowId {
    /// Creates a new `WorkflowId` from a string-like value.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::WorkflowId;
    ///
    /// let id = WorkflowId::new("my-workflow-123");
    /// ```
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the underlying string slice.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::WorkflowId;
    ///
    /// let id = WorkflowId::new("user-123");
    /// assert_eq!(id.as_str(), "user-123");
    /// ```
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorkflowId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Shard identifier for routing workflow state to a specific database.
///
/// A process running against a sharded Harvest deployment holds one `DbPool`
/// per shard; the `ShardId` picks which pool a given workflow lives in. The
/// first two bytes of each `ExecutionId` encode it. So any holder of an
/// `ExecutionId` recovers the shard in O(1) without a lookup table.
///
/// The reserved sentinel value [`ShardId::UNENCODED`] (`0xFFFF`) is emitted
/// by [`ExecutionId::new`] when the caller has not explicitly picked a shard
/// (tests, replay harnesses, ad-hoc tooling). Routing code treats the sentinel
/// as "fall back to the default shard" rather than a real placement.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::ShardId;
///
/// let shard = ShardId::new(0);
/// assert_eq!(shard.as_i32(), 0);
/// assert_ne!(shard, ShardId::UNENCODED);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ShardId(i32);

impl ShardId {
    /// Reserved shard number signalling "not encoded by the framework".
    ///
    /// Routing layers should treat this value as a request for the
    /// deployment's default shard rather than a literal shard index.
    pub const UNENCODED: Self = Self(0xFFFF);

    /// Create a shard identifier from a numeric value.
    ///
    /// Values in the range `0..=0xFFFE` are valid shard numbers. The value
    /// `0xFFFF` is reserved for the sentinel; constructing one is allowed but
    /// prefer [`ShardId::UNENCODED`] at call sites for clarity.
    #[must_use]
    pub const fn new(id: i32) -> Self {
        Self(id)
    }

    /// The raw integer value of the shard identifier.
    #[must_use]
    pub const fn as_i32(self) -> i32 {
        self.0
    }

    /// Returns the shard number encoded in the two high bytes of a UUID.
    #[must_use]
    pub fn from_uuid(uuid: &Uuid) -> Self {
        let bytes = uuid.as_bytes();
        let raw = u16::from_be_bytes([bytes[0], bytes[1]]);
        Self(i32::from(raw))
    }

    /// Is this the reserved sentinel value?
    #[must_use]
    pub const fn is_unencoded(self) -> bool {
        self.0 == Self::UNENCODED.0
    }
}

impl fmt::Display for ShardId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_unencoded() {
            f.write_str("unencoded")
        } else {
            write!(f, "{}", self.0)
        }
    }
}

/// Unique identifier for a single workflow execution (run).
///
/// Stored as UUID in Postgres. When the framework starts a workflow, the
/// first two bytes of the UUID carry its [`ShardId`]. So any `ExecutionId`
/// resolves back to its database shard in O(1). Values made outside the start
/// path (tests, replay) use the reserved sentinel [`ShardId::UNENCODED`].
/// Routers send the sentinel to the default shard.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::{ExecutionId, ShardId};
///
/// let shard = ShardId::new(3);
/// let id = ExecutionId::new_for_shard(shard);
/// assert_eq!(id.shard(), shard);
///
/// let sentinel = ExecutionId::new();
/// assert_eq!(sentinel.shard(), ShardId::UNENCODED);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct ExecutionId(Uuid);

impl ExecutionId {
    /// Creates a new `ExecutionId` with the [`ShardId::UNENCODED`] sentinel
    /// in its shard bits.
    ///
    /// Callers that know which shard a workflow should live in should use
    /// [`ExecutionId::new_for_shard`] instead. `ExecutionId::new` is retained
    /// for tests, replay harnesses, and other non-production code paths where
    /// shard routing is not meaningful.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::{ExecutionId, ShardId};
    ///
    /// let id = ExecutionId::new();
    /// assert_eq!(id.shard(), ShardId::UNENCODED);
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::new_with_shard_bytes(Uuid::new_v4(), ShardId::UNENCODED)
    }

    /// Create a fresh `ExecutionId` that encodes the given `ShardId` in its
    /// first two bytes.
    ///
    /// The random bits of a UUID v4 fill the remaining 14 bytes so collision
    /// probability is unaffected.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::{ExecutionId, ShardId};
    ///
    /// let id = ExecutionId::new_for_shard(ShardId::new(2));
    /// assert_eq!(id.shard(), ShardId::new(2));
    /// ```
    #[must_use]
    pub fn new_for_shard(shard: ShardId) -> Self {
        Self::new_with_shard_bytes(Uuid::new_v4(), shard)
    }

    fn new_with_shard_bytes(uuid: Uuid, shard: ShardId) -> Self {
        Self(with_shard_bytes(uuid, shard))
    }

    /// Extracts the encoded [`ShardId`] from the first two bytes of the UUID.
    ///
    /// Returns [`ShardId::UNENCODED`] for ids produced by [`ExecutionId::new`]
    /// or sourced from pre-sharding data.
    #[must_use]
    pub fn shard(&self) -> ShardId {
        ShardId::from_uuid(&self.0)
    }

    /// Wraps an existing `Uuid` into an `ExecutionId`.
    ///
    /// The shard bits are preserved as-is; callers that wish to re-home a
    /// UUID should rebuild it via [`ExecutionId::new_for_shard`].
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use uuid::Uuid;
    /// use autumn_harvest::types::ExecutionId;
    ///
    /// let id = ExecutionId::from_uuid(Uuid::new_v4());
    /// ```
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }

    /// Returns the underlying `Uuid` for database storage or serialization.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::ExecutionId;
    ///
    /// let id = ExecutionId::new();
    /// let uuid = id.as_uuid();
    /// ```
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }
}

/// `uuid` with `shard` in its first two bytes.
///
/// An [`ExecutionId`] and an [`ExternalActivityToken`] share this layout.
/// So a router reads the shard of either one with no lookup.
fn with_shard_bytes(uuid: Uuid, shard: ShardId) -> Uuid {
    let raw = u16::try_from(shard.as_i32() & 0xFFFF).unwrap_or(0xFFFF);
    let [hi, lo] = raw.to_be_bytes();
    let mut bytes = *uuid.as_bytes();
    bytes[0] = hi;
    bytes[1] = lo;
    Uuid::from_bytes(bytes)
}

impl Default for ExecutionId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ExecutionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ExecutionId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// A target for an in-workflow external-signal/cancel request (issue #751).
///
/// Two addressing modes:
///
/// - [`ExternalTarget::ExecutionId`] — a specific, immutable execution. Once
///   that execution reaches a terminal state, it stays terminal forever; this
///   is the pre-#751 addressing mode (`ctx.signal_external_workflow`,
///   `ctx.request_cancel_external_workflow`, issue #492).
/// - [`ExternalTarget::WorkflowId`] — a stable `(workflow_name, workflow_id)`
///   business key. It resolves to the run that is *current* **at delivery
///   time**, not at request time. So a continuation started between request
///   and delivery receives the signal/cancel.
///
/// ## Wire format
///
/// Serialized with `#[serde(untagged)]`. A bare `ExecutionId` target
/// round-trips as a plain UUID string. That is byte-for-byte identical to each
/// `ExternalSignalRequested`/`ExternalCancelRequested` event stored before
/// this feature shipped. A `WorkflowId` target serializes as a JSON object
/// (`{"workflow_name": ..., "workflow_id": ...}`). An object never looks like
/// a bare UUID string. So deserialization is unambiguous in any declaration
/// order.
///
/// ## Extending this enum
///
/// `#[serde(untagged)]` tries each variant's `Deserialize` impl in
/// declaration order until one succeeds, with no discriminator field. The
/// current two variants are safe because their wire shapes are structurally
/// disjoint (bare string vs. JSON object). **A future third addressing mode
/// must preserve that disjointness.** A bare UUID string must not satisfy its
/// wire shape. Nor must an object with exactly `workflow_name`/`workflow_id`
/// string fields. A superset or subset overlap mis-routes to the wrong
/// variant. Or it fails with a misleading "expected type" error that names
/// the wrong variant. A new variant needs a round-trip test that proves no
/// collision with the existing two, not just a variant-local test.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::{ExecutionId, ExternalTarget};
///
/// let by_exec: ExternalTarget = ExecutionId::new().into();
/// let by_id = ExternalTarget::from_workflow_id("order_flow", "order-42");
/// assert_ne!(by_exec, by_id);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub enum ExternalTarget {
    /// A specific, immutable execution.
    ExecutionId(ExecutionId),
    /// A stable business key, resolved to the current run at delivery time.
    WorkflowId {
        /// The registered workflow type name.
        workflow_name: String,
        /// The caller-supplied business identifier.
        workflow_id: String,
    },
}

impl ExternalTarget {
    /// Builds a business-key target from a workflow type name and business
    /// identifier.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::ExternalTarget;
    ///
    /// let target = ExternalTarget::from_workflow_id("order_flow", "order-42");
    /// ```
    #[must_use]
    pub fn from_workflow_id(
        workflow_name: impl Into<String>,
        workflow_id: impl Into<String>,
    ) -> Self {
        Self::WorkflowId {
            workflow_name: workflow_name.into(),
            workflow_id: workflow_id.into(),
        }
    }
}

impl From<ExecutionId> for ExternalTarget {
    fn from(id: ExecutionId) -> Self {
        Self::ExecutionId(id)
    }
}

impl fmt::Display for ExternalTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExecutionId(id) => write!(f, "{id}"),
            Self::WorkflowId {
                workflow_name,
                workflow_id,
            } => write!(f, "{workflow_name}:{workflow_id}"),
        }
    }
}

/// Unique identifier for a single activity execution attempt.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::ActivityExecId;
///
/// let id = ActivityExecId::new();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct ActivityExecId(Uuid);

impl ActivityExecId {
    /// Creates a new, random `ActivityExecId` using a v4 UUID.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::ActivityExecId;
    ///
    /// let id = ActivityExecId::new();
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying `Uuid`.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::ActivityExecId;
    ///
    /// let id = ActivityExecId::new();
    /// let uuid = id.as_uuid();
    /// ```
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }

    /// Wraps an existing `Uuid` as an `ActivityExecId`.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl Default for ActivityExecId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ActivityExecId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ActivityExecId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// Unique identifier for a single workflow update invocation.
///
/// Generated when an update request is admitted (validator passed). The
/// `UpdateAdmitted`, `UpdateCompleted`, and `UpdateFailed` events carry it, so
/// any worker can look up the result after a restart.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::UpdateId;
///
/// let id = UpdateId::new();
/// assert!(!id.as_uuid().is_nil());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct UpdateId(Uuid);

impl UpdateId {
    /// Creates a new, random `UpdateId` using a v4 UUID.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying `Uuid`.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }

    /// Wraps an existing `Uuid` as an `UpdateId`.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl Default for UpdateId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for UpdateId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for UpdateId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// Opaque single-use token that uniquely identifies a pending external activity.
///
/// The `ActivityAwaitingExternal` event carries it when a workflow calls
/// `execute_activity_external`. An external system sends it back through the
/// management API to deliver a result (`/complete`, `/fail`) or extend the
/// deadline (`/heartbeat`).
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::ExternalActivityToken;
///
/// let token = ExternalActivityToken::new();
/// assert!(!token.as_uuid().is_nil());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct ExternalActivityToken(Uuid);

impl ExternalActivityToken {
    /// Create a fresh, random token.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// A fresh token with `shard` in its first two bytes, as
    /// [`ExecutionId::new_for_shard`] encodes it.
    ///
    /// A workflow mints the token of an external activity on the shard of
    /// its run. A token route then reads the shard of the run from the
    /// token alone. The other 14 bytes stay random.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::{ExternalActivityToken, ShardId};
    ///
    /// let token = ExternalActivityToken::new_for_shard(ShardId::new(2));
    /// assert_eq!(token.shard(), ShardId::new(2));
    /// ```
    #[must_use]
    pub fn new_for_shard(shard: ShardId) -> Self {
        Self(with_shard_bytes(Uuid::new_v4(), shard))
    }

    /// The shard in the first two bytes of the token.
    ///
    /// A token from [`ExternalActivityToken::new`] has random bits there.
    /// So a router treats the shard as a hint, and checks the file of that
    /// shard before it trusts it.
    #[must_use]
    pub fn shard(&self) -> ShardId {
        ShardId::from_uuid(&self.0)
    }

    /// The nil token (all-zero UUID), useful as a sentinel in tests.
    #[must_use]
    pub const fn nil() -> Self {
        Self(Uuid::nil())
    }

    /// The underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }

    /// Wraps an existing `Uuid` as an `ExternalActivityToken`.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl Default for ExternalActivityToken {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ExternalActivityToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ExternalActivityToken {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// Unique identifier for a single `signal_external_workflow` invocation.
///
/// Generated when the workflow calls `ctx.signal_external_workflow(...)`. The
/// `ExternalSignalRequested`, `ExternalSignalDelivered`, and
/// `ExternalSignalFailed` events carry it, so replay can match the request
/// with its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct ExternalSignalId(Uuid);

impl ExternalSignalId {
    /// Creates a new, random `ExternalSignalId` using a v4 UUID.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying `Uuid`.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }

    /// Wraps an existing `Uuid` as an `ExternalSignalId`.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl Default for ExternalSignalId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ExternalSignalId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ExternalSignalId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// Unique identifier for a single `request_cancel_external_workflow` invocation.
///
/// Generated when the workflow calls `ctx.request_cancel_external_workflow(...)`.
/// The `ExternalCancelRequested`, `ExternalCancelDelivered`, and
/// `ExternalCancelFailed` events carry it, so replay can match the request
/// with its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct ExternalCancelId(Uuid);

impl ExternalCancelId {
    /// Creates a new, random `ExternalCancelId` using a v4 UUID.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying `Uuid`.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }

    /// Wraps an existing `Uuid` as an `ExternalCancelId`.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl Default for ExternalCancelId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ExternalCancelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ExternalCancelId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// Unique identifier for a single `await_external_workflow` invocation (issue #757).
///
/// Generated when the workflow calls `ctx.await_external_workflow(...)`. The
/// `ExternalAwaitRequested`, `ExternalAwaitResolved`, and
/// `ExternalAwaitFailed` events carry it, so replay can match the request
/// with its outcome. Exact clone of [`ExternalCancelId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct ExternalAwaitId(Uuid);

impl ExternalAwaitId {
    /// Creates a new, random `ExternalAwaitId` using a v4 UUID.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying `Uuid`.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }

    /// Wraps an existing `Uuid` as an `ExternalAwaitId`.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl Default for ExternalAwaitId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ExternalAwaitId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for ExternalAwaitId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// Unique identifier for a worker session (issue #606).
///
/// A `MarkerRecorded` event records it when a workflow calls
/// `ctx.create_session(...)`. Replay restores the *identity* like any other
/// marker. The *physical worker binding* it resolves to is not replayed. That
/// binding is runtime routing state, exactly like activity placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SessionId(Uuid);

impl SessionId {
    /// Creates a new, random `SessionId` using a v4 UUID.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// Returns the underlying `Uuid`.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }

    /// Wraps an existing `Uuid` as a `SessionId`.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }
}

impl Default for SessionId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for SessionId {
    type Err = uuid::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(s).map(Self)
    }
}

/// Durable timer handle within a workflow.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::TimerId;
///
/// let id = TimerId::new("timer-1");
/// assert_eq!(id.as_str(), "timer-1");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct TimerId(String);

impl TimerId {
    /// Creates a new `TimerId` from a string-like value.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::TimerId;
    ///
    /// let id = TimerId::new("my-timer");
    /// ```
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the underlying string slice.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::TimerId;
    ///
    /// let id = TimerId::new("timer-1");
    /// assert_eq!(id.as_str(), "timer-1");
    /// ```
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TimerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Identifies a worker instance (hostname + PID or UUID).
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::WorkerId;
///
/// let id = WorkerId::new("worker-1");
/// assert_eq!(id.as_str(), "worker-1");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct WorkerId(String);

impl WorkerId {
    /// Creates a new `WorkerId` from a string-like value.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::WorkerId;
    ///
    /// let id = WorkerId::new("node-a-pid-1234");
    /// ```
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the underlying string slice.
    ///
    /// ## Examples
    ///
    /// ```rust
    /// use autumn_harvest::types::WorkerId;
    ///
    /// let id = WorkerId::new("worker-1");
    /// assert_eq!(id.as_str(), "worker-1");
    /// ```
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorkerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Controls how a duplicate `(workflow_name, workflow_id)` start is handled.
///
/// The policy is a *caller* concern chosen at request time. It has no effect
/// on the first start of a given `workflow_id`. It applies only when a prior
/// execution exists for the same `(workflow_name, workflow_id)` pair.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::WorkflowIdReusePolicy;
///
/// // AllowDuplicate is the default
/// let policy = WorkflowIdReusePolicy::default();
/// assert_eq!(policy, WorkflowIdReusePolicy::AllowDuplicate);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowIdReusePolicy {
    /// Return the existing execution unconditionally. This is the default.
    ///
    /// Correct for upstream retries when the caller does not know whether the
    /// previous start succeeded — they get the same `exec_id` back and move on.
    #[default]
    AllowDuplicate,

    /// Return [`crate::error::HarvestError::AlreadyExists`] for any prior
    /// execution, including terminal ones.
    ///
    /// Use for at-most-one semantics: the second request is explicitly rejected
    /// so the caller can decide what to do.
    RejectDuplicate,

    /// Start a fresh run if the prior execution is FAILED or CANCELLED; return
    /// the existing execution unchanged if it is RUNNING or COMPLETED.
    ///
    /// Use for retry-after-failure semantics: a successful or in-progress run
    /// is not superseded, but a failed one is automatically replaced.
    AllowDuplicateFailedOnly,

    /// Cancel a RUNNING prior execution and start a fresh run; start a fresh
    /// run unconditionally if the prior execution is already terminal.
    ///
    /// The cancel and the new start are two separate transactions. A failure
    /// between them leaves the prior workflow CANCELLED with no new run. A
    /// retry with the same policy starts a fresh run.
    TerminateIfRunning,
}

/// Controls what happens when a plain start collides with a currently-ACTIVE
/// (RUNNING or PAUSED) prior execution of the same `(workflow_name, workflow_id)`.
///
/// This is *orthogonal* to [`WorkflowIdReusePolicy`], which governs TERMINAL
/// priors (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`). The start-path
/// admission logic composes the two axes. The conflict policy has no effect on
/// a terminal prior. The reuse policy has no effect on an active prior. The
/// exception is the [`WorkflowIdConflictPolicy::Unspecified`] default, which
/// defers to the reuse policy's *native* active behavior.
///
/// Like [`WorkflowIdReusePolicy`], this is a *caller* concern chosen at request
/// time; it is never persisted.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::WorkflowIdConflictPolicy;
///
/// // Unspecified is the default — it preserves each reuse policy's native
/// // active behavior, so no existing caller changes.
/// assert_eq!(
///     WorkflowIdConflictPolicy::default(),
///     WorkflowIdConflictPolicy::Unspecified
/// );
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowIdConflictPolicy {
    /// Default. The reuse policy's NATIVE active-prior behavior applies.
    /// `AllowDuplicate` and `AllowDuplicateFailedOnly` return the existing run.
    /// `RejectDuplicate` returns `Err(AlreadyExists)`. `TerminateIfRunning`
    /// cancels and starts fresh. All four reuse policies keep their documented
    /// behavior, so no existing caller changes.
    #[default]
    Unspecified,

    /// On an active prior, return [`crate::error::HarvestError::AlreadyExists`]
    /// regardless of reuse policy.
    Fail,

    /// On an active prior, return the existing running/paused execution's handle
    /// (`created == false`). No new `WorkflowStarted` event, no task enqueued, no
    /// cancel — the idempotent "attach to the in-flight run" path.
    UseExisting,

    /// On an active prior, cancel it and start a fresh run (same as
    /// `TerminateIfRunning`'s active behavior) regardless of reuse policy.
    TerminateExisting,
}

/// A bounded classifier for *how* a workflow execution was started (issue #740).
///
/// Every start path records it durably on the execution. It tells operators
/// where a run came from: an API call, a schedule tick, a child spawn, a
/// completion trigger, and so on. It is distinct from the
/// `origin` column (issue #534), which classifies scheduled dispatch sub-kinds;
/// the two coexist.
///
/// The variant set is intentionally bounded (low-cardinality) so it is safe as
/// a filter dimension and, if ever surfaced, a metric label. An unrecognized
/// stored string deserializes to [`StartSource::Unknown`] rather than erroring,
/// so a value written by a newer build never breaks an older reader.
///
/// A start-source column is *never* read during replay, so recording it has no
/// effect on determinism.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::StartSource;
///
/// // Unknown is the default (a NULL / pre-upgrade column).
/// assert_eq!(StartSource::default(), StartSource::Unknown);
/// assert_eq!(StartSource::Api.as_str(), "api");
/// // Unrecognized strings never error — they map to Unknown.
/// assert_eq!(StartSource::from_str("not-a-real-source"), StartSource::Unknown);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartSource {
    /// Started via the plain HTTP start route or an equivalent direct API call.
    Api,
    /// Fired by a schedule tick.
    Schedule,
    /// Started by a schedule backfill run.
    Backfill,
    /// Started atomically alongside a signal (`signal_with_start`).
    SignalWithStart,
    /// Started atomically alongside an update (`update_with_start`).
    UpdateWithStart,
    /// Started by a completion trigger reacting to another workflow's terminal.
    CompletionTrigger,
    /// Started by an inbound webhook delivery.
    Webhook,
    /// Started by a broker event-source connector from a topic/queue message
    /// (issue #944). Kafka, SQS, or any adapter on the same broker-agnostic
    /// binding layer.
    Broker,
    /// Spawned as a child workflow (awaited or detached).
    Child,
    /// Started via the batch-start API.
    Batch,
    /// A continue-as-new successor run.
    ContinueAsNew,
    /// A reset-fork run.
    Reset,
    /// An operator re-run of a terminal run from its recorded start
    /// parameters (issue #777). Distinct from [`Self::Reset`], which forks an
    /// execution mid-history; a re-run starts the whole workflow over.
    Rerun,
    /// Started by the cross-shard outbox dispatcher.
    Outbox,
    /// Started atomically on a caller-owned Diesel connection/transaction via
    /// [`crate::handle::WorkflowHandleClient::start_workflow_transactional`]
    /// (issue #763), so the run commits or rolls back together with the
    /// caller's own domain write.
    Transactional,
    /// A non-destructive fork of another run (issue #2000). The source stays
    /// unchanged. `start_source_ref` holds the source execution id.
    Fork,
    /// Provenance is unknown (a NULL / pre-upgrade column, or an unrecognized
    /// stored value). This is the default. A source from a newer version
    /// decodes to this variant too.
    #[default]
    #[serde(other)]
    Unknown,
}

impl StartSource {
    /// The stable, `snake_case` wire string for this source.
    ///
    /// Matches the `#[serde(rename_all = "snake_case")]` representation and is
    /// what is written to the `start_source` column.
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Schedule => "schedule",
            Self::Backfill => "backfill",
            Self::SignalWithStart => "signal_with_start",
            Self::UpdateWithStart => "update_with_start",
            Self::CompletionTrigger => "completion_trigger",
            Self::Webhook => "webhook",
            Self::Broker => "broker",
            Self::Child => "child",
            Self::Batch => "batch",
            Self::ContinueAsNew => "continue_as_new",
            Self::Reset => "reset",
            Self::Rerun => "rerun",
            Self::Outbox => "outbox",
            Self::Transactional => "transactional",
            Self::Fork => "fork",
            Self::Unknown => "unknown",
        }
    }

    /// Whether a caller of this start path chooses the run input.
    ///
    /// A keyed entity treats such an input as untrusted. The engine builds the
    /// input of a continue-as-new run. An operator sets the input of a reset or
    /// a re-run. [`Self::Unknown`] is a run from before the source was
    /// recorded, so it counts as trusted.
    #[must_use]
    pub const fn carries_caller_input(&self) -> bool {
        !matches!(
            self,
            Self::ContinueAsNew | Self::Reset | Self::Rerun | Self::Unknown
        )
    }

    /// Parse a stored/source string into a [`StartSource`].
    ///
    /// Unrecognized input maps to [`StartSource::Unknown`] and never errors, so
    /// a value written by a newer build is tolerated by an older reader.
    #[must_use]
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(s: &str) -> Self {
        match s {
            "api" => Self::Api,
            "schedule" => Self::Schedule,
            "backfill" => Self::Backfill,
            "signal_with_start" => Self::SignalWithStart,
            "update_with_start" => Self::UpdateWithStart,
            "completion_trigger" => Self::CompletionTrigger,
            "webhook" => Self::Webhook,
            "broker" => Self::Broker,
            "child" => Self::Child,
            "batch" => Self::Batch,
            "continue_as_new" => Self::ContinueAsNew,
            "reset" => Self::Reset,
            "rerun" => Self::Rerun,
            "outbox" => Self::Outbox,
            "transactional" => Self::Transactional,
            "fork" => Self::Fork,
            _ => Self::Unknown,
        }
    }
}

/// Where a run came from (issue #2082).
///
/// Workflow code reads it through `ctx.info()`. It comes from the execution
/// row, which never changes after the insert, so a replay sees the same value.
/// The default is an unknown source with no predecessor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StartProvenance {
    /// How the run started.
    #[serde(default)]
    pub source: StartSource,
    /// The run that continued as new into this one. `None` for any other start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continued_from: Option<ExecutionId>,
}

impl StartProvenance {
    /// A start from `source` with no predecessor.
    #[must_use]
    pub const fn fresh(source: StartSource) -> Self {
        Self {
            source,
            continued_from: None,
        }
    }

    /// A continue-as-new successor of `predecessor`.
    #[must_use]
    pub const fn continued_from(predecessor: ExecutionId) -> Self {
        Self {
            source: StartSource::ContinueAsNew,
            continued_from: Some(predecessor),
        }
    }

    /// Read the provenance from the `start_source` and `continued_from_exec_id`
    /// columns. A missing or unknown source maps to [`StartSource::Unknown`].
    #[must_use]
    pub fn from_row(start_source: Option<&str>, continued_from: Option<Uuid>) -> Self {
        Self {
            source: start_source.map_or(StartSource::Unknown, StartSource::from_str),
            continued_from: continued_from.map(ExecutionId::from_uuid),
        }
    }
}

/// A stable, deterministic idempotency key for a single logical activity
/// invocation.
///
/// The key is derived from the `ActivityExecId` recorded in the
/// `ActivityScheduled` (or `LocalActivityScheduled`) event the first time the
/// activity is dispatched.  Because that event is part of the durable history,
/// the key is identical across:
///
/// - worker restarts
/// - duplicate task-queue dispatch
/// - deterministic replay
/// - every retry attempt for the same logical invocation
///
/// Two distinct activity invocations in the same workflow execution receive
/// distinct keys, even when they call the same activity with the same input.
///
/// ## Subkeys
///
/// Use [`subkey`](Self::subkey) to derive a named child key when one activity
/// must produce multiple distinct side effects (e.g. charge + notify).
/// Subkeys are stable and collision-resistant within their parent.
///
/// ## HTTP-header safety
///
/// Both base keys and subkeys contain only printable ASCII characters and are
/// safe to use as the value of an `Idempotency-Key` HTTP request header.
///
/// ## Example
///
/// ```rust
/// use autumn_harvest::types::{ActivityExecId, IdempotencyKey};
///
/// // In production the engine sets this on ActivityContext for you.
/// let id = ActivityExecId::new();
/// let key = IdempotencyKey::from_activity_exec_id(id);
///
/// // Pass the base key to a payment gateway or email provider.
/// let _charge_key: &str = key.as_str();
///
/// // Derive a subkey for a second outbound call within the same activity.
/// let notify_key = key.subkey("notify");
/// assert_ne!(key.as_str(), notify_key.as_str());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IdempotencyKey {
    base: String,
}

impl IdempotencyKey {
    /// Build an `IdempotencyKey` from the stable `ActivityExecId` for this
    /// logical activity invocation.
    #[must_use]
    pub fn from_activity_exec_id(id: ActivityExecId) -> Self {
        Self {
            base: id.as_uuid().to_string(),
        }
    }

    /// The key as a string slice — safe to pass directly as an
    /// `Idempotency-Key` HTTP header value.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.base
    }

    /// Derive a stable named subkey for a secondary outbound call within the
    /// same activity.
    ///
    /// `name` should be a short, stable identifier (e.g. `"charge"`,
    /// `"notify"`, `"provision"`).  Distinct names always produce distinct
    /// subkeys.  The same `(parent_key, name)` pair always produces the same
    /// subkey, making it safe to use in retry loops.
    ///
    /// Subkeys are themselves `IdempotencyKey` values so they can be further
    /// nested if necessary.
    ///
    /// # Panics
    ///
    /// Panics if `name` is empty, contains `/`, or contains any character that
    /// is not printable ASCII (byte range `0x21`–`0x7E`).  Subkey names are
    /// programmer-provided constants; a panic surfaces the mistake immediately
    /// rather than silently producing a malformed or colliding key.
    #[must_use]
    pub fn subkey(&self, name: &str) -> Self {
        assert!(
            !name.is_empty() && name.bytes().all(|b| b > b' ' && b < b'\x7f' && b != b'/'),
            "IdempotencyKey::subkey: name must be non-empty printable ASCII without '/'; got {name:?}"
        );
        Self {
            base: format!("{}/{name}", self.base),
        }
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.base)
    }
}

// ── ParentClosePolicy ─────────────────────────────────────────────────────────

/// Determines what happens to a detached child workflow when its parent
/// reaches a terminal state (Completed, Failed, Cancelled, Terminated, or
/// execution-timeout).
///
/// This is only relevant for children spawned via
/// [`WorkflowContext::spawn_child_workflow_detached_raw`]. Children spawned via
/// the await path (`spawn_child_workflow_raw`) pin the parent alive until the
/// child terminates — no cascade policy is needed.
///
/// The three variants mirror Temporal's `ParentClosePolicy` so that operators
/// with Temporal experience can map their mental model directly.
///
/// ## Default
///
/// When calling `spawn_child_workflow_detached_raw`, the default policy is
/// `RequestCancel`. Children that should outlive their parent unconditionally
/// must opt in to `Abandon` explicitly.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::types::ParentClosePolicy;
///
/// let policy = ParentClosePolicy::default();
/// assert_eq!(policy, ParentClosePolicy::RequestCancel);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub enum ParentClosePolicy {
    /// Children continue independently — no cascade when the parent closes.
    ///
    /// Use for "fire-and-forget" fan-out and long-lived monitor patterns where
    /// the child must outlive the parent regardless of how the parent terminates.
    Abandon,
    /// Parent close emits a cancel signal at each child's root. Children
    /// observe `ctx.is_cancelled()` and may exit cleanly, running compensations
    /// if needed. This is the **default**.
    ///
    /// Use when children should be informed of the parent's demise and given a
    /// chance to shut down gracefully. Children that ignore cancellation will
    /// continue running; there is no hard-kill guarantee.
    #[default]
    RequestCancel,
    /// Children are force-failed by the executor without running compensations
    /// or further activities. The child's terminal event will carry the error
    /// `"ParentClosed"`.
    ///
    /// Use for "tear-down cascade" — when the parent's failure means child
    /// results are meaningless and immediate cleanup of queue tasks is desired.
    Terminate,
}

impl ParentClosePolicy {
    /// Returns the canonical lowercase string representation used in the DB.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Abandon => "abandon",
            Self::RequestCancel => "request_cancel",
            Self::Terminate => "terminate",
        }
    }
}

impl fmt::Display for ParentClosePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ParentClosePolicy {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "abandon" => Ok(Self::Abandon),
            "request_cancel" => Ok(Self::RequestCancel),
            "terminate" => Ok(Self::Terminate),
            other => Err(format!("unknown ParentClosePolicy: {other:?}")),
        }
    }
}

// ── BuildId ───────────────────────────────────────────────────────────────────

/// Immutable build identifier advertised by a worker process.
///
/// Operators choose a stable string for each deployable binary (e.g. a Git SHA,
/// a semantic version, or a CI job ID). Harvest uses this to ensure in-flight
/// workflow executions are only resumed by workers running a compatible build.
///
/// The empty string `""` is the **legacy sentinel**: a worker with no build
/// identity advertises an empty `BuildId`. It claims unpinned tasks only,
/// never one with a `required_build_id` (issue #1805).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "fuzzing", derive(arbitrary::Arbitrary))]
pub struct BuildId(String);

impl BuildId {
    /// Create a new `BuildId` from any string-like value.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// The sentinel for a worker with no build identity.
    ///
    /// Such a worker advertises an empty build id. It claims unpinned tasks
    /// only, never one with a `required_build_id` (issue #1805).
    #[must_use]
    pub const fn legacy() -> Self {
        Self(String::new())
    }

    /// Returns `true` when this is the legacy empty-string sentinel.
    #[must_use]
    pub const fn is_legacy(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the underlying string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BuildId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

// ── DeploymentName ────────────────────────────────────────────────────────────

/// Optional human-readable deployment name for a worker (e.g. `"prod-blue"`).
///
/// Deployment names are purely for operator observability — Harvest does not
/// use them for routing decisions. They are stored alongside `BuildId` in the
/// fleet table and surfaced in worker list/detail responses.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DeploymentName(String);

impl DeploymentName {
    /// Create a new `DeploymentName`.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// Returns the underlying string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DeploymentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

// ── Priority ──────────────────────────────────────────────────────────────────

/// Task priority for within-queue ordering (issue #249).
///
/// Workers claim tasks in `priority DESC` order, then by due time
/// (`scheduled_at`). So a higher-priority task goes before a lower-priority
/// task that arrived earlier. Within one priority, a continuation goes
/// before a new start. See *Continuations* below.
///
/// The numeric values are chosen so that `Normal = 0` preserves backward
/// compatibility: pre-upgrade rows written with `priority = 0` continue to
/// behave as `Normal` without any data migration.
///
/// Priority is **queue metadata**, not workflow history.  Changing a task's
/// priority via `PATCH /tasks/{id}` does not add a `WorkflowEvent`, does not
/// affect replay determinism, and takes effect on the next claim attempt.
///
/// ## Anti-starvation
///
/// When `WorkerConfig::priority_aging_secs` is set, a task's effective
/// priority is boosted by `+1` for every `aging_secs` it has waited in
/// `PENDING` state.  This bounds the maximum starvation time for `Low`
/// priority tasks even under sustained high-priority load.
///
/// ## Continuations
///
/// Within one priority level, continuations of running workflows are claimed
/// before the first task of a new run (issue #1824). The new start yields
/// for at most [`crate::queue::NEW_START_HANDICAP_SECS`]. A higher priority
/// always wins over this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    /// Lower than normal; used for bulk background work that should yield to
    /// all interactive traffic.  Maps to `-1` in the database so `ORDER BY
    /// priority DESC` places it behind `Normal`.
    Low,
    /// Default priority.  Pre-upgrade rows with `priority = 0` are treated as
    /// `Normal`.  Maps to `0`.
    #[default]
    Normal,
    /// Above-normal urgency; claim-ordered ahead of `Normal` and `Low` tasks.
    /// Maps to `1`.
    High,
    /// Highest urgency lane; use sparingly for incident-response runbooks and
    /// latency-SLA paths.  Maps to `2`.
    Critical,
}

impl Priority {
    /// Returns the integer value stored in the `priority` column.
    ///
    /// `ORDER BY priority DESC` in the claim query ensures `Critical (2) >
    /// High (1) > Normal (0) > Low (-1)`.
    #[must_use]
    pub const fn as_i32(self) -> i32 {
        match self {
            Self::Low => -1,
            Self::Normal => 0,
            Self::High => 1,
            Self::Critical => 2,
        }
    }

    /// Convert from a database integer back to a `Priority`.
    ///
    /// Returns `None` for values outside the declared range so callers can
    /// handle unknown values gracefully (e.g. treat as `Normal`).
    #[must_use]
    pub const fn from_i32(v: i32) -> Option<Self> {
        match v {
            -1 => Some(Self::Low),
            0 => Some(Self::Normal),
            1 => Some(Self::High),
            2 => Some(Self::Critical),
            _ => None,
        }
    }
}

impl fmt::Display for Priority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Low => f.write_str("low"),
            Self::Normal => f.write_str("normal"),
            Self::High => f.write_str("high"),
            Self::Critical => f.write_str("critical"),
        }
    }
}

impl std::str::FromStr for Priority {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "low" => Ok(Self::Low),
            "normal" => Ok(Self::Normal),
            "high" => Ok(Self::High),
            "critical" => Ok(Self::Critical),
            other => Err(format!(
                "unknown priority '{other}'; expected low | normal | high | critical"
            )),
        }
    }
}

impl<'de> serde::Deserialize<'de> for Priority {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

/// Kani proofs of the shard bytes in an execution id.
///
/// The `kani` CI job runs them. See `docs/testing/formal-methods.md`.
#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// An id built for an encodable shard decodes to that shard, for every
    /// UUID. The other 14 bytes of the UUID are kept.
    ///
    /// A shard that is not encodable keeps only its low 16 bits. The
    /// decoded value is still in `0..=0xFFFF`, so a decode cannot panic.
    #[kani::proof]
    fn execution_id_round_trips_every_encodable_shard() {
        let bytes: [u8; 16] = kani::any();
        let shard = ShardId::new(kani::any());
        let id = ExecutionId::new_with_shard_bytes(Uuid::from_bytes(bytes), shard);
        let decoded = id.shard().as_i32();
        assert!((0..=0xFFFF).contains(&decoded));
        assert_eq!(id.as_uuid().as_bytes()[2..], bytes[2..]);
        if crate::shard::is_encodable_shard(shard) {
            assert_eq!(id.shard(), shard);
            assert!(!id.shard().is_unencoded());
        }
        kani::cover!(shard.as_i32() > 0xFFFF && decoded < 0xFFFF);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workflow_id_display_and_equality() {
        let id = WorkflowId::new("user-123");
        assert_eq!(id.as_str(), "user-123");
        assert_eq!(id, WorkflowId::new("user-123"));
        assert_ne!(id, WorkflowId::new("user-456"));
    }

    #[test]
    fn execution_id_is_random_uuid() {
        let a = ExecutionId::new();
        let b = ExecutionId::new();
        assert_ne!(a, b);
    }

    #[test]
    fn execution_id_new_uses_unencoded_sentinel() {
        let id = ExecutionId::new();
        assert_eq!(id.shard(), ShardId::UNENCODED);
        assert!(id.shard().is_unencoded());
    }

    #[test]
    fn execution_id_new_for_shard_round_trips() {
        for raw in [0i32, 1, 2, 7, 255, 0x1234, 0xFFFE] {
            let shard = ShardId::new(raw);
            let id = ExecutionId::new_for_shard(shard);
            assert_eq!(id.shard(), shard, "round trip failed for shard {raw}");
        }
    }

    #[test]
    fn execution_id_new_for_shard_preserves_entropy() {
        let shard = ShardId::new(5);
        let a = ExecutionId::new_for_shard(shard);
        let b = ExecutionId::new_for_shard(shard);
        assert_ne!(a, b);
        assert_eq!(a.shard(), shard);
        assert_eq!(b.shard(), shard);
    }

    #[test]
    fn shard_id_from_uuid_reads_two_high_bytes() {
        let mut bytes = [0u8; 16];
        bytes[0] = 0x01;
        bytes[1] = 0x23;
        let uuid = uuid::Uuid::from_bytes(bytes);
        assert_eq!(ShardId::from_uuid(&uuid).as_i32(), 0x0123);
    }

    #[test]
    fn shard_id_display_names_sentinel() {
        assert_eq!(ShardId::UNENCODED.to_string(), "unencoded");
        assert_eq!(ShardId::new(0).to_string(), "0");
        assert_eq!(ShardId::new(7).to_string(), "7");
    }

    // ── ExternalTarget (issue #751) ───────────────────────────────────

    #[test]
    fn external_target_from_execution_id_round_trips_json_as_bare_uuid() {
        let exec_id = ExecutionId::new_for_shard(ShardId::new(3));
        let target = ExternalTarget::ExecutionId(exec_id);
        let json = serde_json::to_value(&target).unwrap();
        // Backward compatibility: this MUST serialize identically to a bare
        // `ExecutionId` (a plain UUID string), matching every pre-#751
        // stored `ExternalSignalRequested`/`ExternalCancelRequested` event.
        assert_eq!(json, serde_json::to_value(exec_id).unwrap());
        assert!(json.is_string());
        let round_tripped: ExternalTarget = serde_json::from_value(json).unwrap();
        assert_eq!(round_tripped, target);
    }

    #[test]
    fn external_target_deserializes_pre_751_bare_uuid_json_as_execution_id() {
        // Simulates a stored event from before this feature shipped: the
        // `target` field was a bare UUID string.
        let exec_id = ExecutionId::new();
        let stored_json = serde_json::Value::String(exec_id.to_string());
        let target: ExternalTarget = serde_json::from_value(stored_json).unwrap();
        assert_eq!(target, ExternalTarget::ExecutionId(exec_id));
    }

    #[test]
    fn external_target_workflow_id_round_trips_json_as_object() {
        let target = ExternalTarget::from_workflow_id("order_flow", "order-42");
        let json = serde_json::to_value(&target).unwrap();
        assert!(
            json.is_object(),
            "WorkflowId target must serialize as a JSON object, got {json}"
        );
        assert_eq!(json["workflow_name"], "order_flow");
        assert_eq!(json["workflow_id"], "order-42");
        let round_tripped: ExternalTarget = serde_json::from_value(json).unwrap();
        assert_eq!(round_tripped, target);
    }

    #[test]
    fn external_target_from_execution_id_conversion() {
        let exec_id = ExecutionId::new();
        let target: ExternalTarget = exec_id.into();
        assert_eq!(target, ExternalTarget::ExecutionId(exec_id));
    }

    #[test]
    fn external_target_display_distinguishes_variants() {
        let exec_id = ExecutionId::new_for_shard(ShardId::new(1));
        let by_exec = ExternalTarget::ExecutionId(exec_id);
        assert_eq!(by_exec.to_string(), exec_id.to_string());

        let by_id = ExternalTarget::from_workflow_id("order_flow", "order-42");
        let display = by_id.to_string();
        assert!(display.contains("order_flow"));
        assert!(display.contains("order-42"));
    }

    #[test]
    fn external_target_equality_distinguishes_addressing_modes() {
        let exec_id = ExecutionId::new();
        let by_exec = ExternalTarget::ExecutionId(exec_id);
        let by_id = ExternalTarget::from_workflow_id("wf", exec_id.to_string());
        assert_ne!(
            by_exec, by_id,
            "an ExecutionId target must never equal a WorkflowId target even if their string forms overlap"
        );
    }

    #[test]
    fn external_target_workflow_id_equality_is_by_name_and_id() {
        let a = ExternalTarget::from_workflow_id("order_flow", "order-42");
        let b = ExternalTarget::from_workflow_id("order_flow", "order-42");
        let different_name = ExternalTarget::from_workflow_id("other_flow", "order-42");
        let different_id = ExternalTarget::from_workflow_id("order_flow", "order-99");
        assert_eq!(a, b);
        assert_ne!(a, different_name);
        assert_ne!(a, different_id);
    }

    #[test]
    fn execution_id_from_uuid_preserves_shard_bits() {
        let source = ExecutionId::new_for_shard(ShardId::new(9));
        let wrapped = ExecutionId::from_uuid(source.as_uuid());
        assert_eq!(wrapped.shard(), ShardId::new(9));
    }

    // Issue #1821: no UUID makes the string round-trip fail.
    // The scanners therefore use `from_uuid` and have no failure branch.
    #[test]
    fn execution_id_parse_accepts_nil_and_max_uuids_1821() -> Result<(), uuid::Error> {
        for id in [Uuid::nil(), Uuid::max()] {
            let parsed: ExecutionId = id.to_string().parse()?;
            assert_eq!(parsed, ExecutionId::from_uuid(id));
        }
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn execution_id_parse_accepts_every_uuid_1821(bits in proptest::prelude::any::<u128>()) {
            let id = Uuid::from_u128(bits);
            let parsed = id.to_string().parse::<ExecutionId>();
            proptest::prop_assert_eq!(parsed.ok(), Some(ExecutionId::from_uuid(id)));
        }
    }

    #[test]
    fn activity_exec_id_display_roundtrip() -> Result<(), uuid::Error> {
        let id = ActivityExecId::new();
        let s = id.to_string();
        let parsed: ActivityExecId = s.parse()?;
        assert_eq!(id, parsed);
        Ok(())
    }

    #[test]
    fn should_display_ids_correctly() {
        assert_eq!(WorkflowId::new("wf-123").to_string(), "wf-123");
        assert_eq!(TimerId::new("timer-456").to_string(), "timer-456");
        assert_eq!(WorkerId::new("worker-789").to_string(), "worker-789");

        let token = ExternalActivityToken::new();
        assert_eq!(token.to_string(), token.as_uuid().to_string());
    }

    #[test]
    fn should_parse_uuid_ids_correctly() {
        let exec_uuid = uuid::Uuid::new_v4();
        let exec_id_str = exec_uuid.to_string();
        let parsed_exec_id: ExecutionId = exec_id_str.parse().unwrap();
        assert_eq!(parsed_exec_id.as_uuid(), exec_uuid);

        let act_uuid = uuid::Uuid::new_v4();
        let act_id_str = act_uuid.to_string();
        let parsed_act_id: ActivityExecId = act_id_str.parse().unwrap();
        assert_eq!(parsed_act_id.as_uuid(), act_uuid);

        let ext_uuid = uuid::Uuid::new_v4();
        let ext_id_str = ext_uuid.to_string();
        let parsed_ext_id: ExternalActivityToken = ext_id_str.parse().unwrap();
        assert_eq!(parsed_ext_id.as_uuid(), ext_uuid);
    }

    #[test]
    fn should_return_error_for_invalid_uuid_parse() {
        let invalid_uuid = "not-a-valid-uuid";
        assert!(invalid_uuid.parse::<ExecutionId>().is_err());
        assert!(invalid_uuid.parse::<ActivityExecId>().is_err());
        assert!(invalid_uuid.parse::<ExternalActivityToken>().is_err());
    }

    #[test]
    fn build_id_legacy_sentinel() {
        let legacy = BuildId::legacy();
        assert!(legacy.is_legacy());
        assert!(!BuildId::new("v1").is_legacy());
    }

    #[test]
    fn deployment_name_round_trip() {
        let n = DeploymentName::new("canary");
        let json = serde_json::to_string(&n).unwrap();
        let back: DeploymentName = serde_json::from_str(&json).unwrap();
        assert_eq!(n, back);
    }

    #[test]
    fn session_id_is_random_uuid() {
        let a = SessionId::new();
        let b = SessionId::new();
        assert_ne!(a, b);
    }

    #[test]
    fn session_id_display_and_from_str_round_trip() {
        let id = SessionId::new();
        let s = id.to_string();
        let parsed: SessionId = s.parse().unwrap();
        assert_eq!(id, parsed);
    }

    #[test]
    fn session_id_from_uuid_and_as_uuid_round_trip() {
        let uuid = uuid::Uuid::new_v4();
        let id = SessionId::from_uuid(uuid);
        assert_eq!(id.as_uuid(), uuid);
    }

    #[test]
    fn session_id_serde_round_trip() {
        let id = SessionId::new();
        let json = serde_json::to_string(&id).unwrap();
        let back: SessionId = serde_json::from_str(&json).unwrap();
        assert_eq!(id, back);
    }

    #[test]
    fn session_id_invalid_str_fails_to_parse() {
        assert!("not-a-valid-uuid".parse::<SessionId>().is_err());
    }

    #[test]
    fn priority_round_trips_through_string_and_display() {
        for priority in [
            Priority::Low,
            Priority::Normal,
            Priority::High,
            Priority::Critical,
        ] {
            let s = priority.to_string();
            let parsed: Priority = s.parse().expect("valid priority string should parse");
            assert_eq!(parsed, priority);
        }
    }

    #[test]
    fn priority_rejects_unknown_string() {
        let err = "highest"
            .parse::<Priority>()
            .expect_err("unknown priority should fail");
        assert!(err.contains("unknown priority"));
    }

    #[test]
    fn priority_maps_to_and_from_i32() {
        assert_eq!(Priority::Low.as_i32(), -1);
        assert_eq!(Priority::Normal.as_i32(), 0);
        assert_eq!(Priority::High.as_i32(), 1);
        assert_eq!(Priority::Critical.as_i32(), 2);

        assert_eq!(Priority::from_i32(-1), Some(Priority::Low));
        assert_eq!(Priority::from_i32(0), Some(Priority::Normal));
        assert_eq!(Priority::from_i32(1), Some(Priority::High));
        assert_eq!(Priority::from_i32(2), Some(Priority::Critical));

        assert_eq!(Priority::from_i32(3), None);
        assert_eq!(Priority::from_i32(-2), None);
    }

    #[test]
    fn priority_round_trips_serde() {
        let cases = vec![
            (Priority::Low, "\"low\""),
            (Priority::Normal, "\"normal\""),
            (Priority::High, "\"high\""),
            (Priority::Critical, "\"critical\""),
        ];

        for (priority, expected_json) in cases {
            let json = serde_json::to_string(&priority).unwrap();
            assert_eq!(json, expected_json);

            let deserialized: Priority = serde_json::from_str(&json).unwrap();
            assert_eq!(deserialized, priority);
        }
    }

    #[test]
    fn an_unrecognized_serialized_source_decodes_to_unknown() {
        let source: StartSource = serde_json::from_value(serde_json::json!("from_the_future"))
            .expect("an unknown source must not fail");
        assert_eq!(source, StartSource::Unknown);
        let provenance: StartProvenance = serde_json::from_value(
            serde_json::json!({"source": "from_the_future", "continued_from": null}),
        )
        .expect("an unknown source must not fail a snapshot");
        assert_eq!(provenance.source, StartSource::Unknown);
    }

    #[test]
    fn start_source_as_str_from_str_round_trip() {
        let all = [
            StartSource::Api,
            StartSource::Schedule,
            StartSource::Backfill,
            StartSource::SignalWithStart,
            StartSource::UpdateWithStart,
            StartSource::CompletionTrigger,
            StartSource::Webhook,
            StartSource::Child,
            StartSource::Batch,
            StartSource::ContinueAsNew,
            StartSource::Reset,
            StartSource::Rerun,
            StartSource::Outbox,
            StartSource::Transactional,
            StartSource::Fork,
            StartSource::Unknown,
        ];
        for src in all {
            assert_eq!(
                StartSource::from_str(src.as_str()),
                src,
                "round-trip failed for {src:?}"
            );
        }
    }

    #[test]
    fn start_source_from_str_unrecognized_maps_to_unknown() {
        assert_eq!(StartSource::from_str("garbage"), StartSource::Unknown);
        assert_eq!(StartSource::from_str(""), StartSource::Unknown);
        assert_eq!(StartSource::from_str("API"), StartSource::Unknown);
        assert_eq!(StartSource::from_str("unknown"), StartSource::Unknown);
    }

    #[test]
    fn caller_input_sources_are_the_client_reachable_ones() {
        for src in [
            StartSource::Api,
            StartSource::Schedule,
            StartSource::Backfill,
            StartSource::SignalWithStart,
            StartSource::UpdateWithStart,
            StartSource::CompletionTrigger,
            StartSource::Webhook,
            StartSource::Broker,
            StartSource::Child,
            StartSource::Batch,
            StartSource::Outbox,
            StartSource::Transactional,
        ] {
            assert!(src.carries_caller_input(), "{src:?}");
        }
        for src in [
            StartSource::ContinueAsNew,
            StartSource::Reset,
            StartSource::Rerun,
            StartSource::Unknown,
        ] {
            assert!(!src.carries_caller_input(), "{src:?}");
        }
    }

    #[test]
    fn start_provenance_reads_the_row_columns() {
        let pred = uuid::Uuid::new_v4();
        let p = StartProvenance::from_row(Some("continue_as_new"), Some(pred));
        assert_eq!(p.source, StartSource::ContinueAsNew);
        assert_eq!(p.continued_from, Some(ExecutionId::from_uuid(pred)));
        assert_eq!(
            StartProvenance::from_row(None, None),
            StartProvenance::default()
        );
        assert_eq!(StartProvenance::default().source, StartSource::Unknown);
    }

    #[test]
    fn start_source_default_is_unknown() {
        assert_eq!(StartSource::default(), StartSource::Unknown);
    }

    #[test]
    fn start_source_serde_matches_as_str() {
        // serde snake_case rename must agree with as_str() for every variant.
        let cases = [
            StartSource::Api,
            StartSource::SignalWithStart,
            StartSource::CompletionTrigger,
            StartSource::ContinueAsNew,
            StartSource::Transactional,
            StartSource::Unknown,
        ];
        for src in cases {
            let json = serde_json::to_string(&src).unwrap();
            assert_eq!(json, format!("\"{}\"", src.as_str()));
            let de: StartSource = serde_json::from_str(&json).unwrap();
            assert_eq!(de, src);
        }
    }
}
