//! The stored DAG document: its shape, its canonical form and its hash.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::policy::{JitterPolicy, MapFailurePolicy, RetryPolicy, TriggerRule};

use super::StoredDagError;

/// The schema version that this build reads and writes.
///
/// A new version is needed for any change of meaning, also a change in the
/// condition language. An old run keeps the version it started with.
pub const SCHEMA_VERSION: u32 = 1;

/// The largest document, in bytes of its canonical form.
pub const MAX_DOCUMENT_BYTES: usize = 256 * 1024;

/// The most nodes in one document.
pub const MAX_TASKS: usize = 1000;

/// The longest DAG name, node name, queue name or signal name.
pub const MAX_NAME_BYTES: usize = 200;

/// A DAG as data (issue #3202).
///
/// A document maps one to one onto a
/// [`DagDefinition`](crate::dag::DagDefinition). Each node has a name: its
/// activity name, or the signal name of a gate. Edges, input bindings and
/// conditions refer to nodes by that name, so each name is unique in one
/// document.
///
/// ```json
/// {
///   "harvest_dag": 1,
///   "name": "nightly_invoices",
///   "tasks": [
///     {"activity": "fetch_invoices", "timeout": "30s"},
///     {"activity": "split_batches", "input_from": "fetch_invoices",
///      "when": "fetch_invoices.items.len() > 100"},
///     {"activity": "post_invoice", "map_over": "split_batches"}
///   ]
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredDagDocument {
    /// The schema version. Only [`SCHEMA_VERSION`] is valid.
    pub harvest_dag: u32,
    /// The DAG name. It is the key of the store.
    pub name: String,
    /// The queue of each activity node that names no queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_queue: Option<String>,
    /// The nodes, in declaration order.
    pub tasks: Vec<StoredTask>,
    /// The schedule of the DAG name. When this version becomes active, the
    /// schedule of `harvest_stored_dag@<name>` takes these settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<StoredSchedule>,
}

/// The `schedule` of a [`StoredDagDocument`].
///
/// ```yaml
/// schedule:
///   cron: "0 3 * * *"
///   timezone: Europe/Berlin
///   input: {days: 30}
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredSchedule {
    /// A cron expression, or `interval:<seconds>`.
    pub cron: String,
    /// The IANA timezone of a cron expression. The default is UTC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// The input of each run. The default is `{}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Value>,
}

impl StoredSchedule {
    /// The timezone, or `UTC` when the document sets none.
    #[must_use]
    pub fn timezone(&self) -> &str {
        self.timezone.as_deref().unwrap_or("UTC")
    }

    /// The input of each run, or `{}` when the document sets none.
    #[must_use]
    pub fn input(&self) -> serde_json::Value {
        self.input
            .clone()
            .unwrap_or_else(|| serde_json::Value::Object(serde_json::Map::new()))
    }

    /// The schedule that the scheduler runs.
    ///
    /// # Errors
    ///
    /// Returns what is wrong with the expression or the timezone.
    pub fn to_policy(&self) -> Result<crate::policy::Schedule, String> {
        use crate::policy::Schedule;
        let expr = self.cron.trim();
        let schedule = if let Some(seconds) = expr.strip_prefix("interval:") {
            let seconds: u64 = seconds
                .trim()
                .parse()
                .map_err(|_| format!("invalid interval seconds {seconds:?}"))?;
            if seconds == 0 {
                return Err("an interval is at least 1 second".to_owned());
            }
            if self.timezone.is_some() {
                return Err("an interval schedule takes no timezone".to_owned());
            }
            Schedule::Interval(Duration::from_secs(seconds))
        } else if self.timezone() == "UTC" {
            Schedule::Cron(expr.to_owned())
        } else {
            Schedule::CronInTimezone {
                expr: expr.to_owned(),
                tz: self.timezone().to_owned(),
            }
        };
        crate::validate_schedule(&schedule)?;
        Ok(schedule)
    }
}

/// One node of a [`StoredDagDocument`].
///
/// A node is an activity (`activity`), a mapped activity (`activity` and
/// `map_over`), or a signal gate (`signal_gate`).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredTask {
    /// The node name of an activity node, when it is not the activity name
    /// (issue #3235). Two nodes can then run one activity. The node
    /// dispatches the name `<activity>@<id>`, and a worker that serves the
    /// activity runs it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The registered activity name. Empty for a gate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<String>,
    /// The node whose output array this node maps over, one activity per
    /// item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_over: Option<String>,
    /// A wait for a named signal, in place of an activity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_gate: Option<StoredGate>,
    /// The nodes that must end before this node starts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upstream: Vec<String>,
    /// When the node runs, from the states of its upstreams. The default
    /// is `all_success`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_rule: Option<StoredTriggerRule>,
    /// A condition over the upstream outputs. See [`crate::dag_expr`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    /// Where the activity input comes from. Without it, the activity gets
    /// the DAG input and its node name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_from: Option<StoredInput>,
    /// A static input template (issue #3235). A string in it can hold
    /// `{{ input.a }}` or `{{ <node>.a }}` references. Each named node is
    /// also an upstream. See [`crate::dag_template`]. An explicit `null` is
    /// a template too: the activity input is then `null`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_value"
    )]
    pub with: Option<serde_json::Value>,
    /// How a failed activity retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<StoredRetry>,
    /// The start-to-close timeout of one attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<DocDuration>,
    /// The queue of this activity. It replaces the default queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
    /// What one failed item does to a mapped node. The default is
    /// `fail_fast`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_failure: Option<MapFailurePolicy>,
    /// The activity that undoes this node when the DAG fails.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compensate: Option<String>,
}

impl StoredTask {
    /// The node name: the `id`, else the activity name, or the signal name
    /// of a gate.
    #[must_use]
    pub fn node_name(&self) -> Option<&str> {
        match (&self.activity, &self.signal_gate) {
            (Some(name), None) => Some(self.id.as_deref().unwrap_or(name)),
            (None, Some(gate)) => Some(&gate.signal),
            _ => None,
        }
    }

    /// The name that an activity node dispatches: `<activity>@<id>` with an
    /// `id`, else the activity name. `None` for a gate.
    #[must_use]
    pub fn dispatch_name(&self) -> Option<String> {
        let activity = self.activity.as_deref()?;
        if self.signal_gate.is_some() {
            return None;
        }
        Some(self.id.as_deref().map_or_else(
            || activity.to_string(),
            |id| format!("{activity}{}{id}", crate::dag::NODE_ID_MARK),
        ))
    }
}

/// A signal gate node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredGate {
    /// The signal name. It is also the node name.
    pub signal: String,
    /// The longest wait. Without it, the gate waits with no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<DocDuration>,
    /// What the gate does at its deadline. The default is `fail`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_timeout: Option<StoredGateTimeout>,
}

/// What a gate does when its deadline comes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredGateTimeout {
    /// The gate fails, so the DAG fails.
    Fail,
    /// The gate succeeds with a `null` output.
    Continue,
}

/// The trigger rule of a node. See [`TriggerRule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[allow(missing_docs, reason = "each variant mirrors a documented TriggerRule")]
pub enum StoredTriggerRule {
    AllSuccess,
    AllDone,
    OneSuccess,
    OneFailed,
    AllFailed,
    Manual,
}

impl From<StoredTriggerRule> for TriggerRule {
    fn from(rule: StoredTriggerRule) -> Self {
        match rule {
            StoredTriggerRule::AllSuccess => Self::AllSuccess,
            StoredTriggerRule::AllDone => Self::AllDone,
            StoredTriggerRule::OneSuccess => Self::OneSuccess,
            StoredTriggerRule::OneFailed => Self::OneFailed,
            StoredTriggerRule::AllFailed => Self::AllFailed,
            StoredTriggerRule::Manual => Self::Manual,
        }
    }
}

impl From<&TriggerRule> for StoredTriggerRule {
    fn from(rule: &TriggerRule) -> Self {
        match rule {
            TriggerRule::AllSuccess => Self::AllSuccess,
            TriggerRule::AllDone => Self::AllDone,
            TriggerRule::OneSuccess => Self::OneSuccess,
            TriggerRule::OneFailed => Self::OneFailed,
            TriggerRule::AllFailed => Self::AllFailed,
            TriggerRule::Manual => Self::Manual,
        }
    }
}

/// The input binding of a node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum StoredInput {
    /// The raw output of one node: `"input_from": "fetch"`.
    One(String),
    /// An object with one key for each node, named after the node:
    /// `"input_from": ["a", "b"]`.
    All(Vec<String>),
    /// An object with the keys that you choose:
    /// `"input_from": {"left": "a", "right": "b"}`.
    Aliased(BTreeMap<String, String>),
}

/// The retry policy of a node. See [`RetryPolicy`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredRetry {
    /// The most attempts, the first one included. At least 1.
    pub max_attempts: u32,
    /// The wait before the first retry.
    pub initial_interval: DocDuration,
    /// The factor of each later wait. The default is 2. At least 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff_coefficient: Option<f64>,
    /// The longest wait. The default is 5 minutes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_interval: Option<DocDuration>,
    /// Error type names that never retry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub non_retryable_errors: Vec<String>,
    /// The jitter. The default is `full`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter: Option<StoredJitter>,
}

/// The default backoff factor of a [`StoredRetry`].
pub const DEFAULT_BACKOFF: f64 = 2.0;
/// The default longest wait of a [`StoredRetry`].
pub const DEFAULT_MAX_INTERVAL: Duration = Duration::from_secs(300);

impl StoredRetry {
    /// The engine policy.
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::InvalidRetry`] for zero attempts, a factor
    /// below 1 or not finite, or a longest wait below the first wait.
    pub fn to_policy(&self, node: &str) -> Result<RetryPolicy, StoredDagError> {
        let invalid = |message: &str| StoredDagError::InvalidRetry {
            node: node.to_string(),
            message: message.to_string(),
        };
        let backoff = self.backoff_coefficient.unwrap_or(DEFAULT_BACKOFF);
        let max_interval = self.max_interval.map_or(DEFAULT_MAX_INTERVAL, |d| d.0);
        if self.max_attempts == 0 {
            return Err(invalid("max_attempts is at least 1"));
        }
        if !backoff.is_finite() || backoff < 1.0 {
            return Err(invalid(
                "backoff_coefficient is a finite number of at least 1",
            ));
        }
        if max_interval < self.initial_interval.0 {
            return Err(invalid("max_interval is at least initial_interval"));
        }
        Ok(RetryPolicy {
            max_attempts: self.max_attempts,
            initial_interval: self.initial_interval.0,
            backoff_coefficient: backoff,
            max_interval,
            non_retryable_errors: self.non_retryable_errors.clone(),
            jitter: self.jitter.map_or(JitterPolicy::Full, Into::into),
        })
    }

    /// The document form of an engine policy. Each field is explicit.
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::Unrepresentable`] for a wait with a part
    /// below one millisecond.
    pub fn from_policy(node: &str, policy: &RetryPolicy) -> Result<Self, StoredDagError> {
        Ok(Self {
            max_attempts: policy.max_attempts,
            initial_interval: DocDuration::exact(node, policy.initial_interval)?,
            backoff_coefficient: Some(policy.backoff_coefficient),
            max_interval: Some(DocDuration::exact(node, policy.max_interval)?),
            non_retryable_errors: policy.non_retryable_errors.clone(),
            jitter: Some(policy.jitter.into()),
        })
    }
}

/// The jitter of a retry. See [`JitterPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[allow(
    missing_docs,
    reason = "each variant mirrors a documented JitterPolicy"
)]
pub enum StoredJitter {
    None,
    Full,
    Equal,
    Decorrelated,
}

impl From<StoredJitter> for JitterPolicy {
    fn from(jitter: StoredJitter) -> Self {
        match jitter {
            StoredJitter::None => Self::None,
            StoredJitter::Full => Self::Full,
            StoredJitter::Equal => Self::Equal,
            StoredJitter::Decorrelated => Self::Decorrelated,
        }
    }
}

impl From<JitterPolicy> for StoredJitter {
    fn from(jitter: JitterPolicy) -> Self {
        match jitter {
            JitterPolicy::None => Self::None,
            JitterPolicy::Full => Self::Full,
            JitterPolicy::Equal => Self::Equal,
            JitterPolicy::Decorrelated => Self::Decorrelated,
        }
    }
}

/// A duration in a document: a whole number and one unit, such as `"500ms"`,
/// `"30s"`, `"5m"`, `"2h"` or `"1d"`.
///
/// The canonical form uses the largest unit that divides the value, so
/// `"60s"` reads back as `"1m"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DocDuration(pub Duration);

const UNITS: &[(&str, u128)] = &[
    ("d", 86_400_000),
    ("h", 3_600_000),
    ("m", 60_000),
    ("s", 1_000),
    ("ms", 1),
];

impl DocDuration {
    /// Parse the text form.
    ///
    /// # Errors
    ///
    /// Returns a message for text with no number, an unknown unit, or a
    /// value too large.
    pub fn parse(text: &str) -> Result<Self, String> {
        let split = text
            .find(|c: char| !c.is_ascii_digit())
            .ok_or_else(|| format!("duration {text:?} has no unit; use ms, s, m, h or d"))?;
        let (digits, unit) = text.split_at(split);
        if digits.is_empty() || digits.len() > 15 {
            return Err(format!(
                "duration {text:?} needs a whole number of at most 15 digits"
            ));
        }
        let millis_per = UNITS
            .iter()
            .find(|(u, _)| *u == unit)
            .map(|(_, m)| *m)
            .ok_or_else(|| {
                format!("duration {text:?} has an unknown unit; use ms, s, m, h or d")
            })?;
        let count: u128 = digits
            .parse()
            .map_err(|_| format!("duration {text:?} is not a number"))?;
        let millis = u64::try_from(count * millis_per)
            .map_err(|_| format!("duration {text:?} is too large"))?;
        Ok(Self(Duration::from_millis(millis)))
    }

    /// A duration that the text form can hold exactly.
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::Unrepresentable`] for a part below one
    /// millisecond.
    pub fn exact(node: &str, duration: Duration) -> Result<Self, StoredDagError> {
        if !duration.subsec_nanos().is_multiple_of(1_000_000) {
            return Err(StoredDagError::Unrepresentable {
                node: node.to_string(),
                message: format!("{duration:?} has a part below one millisecond"),
            });
        }
        Ok(Self(duration))
    }

    /// The canonical text form.
    #[must_use]
    pub fn text(&self) -> String {
        let millis = self.0.as_millis();
        if millis == 0 {
            return "0s".to_string();
        }
        UNITS
            .iter()
            .find(|(_, per)| millis.is_multiple_of(*per))
            .map_or_else(
                || format!("{millis}ms"),
                |(unit, per)| format!("{}{unit}", millis / per),
            )
    }
}

impl Serialize for DocDuration {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text())
    }
}

impl<'de> Deserialize<'de> for DocDuration {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::parse(&text).map_err(serde::de::Error::custom)
    }
}

impl StoredDagDocument {
    /// Parse a JSON document.
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::Parse`] for text that is not a valid
    /// document, and [`StoredDagError::TooLarge`] for text over the limit.
    pub fn from_json(text: &str) -> Result<Self, StoredDagError> {
        // This bound refuses huge input before the parse. The compile step
        // checks the size of the canonical form.
        if text.len() > MAX_DOCUMENT_BYTES * 2 {
            return Err(StoredDagError::TooLarge { bytes: text.len() });
        }
        serde_json::from_str(text).map_err(|e| StoredDagError::Parse(e.to_string()))
    }

    /// The canonical JSON form: no spaces, fields in a fixed order, unset
    /// fields left out, durations in their canonical text.
    ///
    /// Two documents with the same meaning and the same fields have the same
    /// canonical form, so they have the same [`hash`](Self::content_hash).
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::Parse`] when a number is not finite.
    pub fn canonical_json(&self) -> Result<String, StoredDagError> {
        serde_json::to_string(self).map_err(|e| StoredDagError::Parse(e.to_string()))
    }

    /// The lowercase hex SHA-256 of the canonical form.
    ///
    /// # Errors
    ///
    /// Returns the error of [`canonical_json`](Self::canonical_json).
    pub fn content_hash(&self) -> Result<String, StoredDagError> {
        Ok(hash_text(&self.canonical_json()?))
    }
}

/// The lowercase hex SHA-256 of `text`.
#[must_use]
pub fn hash_text(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Read a field that is present as `Some`, also when its value is `null`.
/// `#[serde(default)]` gives `None` when the field is absent.
fn present_value<'de, D>(deserializer: D) -> Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <serde_json::Value as serde::Deserialize>::deserialize(deserializer).map(Some)
}
