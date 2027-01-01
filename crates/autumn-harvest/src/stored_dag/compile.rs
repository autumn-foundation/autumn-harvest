//! Document to [`DagDefinition`], and [`DagDefinition`] to document.

use std::collections::{BTreeMap, HashMap};

use crate::dag::{
    DagBuilder, DagDefinition, DagInputBinding, DagMapTaskRef, DagTaskRef, GateTimeoutAction,
};
use crate::policy::{MapFailurePolicy, TriggerRule};

use super::StoredDagError;
use super::document::{
    DocDuration, MAX_DOCUMENT_BYTES, MAX_NAME_BYTES, MAX_TASKS, SCHEMA_VERSION, StoredDagDocument,
    StoredGate, StoredGateTimeout, StoredInput, StoredRetry, StoredTask,
};

/// True when `name` is a valid DAG, node, queue or signal name. A valid
/// name is not empty and has at most [`MAX_NAME_BYTES`] bytes. It has no
/// control character and no leading or trailing space.
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && name.trim() == name
        && !name.chars().any(char::is_control)
}

fn check_name(kind: &'static str, name: &str) -> Result<(), StoredDagError> {
    if valid_name(name) {
        Ok(())
    } else {
        Err(StoredDagError::InvalidName {
            kind,
            name: name.to_string(),
        })
    }
}

/// One node handle: a plain node, or a mapped node that still needs its
/// source.
enum Handle {
    Plain(DagTaskRef),
    Mapped(DagMapTaskRef, DagTaskRef),
}

impl Handle {
    const fn task(&self) -> &DagTaskRef {
        match self {
            Self::Plain(task) | Self::Mapped(_, task) => task,
        }
    }
}

impl StoredDagDocument {
    /// Check the document and build its [`DagDefinition`].
    ///
    /// The build runs every check of [`DagBuilder::build`]: cycles, input
    /// bindings, gates, compensators and conditions. It also checks the
    /// rules of a document: the schema version, the limits, one kind for
    /// each node, unique node names and known references.
    ///
    /// # Errors
    ///
    /// Returns the first problem as a [`StoredDagError`].
    pub fn compile(&self) -> Result<DagDefinition, StoredDagError> {
        self.check_shape()?;
        let mut builder = self
            .default_queue
            .as_ref()
            .map_or_else(DagBuilder::new, DagBuilder::with_default_queue);

        let mut handles: Vec<Handle> = Vec::with_capacity(self.tasks.len());
        let mut by_name: HashMap<&str, usize> = HashMap::with_capacity(self.tasks.len());
        for (index, task) in self.tasks.iter().enumerate() {
            let name = task.node_name().unwrap_or_default();
            if by_name.insert(name, index).is_some() {
                return Err(StoredDagError::DuplicateNode {
                    node: name.to_string(),
                });
            }
            let dispatch = task.dispatch_name().unwrap_or_default();
            let handle = match (&task.signal_gate, &task.map_over) {
                (Some(gate), _) => Handle::Plain(add_gate(&mut builder, gate)),
                (None, Some(_)) => {
                    let mapped = builder.map_activity_named(dispatch);
                    let plain = mapped.task_ref();
                    Handle::Mapped(mapped, plain)
                }
                (None, None) => Handle::Plain(builder.activity_named(dispatch)),
            };
            handles.push(handle);
        }

        let lookup = |node: &str, reference: &str| -> Result<DagTaskRef, StoredDagError> {
            by_name
                .get(reference)
                .map(|&i| handles[i].task().clone())
                .ok_or_else(|| StoredDagError::UnknownNode {
                    node: node.to_string(),
                    reference: reference.to_string(),
                })
        };

        for (task, handle) in self.tasks.iter().zip(&handles) {
            let name = task.node_name().unwrap_or_default();
            let mut node = handle.task().clone();
            for upstream in &task.upstream {
                node = node.upstream(&lookup(name, upstream)?);
            }
            if let Some(input) = &task.input_from {
                node = match input {
                    StoredInput::One(source) => node.input_from(&lookup(name, source)?),
                    StoredInput::All(sources) => {
                        let refs = sources
                            .iter()
                            .map(|s| lookup(name, s))
                            .collect::<Result<Vec<_>, _>>()?;
                        node.input_from_all(&refs.iter().collect::<Vec<_>>())
                    }
                    StoredInput::Aliased(sources) => {
                        let refs = sources
                            .iter()
                            .map(|(key, s)| Ok((key.as_str(), lookup(name, s)?)))
                            .collect::<Result<Vec<_>, StoredDagError>>()?;
                        let pairs: Vec<(&str, &DagTaskRef)> =
                            refs.iter().map(|(k, r)| (*k, r)).collect();
                        node.input_from_aliased(&pairs)
                    }
                };
            }
            if let Some(with) = &task.with {
                let template = crate::dag_template::Template::parse(with).map_err(|e| {
                    StoredDagError::Build(crate::dag::DagBuildError::InvalidInputTemplate {
                        task: task.dispatch_name().unwrap_or_default(),
                        message: e.to_string(),
                    })
                })?;
                for source in template.node_names() {
                    node = node.upstream(&lookup(name, source)?);
                }
                node = node.with_input(with.clone());
            }
            if let (Handle::Mapped(mapped, _), Some(source)) = (handle, &task.map_over) {
                let _ = mapped.clone().over(&lookup(name, source)?);
            }
            if let Some(rule) = task.trigger_rule {
                node = node.trigger_rule(rule.into());
            }
            if let Some(retry) = &task.retry {
                node = node.retry(retry.to_policy(name)?);
            }
            if let Some(timeout) = task.timeout {
                node = node.start_to_close(timeout.0);
            }
            if let Some(queue) = &task.queue {
                node = node.queue(queue.clone());
            }
            if let Some(policy) = task.map_failure {
                node = node.map_failure_policy(policy);
            }
            if let Some(compensate) = &task.compensate {
                node = node.compensate_named(compensate.clone());
            }
            if let Some(when) = &task.when {
                let _ = node.when(when.clone());
            }
        }
        builder.build().map_err(StoredDagError::Build)
    }

    /// The checks that need no builder: version, limits, names, and one
    /// kind for each node.
    fn check_shape(&self) -> Result<(), StoredDagError> {
        if self.harvest_dag != SCHEMA_VERSION {
            return Err(StoredDagError::UnsupportedSchema {
                found: self.harvest_dag,
                supported: SCHEMA_VERSION,
            });
        }
        check_name("DAG", &self.name)?;
        if let Some(schedule) = &self.schedule {
            schedule
                .to_policy()
                .map_err(|message| StoredDagError::InvalidSchedule { message })?;
        }
        if let Some(queue) = &self.default_queue {
            check_name("queue", queue)?;
        }
        if self.tasks.is_empty() {
            return Err(StoredDagError::NoTasks);
        }
        if self.tasks.len() > MAX_TASKS {
            return Err(StoredDagError::TooManyTasks {
                count: self.tasks.len(),
            });
        }
        let bytes = self.canonical_json()?.len();
        if bytes > MAX_DOCUMENT_BYTES {
            return Err(StoredDagError::TooLarge { bytes });
        }
        for (index, task) in self.tasks.iter().enumerate() {
            check_task(index, task)?;
        }
        Ok(())
    }
}

fn check_task(index: usize, task: &StoredTask) -> Result<(), StoredDagError> {
    let Some(name) = task.node_name() else {
        return Err(StoredDagError::NodeKind { index });
    };
    check_name("node", name)?;
    // The mark splits a dispatched name into its activity and its node, so
    // neither part can hold it.
    for (kind, part) in [
        ("activity", task.activity.as_deref()),
        ("node id", task.id.as_deref()),
    ] {
        if let Some(part) = part {
            check_name(kind, part)?;
            if part.contains(crate::dag::NODE_ID_MARK) {
                return Err(StoredDagError::InvalidName {
                    kind,
                    name: part.to_string(),
                });
            }
        }
    }
    if let Some(queue) = &task.queue {
        check_name("queue", queue)?;
    }
    if let Some(compensate) = &task.compensate {
        check_name("compensator", compensate)?;
    }
    if let Some(gate) = &task.signal_gate {
        let misplaced = [
            ("map_over", task.map_over.is_some()),
            ("input_from", task.input_from.is_some()),
            ("with", task.with.is_some()),
            ("retry", task.retry.is_some()),
            ("timeout", task.timeout.is_some()),
            ("queue", task.queue.is_some()),
            ("map_failure", task.map_failure.is_some()),
            ("compensate", task.compensate.is_some()),
            ("id", task.id.is_some()),
        ];
        if let Some((field, _)) = misplaced.iter().find(|(_, set)| *set) {
            return Err(StoredDagError::GateField {
                node: name.to_string(),
                field,
            });
        }
        if gate.on_timeout.is_some() && gate.timeout.is_none() {
            return Err(StoredDagError::GateField {
                node: name.to_string(),
                field: "on_timeout without timeout",
            });
        }
        if gate.timeout.is_some_and(|t| t.0.is_zero()) {
            return Err(StoredDagError::ZeroTimeout {
                node: name.to_string(),
            });
        }
    }
    if task.map_failure.is_some() && task.map_over.is_none() {
        return Err(StoredDagError::MapFailureWithoutMap {
            node: name.to_string(),
        });
    }
    if task.timeout.is_some_and(|t| t.0.is_zero()) {
        return Err(StoredDagError::ZeroTimeout {
            node: name.to_string(),
        });
    }
    Ok(())
}

fn add_gate(builder: &mut DagBuilder, gate: &StoredGate) -> DagTaskRef {
    match gate.timeout {
        Some(timeout) => {
            let action = match gate.on_timeout {
                Some(StoredGateTimeout::Continue) => GateTimeoutAction::Continue,
                Some(StoredGateTimeout::Fail) | None => GateTimeoutAction::FailRun,
            };
            builder.signal_gate_with_timeout(gate.signal.clone(), timeout.0, action)
        }
        None => builder.signal_gate(gate.signal.clone()),
    }
}

impl StoredDagDocument {
    /// The document of a compiled DAG, so a `#[dag]` function can move to
    /// the store.
    ///
    /// `default_queue` is the default queue of the DAG, as in
    /// [`DagInfo`](crate::info::DagInfo). The document states each setting
    /// explicitly, so [`compile`](Self::compile) gives back the same
    /// definition.
    ///
    /// # Errors
    ///
    /// - [`StoredDagError::ClosureCondition`] for a condition closure. Use
    ///   [`DagTaskRef::when`] instead.
    /// - [`StoredDagError::DuplicateNode`] when two nodes share a name.
    /// - [`StoredDagError::Unrepresentable`] for a wait below one
    ///   millisecond.
    pub fn from_definition(
        name: &str,
        default_queue: Option<&str>,
        definition: &DagDefinition,
    ) -> Result<Self, StoredDagError> {
        let tasks = definition.tasks();
        let names: Vec<&str> = tasks.iter().map(crate::dag::DagTask::node_name).collect();
        let mut seen = std::collections::HashSet::new();
        for task_name in &names {
            if !seen.insert(*task_name) {
                return Err(StoredDagError::DuplicateNode {
                    node: (*task_name).to_string(),
                });
            }
        }
        let name_of = |i: usize| names.get(i).copied().unwrap_or_default().to_string();

        let mut out = Vec::with_capacity(tasks.len());
        for task in tasks {
            let node = task.node_name();
            let activity = crate::dag::base_activity_name(&task.activity_name);
            let when = match &task.condition {
                None => None,
                Some(condition) => {
                    Some(condition.source().map(str::to_string).ok_or_else(|| {
                        StoredDagError::ClosureCondition {
                            node: node.to_string(),
                        }
                    })?)
                }
            };
            let trigger_rule =
                (task.trigger_rule != TriggerRule::AllSuccess).then(|| (&task.trigger_rule).into());
            let upstream = task.upstreams.iter().map(|&i| name_of(i)).collect();
            if let Some(gate) = &task.signal {
                out.push(StoredTask {
                    signal_gate: Some(StoredGate {
                        signal: gate.signal_name.clone(),
                        timeout: gate
                            .timeout
                            .map(|t| DocDuration::exact(node, t))
                            .transpose()?,
                        on_timeout: gate.timeout.map(|_| match gate.on_timeout {
                            GateTimeoutAction::FailRun => StoredGateTimeout::Fail,
                            GateTimeoutAction::Continue => StoredGateTimeout::Continue,
                        }),
                    }),
                    upstream,
                    trigger_rule,
                    when,
                    ..StoredTask::default()
                });
                continue;
            }
            let (input_from, with) = stored_input(task.input_from.as_ref(), &name_of);
            let map_over = task.map_upstream.map(name_of);
            out.push(StoredTask {
                id: task
                    .activity_name
                    .contains(crate::dag::NODE_ID_MARK)
                    .then(|| node.to_string()),
                activity: Some(activity.to_string()),
                map_failure: (map_over.is_some()
                    && task.map_failure_policy != MapFailurePolicy::FailFast)
                    .then_some(task.map_failure_policy),
                map_over,
                upstream,
                trigger_rule,
                when,
                input_from,
                with,
                retry: task
                    .retry_policy
                    .as_ref()
                    .map(|p| StoredRetry::from_policy(node, p))
                    .transpose()?,
                timeout: task
                    .start_to_close
                    .map(|t| DocDuration::exact(node, t))
                    .transpose()?,
                queue: task
                    .queue
                    .clone()
                    .filter(|q| Some(q.as_str()) != default_queue),
                compensate: task.compensate.clone(),
                signal_gate: None,
            });
        }
        Ok(Self {
            harvest_dag: SCHEMA_VERSION,
            name: name.to_string(),
            default_queue: default_queue.map(str::to_string),
            tasks: out,
            schedule: None,
        })
    }

    /// The document of a registered `#[dag]`.
    ///
    /// # Errors
    ///
    /// Returns [`StoredDagError::Build`] when the DAG does not build, and
    /// the errors of [`from_definition`](Self::from_definition).
    pub fn from_dag_info(info: &crate::info::DagInfo) -> Result<Self, StoredDagError> {
        let mut builder = info
            .default_queue
            .map_or_else(DagBuilder::new, DagBuilder::with_default_queue);
        (info.builder)(&mut builder);
        let definition = builder.build().map_err(StoredDagError::Build)?;
        Self::from_definition(info.name, info.default_queue, &definition)
    }
}

/// The `input_from` and the `with` of a document task, from the binding of a
/// compiled task.
fn stored_input(
    binding: Option<&DagInputBinding>,
    name_of: &dyn Fn(usize) -> String,
) -> (Option<StoredInput>, Option<serde_json::Value>) {
    match binding {
        None => (None, None),
        Some(DagInputBinding::Template(template)) => {
            (None, Some(template.template.source().clone()))
        }
        Some(DagInputBinding::Single(i)) => (Some(StoredInput::One(name_of(*i))), None),
        Some(DagInputBinding::Merged(sources))
            if sources.iter().all(|s| s.key == name_of(s.upstream_index)) =>
        {
            let all = sources.iter().map(|s| name_of(s.upstream_index)).collect();
            (Some(StoredInput::All(all)), None)
        }
        Some(DagInputBinding::Merged(sources)) => {
            let aliased = sources
                .iter()
                .map(|s| (s.key.clone(), name_of(s.upstream_index)))
                .collect::<BTreeMap<_, _>>();
            (Some(StoredInput::Aliased(aliased)), None)
        }
    }
}
