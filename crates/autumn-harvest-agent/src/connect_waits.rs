//! The open connect waits of a run, read from its history (issue #2965).
//!
//! The app gets one [`AuthorizationNotice`](crate::AuthorizationNotice) for
//! each connect wait. The app can lose that notice. It can also learn from
//! another source that an end user connected an account, such as a San
//! Mateo connection webhook. It then reads the open waits and answers each
//! one:
//!
//! - `postgres::pending_authorizations` and `sqlite::pending_authorizations`
//!   read the open waits of one run.
//! - `postgres::waiting_authorizations` and `sqlite::waiting_authorizations`
//!   read the open waits of one end user, over all running runs.
//!
//! A run that parks a call sets the search attribute [`AUTHORIZATION_ATTR`].
//! The cross-run read lists only the runs that carry it. The attribute never
//! goes back to `false`, because a run can park again. The history is the
//! source of truth for each wait.
//!
//! The read is history only, so it appends no event and never changes a run.
//! An answer to a wait that already ended stays unread, so a stale read never
//! ends a later wait.

use autumn_harvest::ExecutionId;
use autumn_harvest::event::WorkflowEvent;
use serde::{Deserialize, Serialize};

use crate::agent::INTERRUPT_SIGNAL;
use crate::authorization::{EndUserId, authorization_call_id};
use crate::delivery::ParkedAuthorization;
use crate::workflow::agent_authorization_notice_info;

/// The search attribute of a run that parked a call on a connect wait.
pub const AUTHORIZATION_ATTR: &str = "agent_authorization";

/// The timer prefix of a signal wait with a deadline: the shape of the wait
/// of a run that is not live. The engine owns the name.
const SIGNAL_TIMEOUT_PREFIX: &str = "__signal_timeout:";

/// The timer prefix of a general race: the shape of the wait of a live run.
/// The engine owns the name.
const RACE_TIMER_PREFIX: &str = "__race:";

/// One open connect wait.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingAuthorization {
    /// The run that waits. Send the answer to it.
    pub execution_id: ExecutionId,
    /// The authorization signal that ends the wait.
    pub signal: String,
    /// The notice of the wait: the tool, the end user and the request.
    ///
    /// It is `None` only when the notice was over the activity input cap,
    /// so the run sent no notice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<ParkedAuthorization>,
}

impl PendingAuthorization {
    /// The end user that the wait is for, if the notice names one.
    #[must_use]
    pub fn end_user(&self) -> Option<&EndUserId> {
        self.notice
            .as_ref()
            .and_then(|notice| notice.principal.as_ref())
            .map(|principal| &principal.end_user_id)
    }

    /// The integration that the tool needs, if the notice names it.
    #[must_use]
    pub fn integration(&self) -> Option<&str> {
        self.notice
            .as_ref()
            .map(|notice| notice.request.integration.as_str())
    }
}

/// One wait while the scan reads the history.
struct Open {
    signal: String,
    notice: Option<ParkedAuthorization>,
    /// The deadline timer of the wait, once the history starts it.
    timer: Option<String>,
}

impl Open {
    /// Whether the wait is the plain signal wait of a run that is not live.
    /// Only a live wait races an interrupt.
    fn plain(&self) -> bool {
        self.timer
            .as_deref()
            .is_some_and(|timer| timer.starts_with(SIGNAL_TIMEOUT_PREFIX))
    }
}

/// The connect waits of `events` that are still open, in the order that they
/// started. The backends read it. A custom store of the history can call it
/// too.
///
/// A wait opens with its notice activity, or with the deadline timer of its
/// signal when the run sent no notice. The tool calls of one run run one
/// after another, so the next race timer after a notice is the deadline of
/// that wait. A wait closes when its signal arrives, when its deadline fires,
/// or when an interrupt ends it. Only a plain wait never reads an interrupt.
/// A live race that finds the interrupt already queued arms no timer, so the
/// interrupt also closes a wait with no timer yet. `answered` names a signal
/// that is queued but not read yet, which also closes its wait.
///
/// The notice of a live wait can be over the activity input cap. The
/// history then has no record of its signal, so this read does not show it. The search
/// attribute `agent_status` of the agent reads `waiting_authorization`
/// during it.
pub fn open_authorization_waits(
    exec: ExecutionId,
    events: &[WorkflowEvent],
    answered: impl Fn(&str) -> bool,
) -> Vec<PendingAuthorization> {
    let notice_name = agent_authorization_notice_info().name;
    let mut open: Vec<Open> = Vec::new();
    for event in events {
        match event {
            WorkflowEvent::ActivityScheduled { name, input, .. } if name == notice_name => {
                let Ok(notice) = serde_json::from_value::<ParkedAuthorization>(input.clone())
                else {
                    continue;
                };
                if !open.iter().any(|wait| wait.signal == notice.signal) {
                    open.push(Open {
                        signal: notice.signal.clone(),
                        notice: Some(notice),
                        timer: None,
                    });
                }
            }
            WorkflowEvent::TimerStarted { timer_id, .. } => {
                start_timer(&mut open, timer_id.as_str());
            }
            WorkflowEvent::TimerFired { timer_id } => {
                open.retain(|wait| wait.timer.as_deref() != Some(timer_id.as_str()));
            }
            WorkflowEvent::SignalReceived { signal_name, .. }
                if signal_name == INTERRUPT_SIGNAL =>
            {
                open.retain(Open::plain);
            }
            WorkflowEvent::SignalReceived { signal_name, .. } => {
                open.retain(|wait| &wait.signal != signal_name);
            }
            _ => {}
        }
    }
    open.into_iter()
        .filter(|wait| !answered(&wait.signal))
        .map(|wait| PendingAuthorization {
            execution_id: exec,
            signal: wait.signal,
            notice: wait.notice,
        })
        .collect()
}

/// Bind the timer `timer_id` to the wait that it bounds, if any.
fn start_timer(open: &mut Vec<Open>, timer_id: &str) {
    if let Some(signal) = deadline_signal(timer_id) {
        if authorization_call_id(signal).is_none() {
            return;
        }
        if let Some(wait) = open.iter_mut().find(|wait| wait.signal == signal) {
            wait.timer.get_or_insert_with(|| timer_id.to_owned());
        } else {
            open.push(Open {
                signal: signal.to_owned(),
                notice: None,
                timer: Some(timer_id.to_owned()),
            });
        }
    } else if timer_id.starts_with(RACE_TIMER_PREFIX)
        && let Some(wait) = open.iter_mut().rev().find(|wait| wait.timer.is_none())
    {
        wait.timer = Some(timer_id.to_owned());
    }
}

/// The signal that a signal-or-deadline timer bounds, if `timer_id` is one.
fn deadline_signal(timer_id: &str) -> Option<&str> {
    let rest = timer_id.strip_prefix(SIGNAL_TIMEOUT_PREFIX)?;
    let (seq, signal) = rest.split_once(':')?;
    seq.parse::<u64>().ok()?;
    Some(signal)
}

#[cfg(test)]
mod tests {
    use autumn_harvest::types::{ActivityExecId, TimerId};
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;
    use crate::authorization::{AuthorizationRequest, Principal, authorization_signal};
    use crate::message::RunId;

    fn exec() -> ExecutionId {
        ExecutionId::new_for_shard(autumn_harvest::ShardId::new(0))
    }

    fn notice(exec: ExecutionId, signal: &str, user: &str) -> ParkedAuthorization {
        ParkedAuthorization {
            run_id: RunId::new("run-1"),
            execution_id: exec,
            agent_id: None,
            session_id: None,
            principal: Some(Principal::end_user(user)),
            signal: signal.to_owned(),
            tool: "calendar".to_owned(),
            request: AuthorizationRequest::new("google-calendar")
                .connect_url("https://app.test/connect"),
            timeout_secs: 60,
        }
    }

    fn scheduled(parked: &ParkedAuthorization) -> WorkflowEvent {
        WorkflowEvent::ActivityScheduled {
            activity_id: ActivityExecId::new(),
            name: agent_authorization_notice_info().name.to_owned(),
            input: serde_json::to_value(parked).unwrap(),
            queue: "default".to_owned(),
            result_cap: None,
        }
    }

    fn timer(id: &str) -> WorkflowEvent {
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(id),
            duration_secs: 60,
        }
    }

    fn fired(id: &str) -> WorkflowEvent {
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new(id),
        }
    }

    fn signal(name: &str) -> WorkflowEvent {
        WorkflowEvent::SignalReceived {
            signal_name: name.to_owned(),
            payload: json!({"outcome": "connected"}),
        }
    }

    fn signals(waits: &[PendingAuthorization]) -> Vec<&str> {
        waits.iter().map(|wait| wait.signal.as_str()).collect()
    }

    #[test]
    fn a_live_wait_is_open_until_its_answer() {
        let exec = exec();
        let name = authorization_signal(1, 0, 0, "c1");
        let parked = notice(exec, &name, "u1");
        let mut events = vec![scheduled(&parked), timer("__race:0:2")];
        let waits = open_authorization_waits(exec, &events, |_| false);
        assert_eq!(signals(&waits), vec![name.as_str()]);
        assert_eq!(waits[0].end_user(), Some(&EndUserId::new("u1")));
        assert_eq!(waits[0].integration(), Some("google-calendar"));
        assert_eq!(waits[0].execution_id, exec);

        events.push(signal(&name));
        assert_eq!(open_authorization_waits(exec, &events, |_| false).len(), 0);
    }

    #[test]
    fn a_queued_answer_closes_the_wait() {
        let exec = exec();
        let name = authorization_signal(1, 0, 0, "c1");
        let events = vec![scheduled(&notice(exec, &name, "u1")), timer("__race:0:2")];
        assert_eq!(
            open_authorization_waits(exec, &events, |s| s == name).len(),
            0
        );
    }

    #[test]
    fn a_deadline_closes_a_live_and_a_plain_wait() {
        let exec = exec();
        let live = authorization_signal(1, 0, 0, "c1");
        let events = vec![
            scheduled(&notice(exec, &live, "u1")),
            timer("__race:3:2"),
            fired("__race:3:2"),
        ];
        assert_eq!(open_authorization_waits(exec, &events, |_| false).len(), 0);

        let plain = authorization_signal(1, 0, 0, "c2");
        let deadline = format!("__signal_timeout:4:{plain}");
        let events = vec![
            scheduled(&notice(exec, &plain, "u1")),
            timer(&deadline),
            fired(&deadline),
        ];
        assert_eq!(open_authorization_waits(exec, &events, |_| false).len(), 0);
    }

    #[test]
    fn an_interrupt_ends_a_live_wait_only() {
        let exec = exec();
        let live = authorization_signal(1, 0, 0, "c1");
        let events = vec![
            scheduled(&notice(exec, &live, "u1")),
            timer("__race:0:2"),
            signal(INTERRUPT_SIGNAL),
        ];
        assert_eq!(open_authorization_waits(exec, &events, |_| false).len(), 0);

        let plain = authorization_signal(1, 0, 0, "c2");
        let events = vec![
            scheduled(&notice(exec, &plain, "u1")),
            timer(&format!("__signal_timeout:0:{plain}")),
            signal(INTERRUPT_SIGNAL),
        ];
        assert_eq!(
            signals(&open_authorization_waits(exec, &events, |_| false)),
            vec![plain.as_str()]
        );
    }

    #[test]
    fn an_interrupt_before_the_race_timer_ends_the_wait() {
        let exec = exec();
        let name = authorization_signal(1, 0, 0, "c1");
        let events = vec![
            scheduled(&notice(exec, &name, "u1")),
            signal(INTERRUPT_SIGNAL),
        ];
        assert_eq!(open_authorization_waits(exec, &events, |_| false).len(), 0);
    }

    #[test]
    fn a_plain_wait_without_a_notice_still_shows() {
        let exec = exec();
        let name = authorization_signal(2, 1, 0, "c9");
        let events = vec![timer(&format!("__signal_timeout:7:{name}"))];
        let waits = open_authorization_waits(exec, &events, |_| false);
        assert_eq!(signals(&waits), vec![name.as_str()]);
        assert_eq!(waits[0].notice, None);
        assert_eq!(waits[0].end_user(), None);
    }

    #[test]
    fn other_timers_and_signals_change_nothing() {
        let exec = exec();
        let name = authorization_signal(1, 0, 0, "c1");
        let events = vec![
            timer("__signal_timeout:0:tool_approval:1:0:x"),
            fired("__signal_timeout:0:tool_approval:1:0:x"),
            scheduled(&notice(exec, &name, "u1")),
            timer("__race:5:2"),
            signal("tool_approval:1:0:x"),
            timer("user-timer"),
            fired("user-timer"),
        ];
        assert_eq!(
            signals(&open_authorization_waits(exec, &events, |_| false)),
            vec![name.as_str()]
        );
    }

    #[test]
    fn a_closed_wait_does_not_take_the_next_race_timer() {
        let exec = exec();
        let first = authorization_signal(1, 0, 0, "c1");
        let second = authorization_signal(1, 0, 1, "c1");
        let events = vec![
            scheduled(&notice(exec, &first, "u1")),
            timer("__race:0:2"),
            signal(&first),
            scheduled(&notice(exec, &second, "u1")),
            timer("__race:1:2"),
            fired("__race:0:2"),
        ];
        assert_eq!(
            signals(&open_authorization_waits(exec, &events, |_| false)),
            vec![second.as_str()]
        );
    }

    proptest! {
        /// A wait whose own signal arrived never reads as open, whatever
        /// the other events are.
        #[test]
        fn an_answered_wait_never_reads_as_open(
            noise in proptest::collection::vec(0u8..5, 0..12),
            calls in 1usize..4,
        ) {
            let exec = exec();
            let mut events = Vec::new();
            for call in 0..calls {
                let name = authorization_signal(1, call, 0, &format!("c{call}"));
                events.push(scheduled(&notice(exec, &name, "u1")));
                events.push(timer(&format!("__race:{call}:2")));
                for (i, kind) in noise.iter().enumerate() {
                    events.push(match kind {
                        0 => timer(&format!("user-{i}")),
                        1 => fired(&format!("user-{i}")),
                        2 => signal("tool_approval:1:0:z"),
                        3 => timer(&format!("__signal_timeout:{i}:tool_approval:1:0:z")),
                        _ => signal("unrelated"),
                    });
                }
                events.push(signal(&name));
            }
            let open = open_authorization_waits(exec, &events, |_| false);
            prop_assert!(open.is_empty(), "{open:?}");
        }
    }
}
