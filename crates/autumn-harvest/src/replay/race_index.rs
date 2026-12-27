//! The timer and signal positions that a settled deadline race reads.
//!
//! A signal or a child races against a deadline timer. The settle of that
//! race asks the history for one event by its id. That event is the start or
//! a late fire of the timer, or a late signal of the same name. In most histories no such event exists. A walk then
//! reads the whole tail, so a replay of R races cost O(R²).
//! `docs/performance-race-settle.md` records the measurement.

use std::cell::RefCell;
use std::collections::HashMap;

use super::HistoryMatcher;
use super::scan_set::ConsumedView;
use crate::activity_scan_index::SkipList;
use crate::event::WorkflowEvent;

/// The indexes of one matcher, one for each kind of event.
///
/// Each kind has its own index, so a lookup never pays for a kind that the
/// workflow does not ask for. A race that a signal wins asks for fires only,
/// and such a history holds few of them.
#[derive(Debug)]
pub(super) struct RaceIndexes {
    /// The `TimerStarted` events, by timer id.
    starts: RefCell<PositionIndex>,
    /// The `TimerFired` events, by timer id.
    fires: PositionIndex,
    /// The `SignalReceived` events, by signal name.
    signals: PositionIndex,
    /// The `TimerStarted` that the last signal race matched. The caller asks
    /// for the start of the same timer next, so this answers with no lookup.
    pub(super) last_start: Option<usize>,
}

impl Default for RaceIndexes {
    fn default() -> Self {
        Self {
            starts: RefCell::new(PositionIndex::new(started_id)),
            fires: PositionIndex::new(fired_id),
            signals: PositionIndex::new(signal_id),
            last_start: None,
        }
    }
}

fn started_id(event: &WorkflowEvent) -> Option<&str> {
    match event {
        WorkflowEvent::TimerStarted { timer_id, .. } => Some(timer_id.as_str()),
        _ => None,
    }
}

fn fired_id(event: &WorkflowEvent) -> Option<&str> {
    match event {
        WorkflowEvent::TimerFired { timer_id } => Some(timer_id.as_str()),
        _ => None,
    }
}

fn signal_id(event: &WorkflowEvent) -> Option<&str> {
    match event {
        WorkflowEvent::SignalReceived { signal_name, .. } => Some(signal_name),
        _ => None,
    }
}

/// The positions of one kind of event, by id.
///
/// The index stays off until the walks have read as many events as the
/// history holds. A replay with one race then builds nothing.
///
/// Events only grow at the end (`append_consumed`) or lose and regain one
/// tail (`cut_view`). So a recorded position stays valid.
#[derive(Debug)]
struct PositionIndex {
    /// The id of an event of this kind, or `None` for any other event.
    id_of: fn(&WorkflowEvent) -> Option<&str>,
    /// The length of the history prefix that the index holds.
    indexed: usize,
    /// Whether the index is in use.
    built: bool,
    /// The events that unindexed lookups walked.
    walked: usize,
    by_id: HashMap<String, SkipList>,
}

impl PositionIndex {
    fn new(id_of: fn(&WorkflowEvent) -> Option<&str>) -> Self {
        Self {
            id_of,
            indexed: 0,
            built: false,
            walked: 0,
            by_id: HashMap::new(),
        }
    }

    /// The first event of `id` at or after `from` that `skip` does not hold.
    ///
    /// An event that `skip` holds must stay held, because [`SkipList`] never
    /// visits it again.
    fn first(
        &mut self,
        events: &[WorkflowEvent],
        id: &str,
        from: usize,
        skip: impl Fn(usize) -> bool,
    ) -> Option<usize> {
        self.built |= self.walked >= events.len();
        if self.built {
            self.extend(events);
            // A cut view hides the tail, so no position past it counts.
            return self
                .by_id
                .get_mut(id)?
                .first_unconsumed(from, skip)
                .filter(|&p| p < events.len());
        }
        let found = (from..events.len()).find(|&p| {
            #[cfg(test)]
            crate::activity_scan_index::steps::count();
            (self.id_of)(&events[p]) == Some(id) && !skip(p)
        });
        let end = found.map_or(events.len(), |p| p + 1);
        self.walked = self.walked.saturating_add(end.saturating_sub(from));
        found
    }

    /// Adds the events after the indexed prefix.
    fn extend(&mut self, events: &[WorkflowEvent]) {
        for (position, event) in events.iter().enumerate().skip(self.indexed) {
            #[cfg(test)]
            crate::activity_scan_index::steps::count();
            let Some(id) = (self.id_of)(event) else {
                continue;
            };
            // Copy the id only for its first event.
            if let Some(positions) = self.by_id.get_mut(id) {
                positions.push(position);
            } else {
                self.by_id.entry(id.to_owned()).or_default().push(position);
            }
        }
        self.indexed = self.indexed.max(events.len());
    }
}

impl HistoryMatcher {
    /// Consumes the late fire of the deadline of a race that a signal or a
    /// child won before `from`.
    ///
    /// History does not always record a fire. If the timer fires only after
    /// this replay cycle, the next replay finds and consumes it.
    pub(super) fn consume_stray_fire(&mut self, timer_id: &str, from: usize) {
        let consumed = ConsumedView {
            out_of_order: &self.consumed_out_of_order_events,
            signals: &self.consumed_signal_events,
            transparent: &self.transparent_events,
        };
        let fire = self
            .race_indexes
            .fires
            .first(&self.events, timer_id, from, |p| consumed.contains(p));
        if let Some(at) = fire {
            self.consumed_out_of_order_events.insert(at);
        }
    }

    /// Excuses the signal that lost a race to a deadline fire before `from`.
    ///
    /// The first matching signal recorded after the fire is the exact event
    /// that lost the race. It stays deliverable to a later signal wait. If
    /// the timeout branch intentionally ignores it, the completed history
    /// must still pass the strict unconsumed check. Each race claims a
    /// distinct loser, so the lookup skips the signals already claimed.
    pub(super) fn excuse_late_race_signal(&mut self, signal_name: &str, from: usize) {
        let claimed = &self.late_race_signal_events;
        let loser = self
            .race_indexes
            .signals
            .first(&self.events, signal_name, from, |p| claimed.contains(&p));
        if let Some(at) = loser {
            self.late_race_signal_events.insert(at);
        }
    }

    /// Whether recorded history holds a `TimerStarted` of `timer_id`.
    pub(super) fn timer_started_anywhere(&self, timer_id: &str) -> bool {
        let last = self.race_indexes.last_start;
        if last
            .and_then(|p| self.events.get(p))
            .and_then(started_id)
            .is_some_and(|id| id == timer_id)
        {
            return true;
        }
        self.race_indexes
            .starts
            .borrow_mut()
            .first(&self.events, timer_id, 0, |_| false)
            .is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::TimerId;

    /// Event `kind` of the timer or signal `id`.
    fn event(kind: u8, id: u8) -> WorkflowEvent {
        let timer_id = TimerId::new(format!("t{id}"));
        match kind {
            0 => WorkflowEvent::TimerStarted {
                timer_id,
                duration_secs: 1,
            },
            1 => WorkflowEvent::TimerFired { timer_id },
            2 => WorkflowEvent::SignalReceived {
                signal_name: format!("t{id}"),
                payload: serde_json::Value::Null,
            },
            _ => WorkflowEvent::MarkerRecorded {
                name: "m".into(),
                details: serde_json::Value::Null,
            },
        }
    }

    /// Turns every index of `m` on, or keeps it off.
    fn use_index(m: &mut HistoryMatcher, on: bool) {
        let indexes = &mut m.race_indexes;
        for index in [
            indexes.starts.get_mut(),
            &mut indexes.fires,
            &mut indexes.signals,
        ] {
            index.built = on;
            index.walked = 0;
        }
    }

    #[test]
    fn a_first_lookup_builds_no_index_and_a_repeat_does() {
        let m = HistoryMatcher::new(vec![event(0, 0), event(3, 0), event(3, 0)]);
        assert!(!m.timer_started_anywhere("t1"));
        assert!(!m.race_indexes.starts.borrow().built);
        assert!(m.timer_started_anywhere("t0"));
        assert!(m.race_indexes.starts.borrow().built);
    }

    #[test]
    fn a_cut_view_hides_the_indexed_tail() {
        let mut m = HistoryMatcher::new(vec![event(3, 0), event(0, 0), event(1, 0), event(2, 0)]);
        use_index(&mut m, true);
        m.race_indexes.last_start = Some(1);
        assert!(m.timer_started_anywhere("t0"));
        m.race_indexes.fires.extend(&m.events);
        m.race_indexes.signals.extend(&m.events);
        let cut = m.cut_view(1).expect("a tail");
        assert!(!m.timer_started_anywhere("t0"));
        m.consume_stray_fire("t0", 0);
        m.excuse_late_race_signal("t0", 0);
        assert!(m.consumed_out_of_order_events.is_empty());
        assert!(m.late_race_signal_events.is_empty());
        m.restore_view(cut);
        assert!(m.timer_started_anywhere("t0"));
        m.consume_stray_fire("t0", 0);
        m.excuse_late_race_signal("t0", 0);
        assert!(m.consumed_out_of_order_events.contains(&2));
        assert!(m.late_race_signal_events.contains(&3));
    }

    proptest::proptest! {
        /// Under any order of lookups and appends, the index gives the
        /// result of the plain walk.
        #[test]
        fn the_index_matches_the_walk(
            events in proptest::collection::vec((0..4_u8, 0..3_u8), 0..60),
            steps in proptest::collection::vec((0..4_u8, 0..4_u8, 0..64_usize), 1..60),
        ) {
            let events: Vec<_> = events.into_iter().map(|(k, id)| event(k, id)).collect();
            let mut by_index = HistoryMatcher::new(events.clone());
            use_index(&mut by_index, true);
            let mut by_walk = HistoryMatcher::new(events);
            for (step, id, from) in steps {
                use_index(&mut by_walk, false);
                let name = format!("t{id}");
                let from = from.min(by_walk.events.len());
                match step {
                    0 => proptest::prop_assert_eq!(
                        by_index.timer_started_anywhere(&name),
                        by_walk.timer_started_anywhere(&name)
                    ),
                    1 => {
                        by_index.consume_stray_fire(&name, from);
                        by_walk.consume_stray_fire(&name, from);
                    }
                    2 => {
                        by_index.excuse_late_race_signal(&name, from);
                        by_walk.excuse_late_race_signal(&name, from);
                    }
                    _ => {
                        for m in [&mut by_index, &mut by_walk] {
                            m.events.push(event(1, id));
                            m.events.push(event(2, id));
                        }
                    }
                }
                proptest::prop_assert_eq!(
                    &by_index.consumed_out_of_order_events,
                    &by_walk.consumed_out_of_order_events
                );
                proptest::prop_assert_eq!(
                    &by_index.late_race_signal_events,
                    &by_walk.late_race_signal_events
                );
            }
        }
    }
}
