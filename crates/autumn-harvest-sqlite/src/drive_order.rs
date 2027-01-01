//! The order in which a driver pass drives its running runs.
//!
//! # Contract
//!
//! A pass drives each running run once. [`DriveOrder::next`] gives the next
//! run by the Postgres claim order:
//!
//! 1. The highest priority first.
//! 2. Among runs of one priority, the fairness key with the smallest lag
//!    in the queue of the run, as `queue_fairness::FairClock::pick` takes it.
//!    [`DriveOrder::by_priority`] skips this step, as a Postgres claim with
//!    no `fairness_keys` does.
//! 3. The start order breaks each tie.
//!
//! A claim charges the key of its run in the claim transaction. The caller
//! then gives the stored state of that key to [`DriveOrder::charged`], so
//! the rest of the pass sees the charge. A run that claims nothing changes
//! no lag.
//!
//! The pick reads each key of the priority level at each step. So a pass
//! costs the runs times the keys of a level. Keys are few next to runs.

use std::collections::{BTreeMap, HashMap, VecDeque};

use autumn_harvest::ExecutionId;
use autumn_harvest::queue_fairness::{FairPass, fair_lag};

use crate::fairness::FairState;
use crate::store::DriveRow;

/// The runs of one queue and key at one priority, in start order.
#[derive(Debug)]
struct Lane {
    queue_name: String,
    fairness_key: String,
    runs: VecDeque<(usize, ExecutionId)>,
}

/// The fair claim state of one queue.
#[derive(Debug, Default)]
struct Clock {
    keys: HashMap<String, FairPass>,
    v: f64,
}

impl Clock {
    fn lag(&self, key: &str) -> f64 {
        fair_lag(self.keys.get(key).map(|state| state.pass), self.v)
    }

    fn set(&mut self, key: &str, pass: FairPass) {
        self.v = self.v.max(pass.last_start);
        self.keys.insert(key.to_owned(), pass);
    }
}

/// The drive order of one pass. See the module contract.
#[derive(Debug, Default)]
pub struct DriveOrder {
    /// The lanes of each priority, highest first.
    levels: BTreeMap<std::cmp::Reverse<i32>, Vec<Lane>>,
    clocks: HashMap<String, Clock>,
}

impl DriveOrder {
    /// The order of `rows`, which come in start order, under the stored
    /// fair claim `states`.
    #[must_use]
    pub fn new(rows: Vec<DriveRow>, states: Vec<FairState>) -> Self {
        let mut order = Self::default();
        for state in states {
            order
                .clocks
                .entry(state.queue_name)
                .or_default()
                .set(&state.fairness_key, state.pass);
        }
        for (start, row) in rows.into_iter().enumerate() {
            let lanes = order
                .levels
                .entry(std::cmp::Reverse(row.priority))
                .or_default();
            let index = lanes
                .iter()
                .position(|lane| {
                    lane.queue_name == row.queue_name && lane.fairness_key == row.fairness_key
                })
                .unwrap_or_else(|| {
                    lanes.push(Lane {
                        queue_name: row.queue_name,
                        fairness_key: row.fairness_key,
                        runs: VecDeque::new(),
                    });
                    lanes.len() - 1
                });
            lanes[index].runs.push_back((start, row.exec_id));
        }
        order
    }

    /// The order of `rows`, which come in start order, by priority alone.
    /// Each run has the same key, so start order breaks each tie.
    #[must_use]
    pub fn by_priority(rows: Vec<DriveRow>) -> Self {
        let rows = rows
            .into_iter()
            .map(|row| DriveRow {
                queue_name: String::new(),
                fairness_key: String::new(),
                ..row
            })
            .collect();
        Self::new(rows, Vec::new())
    }

    /// The next run to drive, and the queue and key that its claim charges.
    /// `None` when each run had its turn.
    pub fn next(&mut self) -> Option<(ExecutionId, String, String)> {
        loop {
            let mut level = self.levels.first_entry()?;
            let lanes = level.get_mut();
            let clocks = &self.clocks;
            let lag = |lane: &Lane| {
                clocks
                    .get(&lane.queue_name)
                    .map_or(0.0, |clock| clock.lag(&lane.fairness_key))
            };
            let pick = lanes
                .iter()
                .enumerate()
                .filter_map(|(index, lane)| lane.runs.front().map(|(start, _)| (index, *start)))
                .min_by(|(a, a_start), (b, b_start)| {
                    lag(&lanes[*a])
                        .total_cmp(&lag(&lanes[*b]))
                        .then(a_start.cmp(b_start))
                });
            let Some((index, _)) = pick else {
                level.remove();
                continue;
            };
            let lane = &mut lanes[index];
            let (_, exec) = lane.runs.pop_front()?;
            return Some((exec, lane.queue_name.clone(), lane.fairness_key.clone()));
        }
    }

    /// The state of `fairness_key` in `queue_name` that this order holds.
    #[must_use]
    pub fn pass_of(&self, queue_name: &str, fairness_key: &str) -> Option<FairPass> {
        self.clocks
            .get(queue_name)
            .and_then(|clock| clock.keys.get(fairness_key).copied())
    }

    /// Record the stored state of a key after a claim charged it.
    pub fn charged(&mut self, queue_name: &str, fairness_key: &str, pass: FairPass) {
        self.clocks
            .entry(queue_name.to_owned())
            .or_default()
            .set(fairness_key, pass);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use autumn_harvest::queue_fairness::fair_charge;

    fn row(n: u128, priority: i32, key: &str) -> DriveRow {
        DriveRow {
            exec_id: ExecutionId::from_uuid(uuid::Uuid::from_u128(n)),
            priority,
            queue_name: "q".to_owned(),
            fairness_key: key.to_owned(),
        }
    }

    /// Drain `order`, charging each pick at weight 1, as a claim does.
    fn drain(mut order: DriveOrder) -> Vec<u128> {
        let mut seen = Vec::new();
        let mut clock = HashMap::<(String, String), FairPass>::new();
        while let Some((exec, queue, key)) = order.next() {
            let v = clock
                .iter()
                .filter(|((q, _), _)| *q == queue)
                .map(|(_, p)| p.last_start)
                .fold(0.0, f64::max);
            let slot = (queue.clone(), key.clone());
            let pass = fair_charge(clock.get(&slot).map(|p| p.pass), v, 1.0);
            clock.insert(slot, pass);
            order.charged(&queue, &key, pass);
            seen.push(exec.as_uuid().as_u128());
        }
        seen
    }

    #[test]
    fn priority_orders_first_and_start_order_breaks_ties() {
        let order = DriveOrder::new(vec![row(1, 0, ""), row(2, 5, ""), row(3, 0, "")], vec![]);
        assert_eq!(drain(order), [2, 1, 3]);
    }

    #[test]
    fn keys_take_turns() {
        let rows = vec![
            row(1, 0, "a"),
            row(2, 0, "a"),
            row(3, 0, "a"),
            row(4, 0, "b"),
        ];
        assert_eq!(drain(DriveOrder::new(rows, vec![])), [1, 4, 2, 3]);
    }

    #[test]
    fn a_key_in_debt_waits() {
        let states = vec![FairState {
            queue_name: "q".to_owned(),
            fairness_key: "a".to_owned(),
            pass: FairPass {
                pass: 3.0,
                last_start: 2.0,
            },
        }];
        let rows = vec![row(1, 0, "a"), row(2, 0, "b"), row(3, 0, "b")];
        assert_eq!(drain(DriveOrder::new(rows, states)), [2, 3, 1]);
    }

    #[test]
    fn a_pick_with_no_charge_changes_no_lag() {
        let mut order =
            DriveOrder::new(vec![row(1, 0, "a"), row(2, 0, "a"), row(3, 0, "b")], vec![]);
        let picks: Vec<u128> = std::iter::from_fn(|| order.next())
            .map(|(exec, _, _)| exec.as_uuid().as_u128())
            .collect();
        assert_eq!(picks, [1, 2, 3]);
    }

    #[test]
    fn queues_keep_their_own_clocks() {
        let mut rows = vec![row(1, 0, "a"), row(2, 0, "a")];
        rows.push(DriveRow {
            queue_name: "other".to_owned(),
            ..row(3, 0, "a")
        });
        assert_eq!(drain(DriveOrder::new(rows, vec![])), [1, 3, 2]);
    }

    #[test]
    fn every_run_gets_exactly_one_turn() {
        let rows: Vec<DriveRow> = (0..50)
            .map(|n| {
                row(
                    n,
                    i32::try_from(n % 3).unwrap(),
                    ["a", "b", "c", "d"][(n % 4) as usize],
                )
            })
            .collect();
        let mut seen = drain(DriveOrder::new(rows, vec![]));
        seen.sort_unstable();
        assert_eq!(seen, (0..50).collect::<Vec<_>>());
    }
}
