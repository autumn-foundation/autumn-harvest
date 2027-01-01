//! An in-memory [`EventSource`] for tests and local development (issue #944).
//!
//! `MockSource` is a **supported, exported** adapter, not test-only scaffolding.
//! An embedder uses it to unit-test a mapping function and the whole dispatch
//! path with no broker and no Docker. That path covers idempotency, poison
//! isolation, throttle deferral and ack ordering. It also lets the connector's
//! own correctness suite run everywhere, including the deliberate-redelivery
//! and crash-recovery scenarios.

use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use super::message::{InboundMessage, MessageCoordinates, MessageHandle};
use super::source::{ConnectorError, EventSource};

#[derive(Debug, Default)]
struct MockState {
    pending: VecDeque<InboundMessage>,
    /// Delivered but not yet settled, keyed by handle token — the mock's
    /// analogue of an SQS message that is invisible rather than deleted.
    /// Retained so `abandon` can genuinely put a message back rather than
    /// dropping the only copy (see [`EventSource::abandon`] on `MockSource`).
    in_flight: std::collections::HashMap<String, InboundMessage>,
    acked: Vec<MessageHandle>,
    abandoned: Vec<MessageHandle>,
    nacked_for_dead_letter: Vec<MessageHandle>,
    closed: bool,
    /// How many times [`EventSource::recover`] rebuilt the mock.
    recovered: usize,
    /// Whether [`EventSource::recover`] fails, as a rebuild against a
    /// broker that is down does.
    fail_recover: bool,
}

/// An in-memory message source with observable acknowledgements.
#[derive(Debug, Clone)]
pub struct MockSource {
    stream: String,
    state: Arc<Mutex<MockState>>,
    lag: Arc<Mutex<Option<i64>>>,
    abandon_redelivers: bool,
}

impl MockSource {
    /// A source for `stream` with no messages queued.
    ///
    /// Models a broker that **does** redeliver an abandoned message (SQS's
    /// visibility timeout), matching the default in
    /// [`EventSource::abandon_redelivers`]. Use
    /// [`Self::without_redelivery`] for positional semantics.
    #[must_use]
    pub fn new(stream: impl Into<String>) -> Self {
        Self {
            stream: stream.into(),
            state: Arc::new(Mutex::new(MockState::default())),
            lag: Arc::new(Mutex::new(None)),
            abandon_redelivers: true,
        }
    }

    /// Model a positional broker whose `abandon` cannot force a redelivery
    /// (Kafka), so a retried offset wedges its partition until the consumer is
    /// rebuilt.
    #[must_use]
    pub const fn without_redelivery(mut self) -> Self {
        self.abandon_redelivers = false;
        self
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, MockState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Queue a message with explicit Kafka-shaped coordinates.
    pub fn push_kafka(&self, partition: i32, offset: i64, payload: impl AsRef<[u8]>) {
        self.push_kafka_keyed(partition, offset, None::<&[u8]>, payload);
    }

    /// Queue a Kafka-shaped message carrying a partition key.
    ///
    /// The keyed form exists so a test can exercise the per-key ordering
    /// remedy (mapping `ctx.key_str()` to a stable `workflow_id`) without a
    /// live broker.
    pub fn push_kafka_keyed(
        &self,
        partition: i32,
        offset: i64,
        key: Option<impl AsRef<[u8]>>,
        payload: impl AsRef<[u8]>,
    ) {
        let coordinates = MessageCoordinates::KafkaOffset {
            topic: self.stream.clone(),
            partition,
            offset,
        };
        let handle = MessageHandle::positioned(coordinates.render(), partition, offset);
        self.push_message(InboundMessage {
            coordinates,
            payload: payload.as_ref().to_vec(),
            key: key.map(|k| k.as_ref().to_vec()),
            headers: std::collections::BTreeMap::new(),
            handle,
        });
    }

    /// Queue a message with an opaque broker id (SQS-shaped).
    pub fn push_opaque(&self, id: impl Into<String>, payload: impl AsRef<[u8]>) {
        let id = id.into();
        let coordinates = MessageCoordinates::Opaque {
            stream: self.stream.clone(),
            id: id.clone(),
        };
        self.push_message(InboundMessage {
            coordinates,
            payload: payload.as_ref().to_vec(),
            key: None,
            headers: std::collections::BTreeMap::new(),
            handle: MessageHandle::opaque(id),
        });
    }

    /// Queue a fully-formed message (used to replay a redelivery verbatim).
    pub fn push_message(&self, message: InboundMessage) {
        self.lock().pending.push_back(message);
    }

    /// Set the lag this source reports.
    pub fn set_lag(&self, lag: Option<i64>) {
        *self
            .lag
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = lag;
    }

    /// Mark the source closed; further `receive` calls return
    /// [`ConnectorError::Closed`].
    pub fn close(&self) {
        self.lock().closed = true;
    }

    /// Handles the runtime acknowledged, in order.
    #[must_use]
    pub fn acked(&self) -> Vec<MessageHandle> {
        self.lock().acked.clone()
    }

    /// Handles the runtime nack'd toward broker-native dead-lettering.
    ///
    /// Distinct from [`Self::abandoned`]: the two are opposite intents (gentle
    /// transient retry vs. fastest possible redelivery so the broker's redrive
    /// claims the message), and an adapter like SQS implements them
    /// differently.
    #[must_use]
    pub fn nacked_for_dead_letter(&self) -> Vec<MessageHandle> {
        self.lock().nacked_for_dead_letter.clone()
    }

    /// Handles the runtime abandoned, in order.
    #[must_use]
    pub fn abandoned(&self) -> Vec<MessageHandle> {
        self.lock().abandoned.clone()
    }

    /// Make each later [`EventSource::recover`] fail (`true`) or work
    /// again (`false`).
    pub fn fail_recovery(&self, fail: bool) {
        self.lock().fail_recover = fail;
    }

    /// How many times [`EventSource::recover`] rebuilt the mock.
    #[must_use]
    pub fn recovers(&self) -> usize {
        self.lock().recovered
    }

    /// Number of messages still queued.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.lock().pending.len()
    }
}

#[async_trait]
impl EventSource for MockSource {
    fn stream(&self) -> &str {
        &self.stream
    }

    fn abandon_redelivers(&self) -> bool {
        self.abandon_redelivers
    }

    async fn receive(
        &self,
        max: usize,
        _timeout: std::time::Duration,
    ) -> Result<Vec<InboundMessage>, ConnectorError> {
        let mut state = self.lock();
        if state.closed && state.pending.is_empty() {
            return Err(ConnectorError::Closed);
        }
        let take = max.min(state.pending.len());
        let batch: Vec<InboundMessage> = state.pending.drain(..take).collect();
        // Retained so `abandon` can hand the message back rather than dropping
        // the only copy. A settled message is removed again, so this holds at
        // most the in-flight window.
        for message in &batch {
            state
                .in_flight
                .insert(message.handle.token.clone(), message.clone());
        }
        drop(state);
        Ok(batch)
    }

    async fn ack(&self, handle: &MessageHandle) -> Result<(), ConnectorError> {
        let mut state = self.lock();
        state.acked.push(handle.clone());
        state.in_flight.remove(&handle.token);
        drop(state);
        Ok(())
    }

    /// Release the committed prefix from custody.
    ///
    /// This overrides the default, which delegates to [`EventSource::ack`] with
    /// a **token-less** handle. This mock keys custody by token. The default would look up
    /// `""`, match nothing, and retain every positional (`push_kafka*`)
    /// message for the life of the source. A long-running harness would then
    /// grow with every message it ever processed. The handle has no token *by
    /// design*. A positional commit is a high-water mark over a contiguous
    /// prefix, not one message's acknowledgement, so it carries coordinates
    /// only.
    ///
    /// So the prefix is what is released: every retained copy for `partition`
    /// at or below `position`. A retained message with no `position` is left
    /// alone — it cannot be part of a positional prefix. `acked` still records
    /// the same bare positional handle the default would have passed, so a
    /// test observing acknowledgements sees no difference.
    async fn commit_position(&self, partition: i32, position: i64) -> Result<(), ConnectorError> {
        let mut state = self.lock();
        state.acked.push(MessageHandle {
            token: String::new(),
            partition: Some(partition),
            position: Some(position),
        });
        state.in_flight.retain(|_, message| {
            message.handle.partition != Some(partition)
                || message.handle.position.is_none_or(|p| p > position)
        });
        drop(state);
        Ok(())
    }

    fn has_native_dead_letter(&self) -> bool {
        // The mock can stand in for either adapter shape, so it advertises
        // support and lets a test choose the binding's dead-letter mode.
        true
    }

    /// Records the nack and drops the message.
    ///
    /// The real SQS call resets visibility so the queue redelivers and counts
    /// the receive toward `maxReceiveCount`, eventually moving it to the
    /// configured DLQ. The mock has no redrive policy to end that loop, so a
    /// redelivery here would spin any test that drains to empty. A test of the
    /// redelivery laps re-pushes the message explicitly.
    async fn nack_for_dead_letter(&self, handle: &MessageHandle) -> Result<(), ConnectorError> {
        let mut state = self.lock();
        state.nacked_for_dead_letter.push(handle.clone());
        state.in_flight.remove(&handle.token);
        drop(state);
        Ok(())
    }

    /// Records the handle and, when this mock advertises redelivery, puts the
    /// message back.
    ///
    /// `receive` has already removed it, so recording alone would make an
    /// abandoned message vanish. That breaks the `abandon_redelivers() ==
    /// true` promise. A retry-path test would then silently miss the
    /// successful delivery it must prove. The message goes to the *back*: SQS
    /// guarantees no redelivery order. The tail keeps a permanently-failing
    /// message from starving its siblings in a test that drains a batch.
    ///
    /// [`Self::without_redelivery`] keeps the drop, which is the accurate
    /// Kafka behaviour. Not committing is not a nack, and the consumer's local
    /// position has already advanced past the record.
    async fn abandon(&self, handle: &MessageHandle) -> Result<(), ConnectorError> {
        let mut state = self.lock();
        state.abandoned.push(handle.clone());
        if self.abandon_redelivers
            && let Some(message) = state.in_flight.remove(&handle.token)
        {
            state.pending.push_back(message);
        }
        drop(state);
        Ok(())
    }

    /// Rebuild the consumer of a positional mock, as the Kafka adapter does.
    ///
    /// A rebuilt consumer reads again from the last commit. So each message
    /// that the mock delivered and did not commit goes back to the head of
    /// the queue, in partition and position order. A mock that redelivers
    /// has no rebuild and returns `false`, as the default does.
    async fn recover(&self) -> Result<bool, ConnectorError> {
        if self.abandon_redelivers {
            return Ok(false);
        }
        let mut state = self.lock();
        if state.fail_recover {
            return Err(ConnectorError::Broker("the mock broker is down".to_owned()));
        }
        let mut uncommitted: Vec<InboundMessage> = state
            .in_flight
            .drain()
            .map(|(_, message)| message)
            .collect();
        uncommitted.sort_by(|a, b| {
            (a.handle.partition, a.handle.position, &a.handle.token).cmp(&(
                b.handle.partition,
                b.handle.position,
                &b.handle.token,
            ))
        });
        for message in uncommitted.into_iter().rev() {
            state.pending.push_front(message);
        }
        state.recovered += 1;
        drop(state);
        Ok(true)
    }

    async fn lag(&self) -> Option<i64> {
        *self
            .lag
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_positional_rebuild_reads_again_from_the_last_commit() {
        let source = MockSource::new("t").without_redelivery();
        for offset in 0..3 {
            source.push_kafka(0, offset, b"x");
        }
        let batch = source.receive(3, std::time::Duration::ZERO).await.unwrap();
        assert_eq!(batch.len(), 3);
        source.commit_position(0, 0).await.unwrap();
        assert_eq!(source.pending(), 0);

        assert!(source.recover().await.unwrap());

        assert_eq!(source.recovers(), 1);
        let again = source.receive(10, std::time::Duration::ZERO).await.unwrap();
        let positions: Vec<_> = again.iter().map(|m| m.handle.position).collect();
        assert_eq!(
            positions,
            vec![Some(1), Some(2)],
            "only the uncommitted tail"
        );
    }

    #[tokio::test]
    async fn a_failing_rebuild_keeps_the_uncommitted_messages() {
        let source = MockSource::new("t").without_redelivery();
        source.push_kafka(0, 0, b"x");
        let _ = source.receive(1, std::time::Duration::ZERO).await.unwrap();
        source.fail_recovery(true);
        assert!(source.recover().await.is_err());
        assert_eq!(source.recovers(), 0);
        source.fail_recovery(false);
        assert!(source.recover().await.unwrap());
        assert_eq!(source.pending(), 1);
    }

    #[tokio::test]
    async fn a_redelivering_mock_has_no_rebuild() {
        let source = MockSource::new("t");
        source.push_kafka(0, 0, b"x");
        let _ = source.receive(1, std::time::Duration::ZERO).await.unwrap();
        assert!(!source.recover().await.unwrap());
        assert_eq!(source.recovers(), 0);
        assert_eq!(source.pending(), 0);
    }

    #[tokio::test]
    async fn receive_drains_up_to_max_in_fifo_order() {
        let src = MockSource::new("orders");
        src.push_kafka(0, 1, b"a");
        src.push_kafka(0, 2, b"b");
        src.push_kafka(0, 3, b"c");

        let batch = src
            .receive(2, std::time::Duration::from_millis(1))
            .await
            .unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].payload, b"a");
        assert_eq!(batch[1].payload, b"b");
        assert_eq!(src.pending(), 1);
    }

    #[tokio::test]
    async fn empty_receive_is_not_an_error() {
        let src = MockSource::new("orders");
        let batch = src
            .receive(10, std::time::Duration::from_millis(1))
            .await
            .unwrap();
        assert!(batch.is_empty());
    }

    #[tokio::test]
    async fn closed_source_drains_then_reports_closed() {
        let src = MockSource::new("orders");
        src.push_opaque("m1", b"x");
        src.close();
        assert_eq!(
            src.receive(10, std::time::Duration::from_millis(1))
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(matches!(
            src.receive(10, std::time::Duration::from_millis(1)).await,
            Err(ConnectorError::Closed)
        ));
    }

    #[tokio::test]
    async fn acks_and_abandons_are_observable() {
        let src = MockSource::new("orders");
        src.ack(&MessageHandle::opaque("a")).await.unwrap();
        src.abandon(&MessageHandle::opaque("b")).await.unwrap();
        assert_eq!(src.acked().len(), 1);
        assert_eq!(src.acked()[0].token, "a");
        assert_eq!(src.abandoned()[0].token, "b");
    }

    #[tokio::test]
    async fn lag_is_reported_when_set() {
        let src = MockSource::new("orders");
        assert_eq!(src.lag().await, None);
        src.set_lag(Some(17));
        assert_eq!(src.lag().await, Some(17));
    }

    #[tokio::test]
    async fn kafka_push_carries_partition_and_offset_on_the_handle() {
        let src = MockSource::new("orders");
        src.push_kafka(2, 88, b"x");
        let batch = src
            .receive(1, std::time::Duration::from_millis(1))
            .await
            .unwrap();
        assert_eq!(batch[0].handle.partition, Some(2));
        assert_eq!(batch[0].handle.position, Some(88));
        assert_eq!(batch[0].coordinates.render(), "orders:2:88");
    }

    #[tokio::test]
    async fn a_redelivering_mock_actually_hands_an_abandoned_message_back() {
        // The default mock advertises `abandon_redelivers() == true` (SQS's
        // visibility timeout). `receive` has already removed the message. If
        // `abandon` only recorded the handle, the message would vanish. A
        // retry-path test would then silently miss the delivery it must prove.
        let source = MockSource::new("orders");
        source.push_opaque("m-1", b"payload");

        let first = source
            .receive(10, std::time::Duration::from_millis(1))
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(source.pending(), 0, "delivery removes it from the queue");

        source.abandon(&first[0].handle).await.unwrap();
        assert_eq!(source.pending(), 1, "and abandoning must put it back");

        let second = source
            .receive(10, std::time::Duration::from_millis(1))
            .await
            .unwrap();
        assert_eq!(second.len(), 1, "so the retry genuinely redelivers");
        assert_eq!(second[0].handle.token, "m-1");

        source.ack(&second[0].handle).await.unwrap();
        assert_eq!(source.pending(), 0);
        assert_eq!(source.acked().len(), 1);
    }

    #[tokio::test]
    async fn a_positional_mock_drops_an_abandoned_message() {
        // The accurate Kafka behaviour: not committing is not a nack. The
        // consumer's local position has already advanced past the record, so
        // nothing hands it back in-session.
        let source = MockSource::new("orders").without_redelivery();
        source.push_kafka(0, 7, b"payload");

        let batch = source
            .receive(10, std::time::Duration::from_millis(1))
            .await
            .unwrap();
        source.abandon(&batch[0].handle).await.unwrap();

        assert_eq!(source.pending(), 0, "a positional broker wedges instead");
        assert_eq!(source.abandoned().len(), 1);
    }

    #[tokio::test]
    async fn settling_releases_the_in_flight_copy() {
        // The retained copy is what makes redelivery possible; it must not
        // outlive the message. Both terminal paths release it.
        let source = MockSource::new("orders");
        source.push_opaque("acked", b"a");
        source.push_opaque("nacked", b"b");
        let batch = source
            .receive(10, std::time::Duration::from_millis(1))
            .await
            .unwrap();

        source.ack(&batch[0].handle).await.unwrap();
        source.nack_for_dead_letter(&batch[1].handle).await.unwrap();

        assert_eq!(
            source.lock().in_flight.len(),
            0,
            "a settled message must not be retained"
        );
        assert_eq!(source.pending(), 0, "and a nack does not redeliver here");
    }

    #[tokio::test]
    async fn a_positional_commit_releases_the_prefix_from_custody() {
        // The sibling above covers only the opaque (SQS) shape. A positional
        // message settles through `commit_position`. Its default hands `ack` a
        // token-LESS handle. A token-keyed custody map then removes `""` and
        // retains every Kafka-shaped message forever, so a long-running
        // harness grows with every message it ever processed.
        let source = MockSource::new("orders");
        source.push_kafka(0, 1, b"a");
        source.push_kafka(0, 2, b"b");
        source.push_kafka(1, 7, b"c");
        let _batch = source
            .receive(10, std::time::Duration::from_millis(1))
            .await
            .unwrap();
        assert_eq!(source.lock().in_flight.len(), 3, "all three are in flight");

        source.commit_position(0, 1).await.unwrap();
        assert_eq!(
            source.lock().in_flight.len(),
            2,
            "a commit is a high-water MARK: only the prefix at or below it goes"
        );

        source.commit_position(0, 2).await.unwrap();
        assert_eq!(
            source.lock().in_flight.len(),
            1,
            "the rest of partition 0's prefix goes with the advanced mark"
        );
        assert!(
            source
                .lock()
                .in_flight
                .values()
                .all(|m| m.handle.partition == Some(1)),
            "and it is the uncommitted partition that survives"
        );
        assert_eq!(
            source.acked().len(),
            2,
            "each commit is still observable as an acknowledgement"
        );
    }
}
