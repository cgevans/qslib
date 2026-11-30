//! Bounded process-local event history used by SSE clients.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{broadcast, watch, OwnedSemaphorePermit, Semaphore, TryAcquireError};
use uuid::Uuid;

pub const EVENT_HISTORY: usize = 4096;
pub const EVENT_HISTORY_BYTES: usize = 8 * 1024 * 1024;
pub const EVENT_MAX_BYTES: usize = 256 * 1024;
pub const SUBSCRIBER_BUFFER: usize = 256;
pub const MAX_SSE_STREAMS: usize = 64;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventEnvelope {
    /// Opaque SSE cursor. Consumers must not parse or perform arithmetic on it.
    pub id: String,
    pub event: String,
    pub timestamp: DateTime<Utc>,
    pub data: Value,
}

#[derive(Clone)]
pub struct EventHub {
    epoch: Arc<str>,
    next_id: Arc<AtomicU64>,
    history: Arc<Mutex<EventHistory>>,
    sender: broadcast::Sender<Arc<EventEnvelope>>,
    shutdown: watch::Sender<bool>,
    stream_slots: Arc<Semaphore>,
    snapshot_slots: Arc<Semaphore>,
    max_event_bytes: usize,
}

pub enum Replay {
    Events(Vec<Arc<EventEnvelope>>),
    Reset {
        reason: &'static str,
        cursor: String,
    },
}

struct EventHistory {
    entries: VecDeque<HistoryEntry>,
    bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}

struct HistoryEntry {
    envelope: Arc<EventEnvelope>,
    bytes: usize,
}

impl EventHistory {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(max_entries),
            bytes: 0,
            max_entries,
            max_bytes,
        }
    }

    fn push(&mut self, envelope: Arc<EventEnvelope>, bytes: usize) {
        while self.entries.len() >= self.max_entries
            || self.bytes.saturating_add(bytes) > self.max_bytes
        {
            let Some(expired) = self.entries.pop_front() else {
                break;
            };
            self.bytes = self.bytes.saturating_sub(expired.bytes);
        }
        self.bytes += bytes;
        self.entries.push_back(HistoryEntry { envelope, bytes });
    }
}

impl EventHub {
    pub fn new() -> Self {
        Self::with_limits(
            EVENT_HISTORY,
            EVENT_HISTORY_BYTES,
            EVENT_MAX_BYTES,
            MAX_SSE_STREAMS,
        )
    }

    fn with_limits(
        max_history_entries: usize,
        max_history_bytes: usize,
        max_event_bytes: usize,
        max_streams: usize,
    ) -> Self {
        let max_history_entries = max_history_entries.max(1);
        let max_event_bytes = max_event_bytes.max(1024);
        let max_history_bytes = max_history_bytes.max(max_event_bytes);
        let (sender, _) = broadcast::channel(SUBSCRIBER_BUFFER);
        let (shutdown, _) = watch::channel(false);
        Self {
            epoch: Arc::from(Uuid::new_v4().to_string()),
            next_id: Arc::new(AtomicU64::new(1)),
            history: Arc::new(Mutex::new(EventHistory::new(
                max_history_entries,
                max_history_bytes,
            ))),
            sender,
            shutdown,
            stream_slots: Arc::new(Semaphore::new(max_streams.max(1))),
            snapshot_slots: Arc::new(Semaphore::new(1)),
            max_event_bytes,
        }
    }

    pub fn publish(&self, event: impl Into<String>, data: Value) -> Arc<EventEnvelope> {
        self.publish_with(event.into(), data)
    }

    fn publish_with(&self, event: String, data: Value) -> Arc<EventEnvelope> {
        let mut history = self.history.lock().expect("event history poisoned");
        let sequence = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut envelope = EventEnvelope {
            id: self.cursor(sequence),
            event,
            timestamp: Utc::now(),
            data,
        };
        let bytes = serialized_size(&envelope, self.max_event_bytes).unwrap_or_else(|| {
            let dropped_event: String = envelope.event.chars().take(128).collect();
            envelope.event = "event_dropped".to_string();
            envelope.data = serde_json::json!({
                "event": dropped_event,
                "reason": "payload_too_large",
                "max_bytes": self.max_event_bytes,
            });
            serialized_size(&envelope, self.max_event_bytes)
                .expect("replacement event must fit the configured event limit")
        });
        let envelope = Arc::new(envelope);
        history.push(envelope.clone(), bytes);
        // Publishing under the history lock gives replay a gap-free boundary.
        let _ = self.sender.send(envelope.clone());
        envelope
    }

    /// Replay after a cursor; a cursor from another epoch gives a reset.
    #[cfg(test)]
    pub fn replay_after(&self, last_id: Option<&str>) -> Replay {
        let history = self.history.lock().expect("event history poisoned");
        self.replay_locked(last_id, &history)
    }

    pub fn replay_and_subscribe(
        &self,
        last_id: Option<&str>,
    ) -> (Replay, broadcast::Receiver<Arc<EventEnvelope>>) {
        let history = self.history.lock().expect("event history poisoned");
        let receiver = self.sender.subscribe();
        let replay = match last_id {
            // Subscribe under the history lock before the handler builds the
            // initial snapshot.
            None => self.reset("initial_snapshot"),
            Some(last_id) => self.replay_locked(Some(last_id), &history),
        };
        (replay, receiver)
    }

    fn replay_locked(&self, last_id: Option<&str>, history: &EventHistory) -> Replay {
        let Some(last_id) = last_id else {
            return Replay::Events(Vec::new());
        };
        let Some(last_sequence) = self.parse_cursor(last_id) else {
            return self.reset("server_epoch_changed");
        };
        if let Some(oldest) = history.entries.front() {
            let oldest_sequence =
                cursor_sequence(&oldest.envelope.id).expect("server generated cursor");
            if last_sequence.saturating_add(1) < oldest_sequence {
                return self.reset("history_expired");
            }
        }
        let newest = self.next_id.load(Ordering::Relaxed).saturating_sub(1);
        if last_sequence > newest {
            return self.reset("cursor_ahead");
        }
        Replay::Events(
            history
                .entries
                .iter()
                .filter(|event| {
                    cursor_sequence(&event.envelope.id)
                        .is_some_and(|sequence| sequence > last_sequence)
                })
                .map(|event| event.envelope.clone())
                .collect(),
        )
    }

    /// Build a reset snapshot at a cursor without adding it to history.
    pub fn reset_envelope(&self, cursor: String, data: Value) -> Arc<EventEnvelope> {
        let mut envelope = EventEnvelope {
            id: cursor,
            event: "reset".to_string(),
            timestamp: Utc::now(),
            data,
        };
        if serialized_size(&envelope, self.max_event_bytes).is_none() {
            envelope.event = "event_dropped".to_string();
            envelope.data = serde_json::json!({
                "event": "reset",
                "reason": "payload_too_large",
                "max_bytes": self.max_event_bytes,
            });
        }
        Arc::new(envelope)
    }

    pub fn begin_shutdown(&self) {
        let _ = self.shutdown.send(true);
    }

    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    fn cursor(&self, sequence: u64) -> String {
        format!("{}:{sequence}", self.epoch)
    }

    fn reset(&self, reason: &'static str) -> Replay {
        let sequence = self.next_id.load(Ordering::Relaxed).saturating_sub(1);
        Replay::Reset {
            reason,
            cursor: self.cursor(sequence),
        }
    }

    fn parse_cursor(&self, cursor: &str) -> Option<u64> {
        let (epoch, sequence) = cursor.rsplit_once(':')?;
        (epoch == self.epoch.as_ref())
            .then(|| sequence.parse::<u64>().ok())
            .flatten()
    }

    #[cfg(test)]
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<EventEnvelope>> {
        self.sender.subscribe()
    }

    pub fn try_open_stream(&self) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.stream_slots.clone().try_acquire_owned()
    }

    pub fn try_begin_snapshot(&self) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.snapshot_slots.clone().try_acquire_owned()
    }
}

struct LimitedCounter {
    bytes: usize,
    limit: usize,
}

impl Write for LimitedCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let Some(bytes) = self.bytes.checked_add(buffer.len()) else {
            return Err(io::Error::other("serialized event size overflow"));
        };
        if bytes > self.limit {
            return Err(io::Error::other("serialized event exceeds limit"));
        }
        self.bytes = bytes;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn serialized_size(value: &impl Serialize, limit: usize) -> Option<usize> {
    let mut counter = LimitedCounter { bytes: 0, limit };
    serde_json::to_writer(&mut counter, value).ok()?;
    Some(counter.bytes)
}

fn cursor_sequence(cursor: &str) -> Option<u64> {
    cursor.rsplit_once(':')?.1.parse().ok()
}

impl Default for EventHub {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ids_are_monotonic_and_replay_is_ordered() {
        let hub = EventHub::new();
        let first = hub.publish("one", json!({"n": 1}));
        let second = hub.publish("two", json!({"n": 2}));
        assert!(cursor_sequence(&second.id) > cursor_sequence(&first.id));
        let Replay::Events(replayed) = hub.replay_after(Some(&first.id)) else {
            panic!("history unexpectedly expired");
        };
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].id, second.id);
    }

    #[test]
    fn history_expiration_is_reported() {
        let hub = EventHub::new();
        for n in 0..=EVENT_HISTORY {
            hub.publish("event", json!({"n": n}));
        }
        assert!(matches!(
            hub.replay_after(Some(&format!("{}:0", hub.epoch))),
            Replay::Reset {
                reason: "history_expired",
                ..
            }
        ));
    }

    #[test]
    fn history_is_evicted_by_serialized_bytes() {
        let hub = EventHub::with_limits(10, 1024, 1024, 2);
        let first = hub.publish("one", json!({"blob": "x".repeat(600)}));
        let second = hub.publish("two", json!({"blob": "y".repeat(600)}));
        assert_eq!(first.event, "one");
        assert_eq!(second.event, "two");

        let history = hub.history.lock().unwrap();
        assert_eq!(history.entries.len(), 1);
        assert!(history.bytes <= 1024);
        assert_eq!(history.entries[0].envelope.id, second.id);
        drop(history);

        assert!(matches!(
            hub.replay_after(Some(&format!("{}:0", hub.epoch))),
            Replay::Reset {
                reason: "history_expired",
                ..
            }
        ));
    }

    #[test]
    fn oversized_events_are_replaced_before_history_and_fanout() {
        let hub = EventHub::with_limits(10, 4096, 1024, 2);
        let mut live = hub.subscribe();
        let event = hub.publish("large", json!({"blob": "x".repeat(4096)}));

        assert_eq!(event.event, "event_dropped");
        assert_eq!(event.data["event"], "large");
        assert_eq!(event.data["reason"], "payload_too_large");
        let received = live.try_recv().unwrap();
        assert!(Arc::ptr_eq(&event, &received));

        let history = hub.history.lock().unwrap();
        assert_eq!(history.entries.len(), 1);
        assert!(history.bytes <= 1024);
    }

    #[test]
    fn stream_and_snapshot_work_have_fixed_concurrency_limits() {
        let hub = EventHub::with_limits(10, 4096, 1024, 1);
        let stream = hub.try_open_stream().unwrap();
        assert!(hub.try_open_stream().is_err());
        drop(stream);
        assert!(hub.try_open_stream().is_ok());

        let snapshot = hub.try_begin_snapshot().unwrap();
        assert!(hub.try_begin_snapshot().is_err());
        drop(snapshot);
        assert!(hub.try_begin_snapshot().is_ok());
    }

    #[test]
    fn foreign_epoch_and_bare_numeric_cursors_reset() {
        let hub = EventHub::new();
        let first = hub.publish("one", json!({"n": 1}));
        hub.publish("two", json!({"n": 2}));

        assert!(matches!(
            hub.replay_after(Some("00000000-0000-0000-0000-000000000000:1")),
            Replay::Reset {
                reason: "server_epoch_changed",
                ..
            }
        ));
        assert!(matches!(
            hub.replay_after(Some("1")),
            Replay::Reset {
                reason: "server_epoch_changed",
                ..
            }
        ));
        let Replay::Events(events) = hub.replay_after(Some(&first.id)) else {
            panic!("a current-epoch cursor should replay");
        };
        assert_eq!(events.len(), 1);
        assert_ne!(first.id.split_once(':').unwrap().0, "");
    }

    #[tokio::test]
    async fn reset_boundary_buffers_events_while_snapshot_is_built() {
        let hub = EventHub::new();
        let first = hub.publish("one", json!({"n": 1}));
        let (replay, mut live) = hub.replay_and_subscribe(Some("foreign:9"));
        let Replay::Reset { cursor, .. } = replay else {
            panic!("foreign epoch should reset");
        };
        assert_eq!(cursor, first.id);

        // Events published while a reset snapshot is built remain buffered.
        let publisher = tokio::spawn({
            let hub = hub.clone();
            async move {
                tokio::task::yield_now().await;
                hub.publish("two", json!({"n": 2}))
            }
        });
        tokio::task::yield_now().await;
        let second = publisher.await.unwrap();
        assert_eq!(live.recv().await.unwrap().id, second.id);
    }

    #[tokio::test]
    async fn fresh_subscription_gets_an_atomic_initial_snapshot_boundary() {
        let hub = EventHub::new();
        let first = hub.publish("one", json!({"n": 1}));
        let (replay, mut live) = hub.replay_and_subscribe(None);
        let Replay::Reset { reason, cursor } = replay else {
            panic!("fresh subscription should receive a reset baseline");
        };
        assert_eq!(reason, "initial_snapshot");
        assert_eq!(cursor, first.id);

        let second = hub.publish("two", json!({"n": 2}));
        assert_eq!(live.recv().await.unwrap().id, second.id);
    }
}
