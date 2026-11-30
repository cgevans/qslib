//! In-memory asynchronous operation resources and idempotency keys.

use std::collections::{BTreeSet, HashMap};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::auth::Principal;
use crate::error::ServerError;
use crate::events::EventHub;

const RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_OPERATION_RECORDS: usize = 4096;
const MAX_RETAINED_OPERATION_BYTES: usize = 16 * 1024;
const TERMINAL_METADATA_RESERVE: usize = 1024;
const MAX_ERROR_MESSAGE_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OperationState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationErrorDto {
    pub status: u16,
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OperationRecord {
    pub id: Uuid,
    pub kind: String,
    pub state: OperationState,
    pub identity: String,
    pub role: String,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub result: Option<Value>,
    pub error: Option<OperationErrorDto>,
    pub outcome: String,
}

#[derive(Clone)]
pub struct OperationStore {
    inner: Arc<Mutex<StoreInner>>,
    events: EventHub,
    max_records: usize,
    max_retained_operation_bytes: usize,
}

/// An idempotency key with the name of the principal that sent it.
type ScopedKey = (String, String);

struct StoreInner {
    records: HashMap<Uuid, StoredOperation>,
    idempotency: HashMap<ScopedKey, IdempotencyRecord>,
    terminal: BTreeSet<TerminalKey>,
}

struct StoredOperation {
    record: OperationRecord,
    idempotency_key: ScopedKey,
    terminal_record_limit: usize,
}

struct IdempotencyRecord {
    fingerprint: String,
    operation_id: Uuid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TerminalKey {
    finished_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
    id: Uuid,
}

pub enum CreateOperation {
    New(OperationRecord),
    Existing(OperationRecord),
}

impl OperationStore {
    pub fn new(events: EventHub) -> Self {
        Self::with_limits(events, MAX_OPERATION_RECORDS, MAX_RETAINED_OPERATION_BYTES)
    }

    fn with_limits(
        events: EventHub,
        max_records: usize,
        max_retained_operation_bytes: usize,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(StoreInner {
                records: HashMap::new(),
                idempotency: HashMap::new(),
                terminal: BTreeSet::new(),
            })),
            events,
            max_records,
            max_retained_operation_bytes: max_retained_operation_bytes
                .max(TERMINAL_METADATA_RESERVE),
        }
    }

    pub fn create(
        &self,
        kind: impl Into<String>,
        principal: &Principal,
        idempotency_key: &str,
        fingerprint: String,
    ) -> Result<CreateOperation, ServerError> {
        let kind = kind.into();
        let mut inner = self.inner.lock().expect("operation store poisoned");
        cleanup(&mut inner);
        let (scoped_key, fingerprint, existing) =
            idempotent_lookup(&inner, &kind, principal, idempotency_key, &fingerprint)?;
        if let Some(record) = existing {
            return Ok(CreateOperation::Existing(record));
        }
        if inner.records.len() >= self.max_records {
            return Err(capacity_error());
        }

        let id = Uuid::new_v4();
        let record = OperationRecord {
            id,
            kind,
            state: OperationState::Queued,
            identity: principal.name.clone(),
            role: format!("{:?}", principal.role).to_ascii_lowercase(),
            created_at: Utc::now(),
            started_at: None,
            finished_at: None,
            result: None,
            error: None,
            outcome: "not_started".to_string(),
        };
        let idempotency_bytes = scoped_key
            .0
            .len()
            .saturating_add(scoped_key.1.len())
            .saturating_mul(2)
            .saturating_add(fingerprint.len());
        let Some(terminal_record_limit) = self
            .max_retained_operation_bytes
            .checked_sub(idempotency_bytes)
        else {
            return Err(capacity_error());
        };
        if serialized_size(&record).saturating_add(TERMINAL_METADATA_RESERVE)
            > terminal_record_limit
        {
            return Err(capacity_error());
        }
        inner.records.insert(
            id,
            StoredOperation {
                record: record.clone(),
                idempotency_key: scoped_key.clone(),
                terminal_record_limit,
            },
        );
        inner.idempotency.insert(
            scoped_key,
            IdempotencyRecord {
                fingerprint,
                operation_id: id,
            },
        );
        drop(inner);
        self.publish(&record);
        Ok(CreateOperation::New(record))
    }

    /// Find an identical request before reading mutable inputs.
    ///
    /// [`Self::create`] performs the final atomic check on a miss.
    pub fn existing(
        &self,
        kind: &str,
        principal: &Principal,
        idempotency_key: &str,
        fingerprint: &str,
    ) -> Result<Option<OperationRecord>, ServerError> {
        let mut inner = self.inner.lock().expect("operation store poisoned");
        cleanup(&mut inner);
        let (_, _, existing) =
            idempotent_lookup(&inner, kind, principal, idempotency_key, fingerprint)?;
        Ok(existing)
    }

    pub fn get(&self, id: Uuid) -> Option<OperationRecord> {
        let mut inner = self.inner.lock().expect("operation store poisoned");
        cleanup(&mut inner);
        inner.records.get(&id).map(|stored| stored.record.clone())
    }

    pub fn running(&self, id: Uuid) {
        self.update(id, |record| {
            record.state = OperationState::Running;
            record.started_at = Some(Utc::now());
            record.outcome = "unknown".to_string();
        });
    }

    pub fn succeeded(&self, id: Uuid, result: Value) {
        self.update(id, |record| {
            record.state = OperationState::Succeeded;
            record.finished_at = Some(Utc::now());
            record.result = Some(result);
            record.error = None;
            record.outcome = "succeeded".to_string();
        });
    }

    pub fn failed(&self, id: Uuid, error: ServerError) {
        self.update(id, |record| {
            record.state = if error.outcome == "unknown" {
                OperationState::Unknown
            } else {
                OperationState::Failed
            };
            record.finished_at = Some(Utc::now());
            record.outcome = error.outcome.to_string();
            record.error = Some(OperationErrorDto {
                status: error.status.as_u16(),
                code: error.code.to_string(),
                message: error.message,
                retryable: error.retryable,
                outcome: error.outcome.to_string(),
                details: error.details,
            });
        });
    }

    fn update(&self, id: Uuid, change: impl FnOnce(&mut OperationRecord)) {
        let record = {
            let mut inner = self.inner.lock().expect("operation store poisoned");
            let Some(stored) = inner.records.get(&id) else {
                return;
            };
            if let Some(key) = terminal_key(&stored.record) {
                let removed = inner.terminal.remove(&key);
                debug_assert!(removed, "terminal operation missing from index");
            }

            let (record, new_terminal) = {
                let stored = inner.records.get_mut(&id).expect("operation disappeared");
                change(&mut stored.record);
                if terminal_key(&stored.record).is_some() {
                    truncate_terminal_payload(&mut stored.record, stored.terminal_record_limit);
                }
                let new_terminal = terminal_key(&stored.record);
                (stored.record.clone(), new_terminal)
            };
            if let Some(key) = new_terminal {
                let inserted = inner.terminal.insert(key);
                debug_assert!(inserted, "duplicate terminal operation index");
            }
            cleanup(&mut inner);
            record
        };
        self.publish(&record);
    }

    fn publish(&self, record: &OperationRecord) {
        self.events.publish(
            "operation",
            json!({
                "id": record.id,
                "kind": record.kind,
                "state": record.state,
                "outcome": record.outcome,
                "href": format!("/api/v1/operations/{}", record.id),
            }),
        );
    }
}

fn cleanup(inner: &mut StoreInner) {
    let cutoff = Utc::now()
        - chrono::Duration::from_std(RETENTION).expect("operation retention fits chrono duration");
    while let Some(oldest) = inner.terminal.first() {
        if oldest.finished_at >= cutoff {
            break;
        }

        let oldest = inner
            .terminal
            .pop_first()
            .expect("terminal index changed while locked");
        let stored = inner
            .records
            .remove(&oldest.id)
            .expect("terminal index without operation");
        inner.idempotency.remove(&stored.idempotency_key);
    }
}

fn terminal_key(record: &OperationRecord) -> Option<TerminalKey> {
    match record.state {
        OperationState::Queued | OperationState::Running => None,
        OperationState::Succeeded | OperationState::Failed | OperationState::Unknown => {
            Some(TerminalKey {
                finished_at: record.finished_at.unwrap_or(record.created_at),
                created_at: record.created_at,
                id: record.id,
            })
        }
    }
}

/// Validate an idempotency key and find the operation it already names.
/// Returns the key scoped to `principal` and the fingerprint scoped to
/// `kind`, which a new operation records.
fn idempotent_lookup(
    inner: &StoreInner,
    kind: &str,
    principal: &Principal,
    idempotency_key: &str,
    fingerprint: &str,
) -> Result<(ScopedKey, String, Option<OperationRecord>), ServerError> {
    let key = idempotency_key.trim();
    if key.is_empty() || key.len() > 255 {
        return Err(ServerError::bad_request(
            "Idempotency-Key must contain 1 to 255 characters",
        ));
    }
    let fingerprint = format!("{kind}:{fingerprint}");
    let scoped_key = (principal.name.clone(), key.to_string());
    let existing = match inner.idempotency.get(&scoped_key) {
        None => None,
        Some(existing) if existing.fingerprint != fingerprint => {
            return Err(ServerError::conflict(
                "Idempotency-Key was already used with different input",
            ));
        }
        Some(existing) => Some(
            inner
                .records
                .get(&existing.operation_id)
                .expect("idempotency record without operation")
                .record
                .clone(),
        ),
    };
    Ok((scoped_key, fingerprint, existing))
}

fn capacity_error() -> ServerError {
    ServerError::new(
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "operation_capacity",
        "operation retention capacity is exhausted",
    )
    .retryable(true)
}

fn truncate_terminal_payload(record: &mut OperationRecord, max_bytes: usize) {
    if serialized_size(record) <= max_bytes {
        return;
    }

    if record.result.is_some() {
        record.result = Some(json!({"truncated": true}));
    }
    if let Some(error) = &mut record.error {
        error.message = truncated(&error.message, MAX_ERROR_MESSAGE_BYTES);
        if error.details.is_some() {
            error.details = Some(json!({"truncated": true}));
        }
    }
    if serialized_size(record) <= max_bytes {
        return;
    }

    record.result = None;
    if let Some(error) = &mut record.error {
        error.message = "operation error payload truncated".to_string();
        error.details = None;
        error.code = truncated(&error.code, 128);
        error.outcome = truncated(&error.outcome, 64);
    }
    record.outcome = truncated(&record.outcome, 64);
    if serialized_size(record) <= max_bytes {
        return;
    }

    record.error = None;
    record.outcome = "payload_truncated".to_string();
    debug_assert!(
        serialized_size(record) <= max_bytes,
        "operation admission must reserve enough terminal metadata"
    );
}

fn truncated(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_string();
    }
    let mut end = max_bytes.min(value.len());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_string()
}

#[derive(Default)]
struct ByteCounter {
    bytes: usize,
}

impl Write for ByteCounter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.bytes = self.bytes.saturating_add(buffer.len());
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn serialized_size(value: &impl Serialize) -> usize {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, value).expect("operation records must serialize as JSON");
    counter.bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::Role;

    fn principal(name: &str) -> Principal {
        Principal {
            name: name.to_string(),
            role: Role::Controller,
        }
    }

    fn create_new(
        store: &OperationStore,
        owner: &Principal,
        kind: &str,
        key: &str,
    ) -> OperationRecord {
        let CreateOperation::New(record) =
            store.create(kind, owner, key, "body".to_string()).unwrap()
        else {
            panic!("operation was unexpectedly reused");
        };
        record
    }

    fn succeed_at(
        store: &OperationStore,
        id: Uuid,
        created_at: DateTime<Utc>,
        finished_at: DateTime<Utc>,
        result: Value,
    ) {
        store.update(id, |record| {
            record.created_at = created_at;
            record.state = OperationState::Succeeded;
            record.finished_at = Some(finished_at);
            record.result = Some(result);
            record.error = None;
            record.outcome = "succeeded".to_string();
        });
    }

    #[test]
    fn operation_events_carry_a_poll_href() {
        let events = EventHub::new();
        let mut receiver = events.subscribe();
        let store = OperationStore::new(events);
        let owner = principal("controller");
        let record = create_new(&store, &owner, "run_start", "key");
        let envelope = receiver.try_recv().unwrap();
        assert_eq!(envelope.event, "operation");
        assert_eq!(
            envelope.data["href"],
            format!("/api/v1/operations/{}", record.id)
        );
    }

    #[test]
    fn idempotency_reuses_identical_input_and_rejects_mismatch() {
        let store = OperationStore::new(EventHub::new());
        let owner = principal("controller");
        let CreateOperation::New(first) = store
            .create("run_start", &owner, "key", "same".to_string())
            .unwrap()
        else {
            panic!("first operation was not new");
        };
        let CreateOperation::Existing(second) = store
            .create("run_start", &owner, "key", "same".to_string())
            .unwrap()
        else {
            panic!("identical retry did not reuse operation");
        };
        assert_eq!(first.id, second.id);
        assert_eq!(
            store
                .existing("run_start", &owner, "key", "same")
                .unwrap()
                .unwrap()
                .id,
            first.id
        );
        assert!(store
            .existing("run_start", &owner, "key", "different")
            .is_err());
        assert!(store
            .existing("run_start", &owner, "unused", "same")
            .unwrap()
            .is_none());
        assert!(store
            .create("run_start", &owner, "key", "different".to_string())
            .is_err());
        assert!(store
            .create("run_stop", &owner, "key", "same".to_string())
            .is_err());
    }

    #[test]
    fn idempotency_keys_are_scoped_to_identity() {
        let store = OperationStore::new(EventHub::new());
        let CreateOperation::New(first) = store
            .create("run_start", &principal("one"), "key", "body".to_string())
            .unwrap()
        else {
            panic!();
        };
        let CreateOperation::New(second) = store
            .create("run_start", &principal("two"), "key", "body".to_string())
            .unwrap()
        else {
            panic!();
        };
        assert_ne!(first.id, second.id);
    }

    #[test]
    fn identity_and_key_delimiter_characters_cannot_collide() {
        let store = OperationStore::new(EventHub::new());
        let CreateOperation::New(first) = store
            .create("run_start", &principal("a"), "b:c", "body".to_string())
            .unwrap()
        else {
            panic!();
        };
        let CreateOperation::New(second) = store
            .create("run_start", &principal("a:b"), "c", "body".to_string())
            .unwrap()
        else {
            panic!();
        };
        assert_ne!(first.id, second.id);
    }

    #[test]
    fn cleanup_never_discards_active_operations_and_ages_terminal_from_finish() {
        let store = OperationStore::new(EventHub::new());
        let owner = principal("controller");
        let active = create_new(&store, &owner, "active", "active");
        let old_terminal = create_new(&store, &owner, "old", "old");
        let recent_terminal = create_new(&store, &owner, "recent", "recent");
        store.running(active.id);

        let old = Utc::now() - chrono::Duration::hours(25);
        let recent = Utc::now();
        {
            let mut inner = store.inner.lock().unwrap();
            inner.records.get_mut(&active.id).unwrap().record.created_at = old;
        }
        succeed_at(&store, old_terminal.id, old, old, json!({}));
        // Terminal retention starts when the operation finishes.
        succeed_at(&store, recent_terminal.id, old, recent, json!({}));

        assert!(store.get(active.id).is_some());
        assert!(store.get(old_terminal.id).is_none());
        assert!(store.get(recent_terminal.id).is_some());
        let CreateOperation::Existing(recent_retry) = store
            .create("recent", &owner, "recent", "body".to_string())
            .unwrap()
        else {
            panic!("unexpired idempotency key was forgotten");
        };
        assert_eq!(recent_retry.id, recent_terminal.id);
        let CreateOperation::New(old_retry) = store
            .create("old", &owner, "old", "body".to_string())
            .unwrap()
        else {
            panic!("expired idempotency key was not released");
        };
        assert_ne!(old_retry.id, old_terminal.id);
    }

    #[test]
    fn capacity_rejects_new_keys_without_forgetting_existing_operations() {
        let store = OperationStore::with_limits(EventHub::new(), 4, usize::MAX);
        let owner = principal("controller");
        let queued = create_new(&store, &owner, "queued", "queued");
        let running = create_new(&store, &owner, "running", "running");
        store.running(running.id);

        let first = create_new(&store, &owner, "terminal", "first");
        let second = create_new(&store, &owner, "terminal", "second");
        store.failed(first.id, ServerError::queue_full());
        store.failed(second.id, ServerError::queue_full());

        assert!(store.get(queued.id).is_some());
        assert!(store.get(running.id).is_some());
        let error = store
            .create("terminal", &owner, "third", "body".to_string())
            .err()
            .expect("new key should be rejected at capacity");
        assert_eq!(error.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error.code, "operation_capacity");
        assert!(error.retryable);

        let CreateOperation::Existing(reused) = store
            .create("terminal", &owner, "first", "body".to_string())
            .unwrap()
        else {
            panic!("accepted idempotency key was forgotten at capacity");
        };
        assert_eq!(reused.id, first.id);
        assert!(store
            .create("terminal", &owner, "first", "different".to_string())
            .is_err());
        assert!(store.get(first.id).is_some());
        assert!(store.get(second.id).is_some());

        let inner = store.inner.lock().unwrap();
        assert_eq!(inner.terminal.len(), 2);
        assert_eq!(inner.records.len(), 4);
        assert_eq!(inner.idempotency.len(), 4);
    }

    #[test]
    fn terminal_payload_bound_truncates_without_forgetting_keys() {
        let store = OperationStore::with_limits(EventHub::new(), 3, 4096);
        let owner = principal("controller");
        let queued = create_new(&store, &owner, "queued", "queued");
        let first = create_new(&store, &owner, "terminal", "first");
        let second = create_new(&store, &owner, "terminal", "second");
        let base = Utc::now();
        succeed_at(
            &store,
            first.id,
            base,
            base,
            json!({"blob": "x".repeat(10_000)}),
        );
        succeed_at(
            &store,
            second.id,
            base,
            base + chrono::Duration::seconds(1),
            json!({"blob": "y".repeat(10_000)}),
        );

        assert!(store.get(queued.id).is_some());
        assert_eq!(
            store.get(first.id).unwrap().result,
            Some(json!({"truncated": true}))
        );
        assert_eq!(
            store.get(second.id).unwrap().result,
            Some(json!({"truncated": true}))
        );
        assert_eq!(
            store
                .existing("terminal", &owner, "first", "body")
                .unwrap()
                .unwrap()
                .id,
            first.id
        );
        let inner = store.inner.lock().unwrap();
        assert_eq!(inner.terminal.len(), 2);
        assert!(inner
            .records
            .values()
            .filter(|stored| terminal_key(&stored.record).is_some())
            .all(|stored| serialized_size(&stored.record) <= 4096));
    }

    #[test]
    fn oversized_error_is_truncated_and_remains_idempotent() {
        let store = OperationStore::with_limits(EventHub::new(), 1, 4096);
        let owner = principal("controller");
        let operation = create_new(&store, &owner, "terminal", "key");
        store.failed(
            operation.id,
            ServerError::internal("x".repeat(10_000)).details(json!({"blob": "y".repeat(10_000)})),
        );

        let retained = store.get(operation.id).unwrap();
        let error = retained.error.as_ref().unwrap();
        assert!(error.message.len() <= MAX_ERROR_MESSAGE_BYTES);
        assert_eq!(error.details, Some(json!({"truncated": true})));
        assert!(serialized_size(&retained) <= 4096);
        let CreateOperation::Existing(retry) = store
            .create("terminal", &owner, "key", "body".to_string())
            .unwrap()
        else {
            panic!("truncated terminal operation lost its idempotency key");
        };
        assert_eq!(retry.id, operation.id);
    }
}
