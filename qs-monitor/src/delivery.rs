//! In-memory delivery queues for InfluxDB and Matrix.
//!
//! Each sink has one bounded queue and one worker. The worker reads from the
//! front, and removes entries only after the sink has accepted them. When a
//! queue is full the oldest entries are dropped.

use crate::config::InfluxDBConfig;
use anyhow::Result;
use influxdb2::models::{DataPoint, WriteDataPoint};
use influxdb2::{Client, RequestError};
use log::{error, info, warn};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

const INFLUX_QUEUE_LINES: usize = 100_000;
const MATRIX_QUEUE_MESSAGES: usize = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatrixOutput {
    pub room: String,
    pub body: String,
    pub transaction_id: String,
}

pub struct Outbox<T> {
    capacity: usize,
    inner: Mutex<Inner<T>>,
}

struct Inner<T> {
    entries: VecDeque<(u64, Instant, T)>,
    next_id: u64,
    dropped: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OutboxStats {
    pub pending: usize,
    pub oldest_pending_seconds: Option<u64>,
    pub dropped: u64,
}

impl<T: Clone> Outbox<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            inner: Mutex::new(Inner {
                entries: VecDeque::new(),
                next_id: 0,
                dropped: 0,
            }),
        }
    }

    pub fn extend(&self, items: impl IntoIterator<Item = T>) {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        for item in items {
            if inner.entries.len() >= self.capacity {
                inner.entries.pop_front();
                inner.dropped += 1;
            }
            let id = inner.next_id;
            inner.next_id += 1;
            inner.entries.push_back((id, now, item));
        }
    }

    /// Up to `max` entries from the front, with the id to pass to
    /// [`Outbox::remove_through`] once they are delivered.
    pub fn peek(&self, max: usize) -> Option<(u64, Vec<T>)> {
        let inner = self.inner.lock().unwrap();
        let entries = inner.entries.iter().take(max.max(1));
        let items: Vec<_> = entries.map(|(id, _, item)| (*id, item.clone())).collect();
        let last = items.last()?.0;
        Some((last, items.into_iter().map(|(_, item)| item).collect()))
    }

    /// Removes delivered entries. Entries dropped while delivery was under way
    /// are already gone, so this removes by id rather than by count.
    pub fn remove_through(&self, id: u64) {
        let mut inner = self.inner.lock().unwrap();
        while inner
            .entries
            .front()
            .is_some_and(|(entry, _, _)| *entry <= id)
        {
            inner.entries.pop_front();
        }
    }

    pub fn stats(&self) -> OutboxStats {
        let inner = self.inner.lock().unwrap();
        OutboxStats {
            pending: inner.entries.len(),
            oldest_pending_seconds: inner
                .entries
                .front()
                .map(|(_, queued, _)| queued.elapsed().as_secs()),
            dropped: inner.dropped,
        }
    }
}

/// The sinks that events are handed to. A sink that is not configured is
/// `None`, and events for it are discarded at once.
#[derive(Clone, Default)]
pub struct Delivery {
    pub influx: Option<Arc<Outbox<String>>>,
    pub matrix: Option<(String, Arc<Outbox<MatrixOutput>>)>,
}

impl Delivery {
    pub fn new(influx: bool, matrix_room: Option<String>) -> Self {
        Self {
            influx: influx.then(|| Arc::new(Outbox::new(INFLUX_QUEUE_LINES))),
            matrix: matrix_room.map(|room| (room, Arc::new(Outbox::new(MATRIX_QUEUE_MESSAGES)))),
        }
    }

    pub fn send_lines(&self, lines: Vec<String>) {
        if let Some(influx) = &self.influx {
            influx.extend(lines);
        }
    }

    pub fn send_points(&self, points: Vec<DataPoint>) -> Result<()> {
        if self.influx.is_some() {
            self.send_lines(points_to_lines(points)?);
        }
        Ok(())
    }

    /// Queues a Run message for Matrix if it is one people are told about.
    /// `key` identifies the event, so that a retried send is not shown twice.
    pub fn send_run_message(&self, machine: &str, key: &str, message: &str) {
        let interesting = ["Error", "Ended", "Aborted", "Stopped", "Starting"]
            .iter()
            .any(|needle| message.contains(needle));
        if interesting {
            self.send_notice(machine, key, message);
        }
    }

    /// Queues a message for Matrix. `key` identifies it, as for
    /// [`Delivery::send_run_message`].
    pub fn send_notice(&self, machine: &str, key: &str, message: &str) {
        if let Some((room, outbox)) = &self.matrix {
            outbox.extend([matrix_output(machine, key, room, message)]);
        }
    }

    pub fn outboxes(&self) -> impl Iterator<Item = OutboxStats> + '_ {
        let influx = self.influx.iter().map(|outbox| outbox.stats());
        let matrix = self.matrix.iter().map(|(_, outbox)| outbox.stats());
        influx.chain(matrix)
    }

    pub fn pending(&self) -> usize {
        self.outboxes().map(|stats| stats.pending).sum()
    }
}

pub fn points_to_lines(points: Vec<DataPoint>) -> Result<Vec<String>> {
    points
        .into_iter()
        .map(|point| {
            let mut buffer = Vec::new();
            point.write_data_point_to(&mut buffer)?;
            Ok(String::from_utf8(buffer)?.trim_end().to_string())
        })
        .collect()
}

fn matrix_output(machine: &str, key: &str, room: &str, message: &str) -> MatrixOutput {
    let mut digest = Sha256::new();
    for part in [machine, key, room] {
        digest.update(part.as_bytes());
        digest.update([0]);
    }
    MatrixOutput {
        room: room.to_string(),
        body: format!("{machine}: {message}"),
        transaction_id: format!("qs-monitor-{:x}", digest.finalize()),
    }
}

pub async fn run_influx_worker(
    outbox: Arc<Outbox<String>>,
    config: InfluxDBConfig,
    cancellation: CancellationToken,
) -> Result<()> {
    let client = Client::new(&config.url, &config.org, &config.token);
    let batch_size = config.batch_size.unwrap_or(100).max(1);
    let idle = Duration::from_millis(config.flush_interval_ms.unwrap_or(10_000).max(100));
    let mut consecutive_failures = 0_u32;
    info!("Influx delivery worker started");
    loop {
        let Some((through, lines)) = outbox.peek(batch_size) else {
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                _ = tokio::time::sleep(idle) => continue,
            }
        };
        let delay = match client
            .write_line_protocol(&config.org, &config.bucket, lines.join("\n"))
            .await
        {
            Ok(()) => {
                consecutive_failures = 0;
                outbox.remove_through(through);
                continue;
            }
            Err(error) if is_rejection(&error) => {
                consecutive_failures = 0;
                error!(
                    "InfluxDB rejected a batch of {} lines; dropping it: {error}",
                    lines.len()
                );
                outbox.remove_through(through);
                continue;
            }
            Err(error) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                warn!("Influx delivery failed; retrying: {error}");
                Duration::from_secs(1 << consecutive_failures.min(8))
            }
        };
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = tokio::time::sleep(delay) => {},
        }
    }
}

/// Whether InfluxDB refused the batch itself, so that sending it again would
/// fail the same way. Timeouts (408) and rate limits (429) are worth retrying.
fn is_rejection(error: &RequestError) -> bool {
    match error {
        RequestError::Http { status, .. } => {
            status.is_client_error() && !matches!(status.as_u16(), 408 | 429)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    /// Answers each InfluxDB write with the next status in `statuses` and
    /// reports the request body.
    async fn fake_influx(
        statuses: Vec<u16>,
    ) -> (String, tokio::sync::mpsc::UnboundedReceiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (bodies, received) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            for status in statuses {
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    if stream.read_line(&mut line).await.unwrap() == 0 {
                        return;
                    }
                    let line = line.trim_end().to_ascii_lowercase();
                    if line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                stream.read_exact(&mut body).await.unwrap();
                bodies.send(String::from_utf8(body).unwrap()).unwrap();
                let text = if status == 204 { "" } else { "{}" };
                let response = format!(
                    "HTTP/1.1 {status} X\r\ncontent-length: {}\r\n\r\n{text}",
                    text.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        (url, received)
    }

    /// Runs the worker until the server has answered every status and the
    /// queue holds `expect_pending` lines.
    async fn deliver(statuses: Vec<u16>, lines: &[&str], expect_pending: usize) -> Vec<String> {
        let count = statuses.len();
        let (url, mut received) = fake_influx(statuses).await;
        let outbox = Arc::new(Outbox::new(10));
        outbox.extend(lines.iter().map(|line| line.to_string()));
        let config = InfluxDBConfig {
            url,
            org: "org".into(),
            bucket: "bucket".into(),
            token: "token".into(),
            batch_size: Some(1),
            flush_interval_ms: None,
        };
        let cancellation = CancellationToken::new();
        let worker = tokio::spawn(run_influx_worker(
            outbox.clone(),
            config,
            cancellation.clone(),
        ));
        let mut bodies = Vec::new();
        for _ in 0..count {
            bodies.push(received.recv().await.unwrap());
        }
        for _ in 0..100 {
            if outbox.stats().pending == expect_pending {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(outbox.stats().pending, expect_pending);
        cancellation.cancel();
        worker.await.unwrap().unwrap();
        bodies
    }

    #[tokio::test(start_paused = true)]
    async fn a_rejected_influx_batch_is_dropped() {
        let bodies = deliver(vec![400, 204], &["a", "b"], 0).await;
        assert_eq!(bodies, ["a", "b"]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_influx_batch_is_retried_after_other_errors() {
        let bodies = deliver(vec![500, 429, 408, 204], &["a", "b"], 1).await;
        assert_eq!(bodies, ["a", "a", "a", "a"]);
    }

    #[test]
    fn delivered_entries_are_removed_by_id() {
        let outbox = Outbox::new(10);
        outbox.extend(["a", "b", "c"]);
        let (through, items) = outbox.peek(2).unwrap();
        assert_eq!(items, ["a", "b"]);
        // Still queued until delivery succeeds.
        assert_eq!(outbox.peek(2).unwrap().1, ["a", "b"]);
        outbox.remove_through(through);
        assert_eq!(outbox.peek(10).unwrap().1, ["c"]);
        assert_eq!(outbox.stats().pending, 1);
    }

    #[test]
    fn a_full_queue_drops_the_oldest_entries() {
        let outbox = Outbox::new(3);
        outbox.extend(["a", "b", "c"]);
        let (through, _) = outbox.peek(2).unwrap();
        outbox.extend(["d", "e"]);
        assert_eq!(outbox.peek(10).unwrap().1, ["c", "d", "e"]);
        assert_eq!(outbox.stats().dropped, 2);
        // Delivering "a" and "b" must not remove "c", which took their place.
        outbox.remove_through(through);
        assert_eq!(outbox.peek(10).unwrap().1, ["c", "d", "e"]);
    }

    #[test]
    fn only_notable_run_messages_go_to_matrix() {
        let delivery = Delivery::new(false, Some("!room:example.org".into()));
        delivery.send_run_message("qpcr-example", "epoch:1", "Stage 2");
        delivery.send_run_message("qpcr-example", "epoch:2", "Ended run");
        let (_, outbox) = delivery.matrix.as_ref().unwrap();
        let (_, messages) = outbox.peek(10).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].body, "qpcr-example: Ended run");
        assert!(messages[0].transaction_id.starts_with("qs-monitor-"));
        // An unconfigured sink takes nothing.
        delivery.send_lines(vec!["line".into()]);
        assert!(delivery.influx.is_none());
    }
}
