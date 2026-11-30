//! Typed client for qslib-server's optional `/api/v1` HTTP API.
//!
//! This is the only qslib-server client: qs-monitor uses it directly, and the
//! Python `qslib.server.ServerClient` wraps it. Resources are returned as any
//! type that can be deserialized from their JSON, so callers can use the
//! types in `qslib_core::server_api` or `serde_json::Value`.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Value;

use qslib_core::server_api::{FileContextRoot, StartRunRequest, SystemLogDto};

pub const DEFAULT_SERVER_PORT: u16 = 7500;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const NEGATIVE_CACHE: Duration = Duration::from_secs(30);
const MAX_SSE_EVENT_BYTES: usize = 1024 * 1024;
/// The server sends a keep-alive comment every 15 seconds.
const SSE_READ_TIMEOUT: Duration = Duration::from_secs(30);
const STATUS_QUERY: &str = "instrument-status";
type EventByteStream =
    Pin<Box<dyn futures::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send>>;

/// Structured fields of a server error response or operation error.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ErrorInfo {
    pub status: Option<u16>,
    pub code: Option<String>,
    pub retryable: bool,
    pub outcome: Option<String>,
    pub request_id: Option<String>,
    pub details: Option<Value>,
}

impl ErrorInfo {
    fn from_operation_error(error: &Value) -> Self {
        Self {
            status: error
                .get("status")
                .and_then(Value::as_u64)
                .and_then(|status| u16::try_from(status).ok()),
            code: error.get("code").and_then(ValueExt::string),
            retryable: error
                .get("retryable")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            outcome: error.get("outcome").and_then(ValueExt::string),
            request_id: error.get("request_id").and_then(ValueExt::string),
            details: error
                .get("details")
                .filter(|value| !value.is_null())
                .cloned(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// The request could not be sent or its response could not be read.
    /// `submitted` is false when the connection was never established.
    #[error("cannot reach qslib-server at {url}: {source}")]
    Unreachable {
        url: String,
        submitted: bool,
        #[source]
        source: reqwest::Error,
    },
    #[error("qslib-server at {url} did not respond within {timeout:?}")]
    TimedOut {
        url: String,
        submitted: bool,
        timeout: Duration,
    },
    /// Something answered, but not with valid HTTP.
    #[error("invalid HTTP response from qslib-server at {url}: {source}")]
    InvalidResponse {
        url: String,
        #[source]
        source: reqwest::Error,
    },
    /// A recent capability probe could not reach the server.
    #[error("qslib-server capability probe is negatively cached")]
    ProbeSuppressed,
    #[error("qslib-server returned HTTP {status}: {message}")]
    Http {
        status: u16,
        message: String,
        info: Box<ErrorInfo>,
    },
    /// An accepted operation finished in the `failed` state.
    #[error("{message}")]
    OperationFailed {
        message: String,
        info: Box<ErrorInfo>,
    },
    #[error("qslib-server response error: {0}")]
    Decode(String),
    /// A ranged read found that the file had changed since it was opened.
    #[error("file changed on qslib-server while it was being read")]
    FileChanged,
    #[error("{0}")]
    InvalidEvent(String),
    #[error("{abspath:?} does not map to a named qslib-server file context")]
    NotUnderRoot { abspath: String },
    /// A mutation may or may not have been applied; inspect `state_query`,
    /// and retry an operation only with `idempotency_key`.
    #[error("{message}; query {state_query} for the state")]
    OutcomeUnknown {
        state_query: String,
        message: String,
        idempotency_key: Option<String>,
        info: Box<ErrorInfo>,
    },
    #[error("qslib-server does not provide the {rel:?} resource")]
    MissingRelation { rel: String },
    /// Reading or writing a local file failed.
    #[error("{}: {source}", path.display())]
    Local {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },
}

impl ServerError {
    /// Whether the server explicitly denied authorization.
    pub fn is_authorization_failure(&self) -> bool {
        matches!(
            self,
            Self::Http {
                status: 401 | 403,
                ..
            }
        )
    }

    fn local(path: &std::path::Path, source: std::io::Error) -> Self {
        Self::Local {
            path: path.to_path_buf(),
            source,
        }
    }

    fn unknown(state_query: &str, message: impl Into<String>) -> Self {
        Self::OutcomeUnknown {
            state_query: state_query.to_string(),
            message: message.into(),
            idempotency_key: None,
            info: Box::default(),
        }
    }

    fn unreachable(&self) -> bool {
        matches!(
            self,
            Self::Unreachable { .. } | Self::TimedOut { .. } | Self::ProbeSuppressed
        )
    }

    fn retryable_poll_failure(&self) -> bool {
        match self {
            Self::Unreachable { .. }
            | Self::TimedOut { .. }
            | Self::InvalidResponse { .. }
            | Self::Decode(_) => true,
            Self::Http { status, info, .. } => {
                info.retryable || *status == 408 || *status == 429 || *status >= 500
            }
            _ => false,
        }
    }

    fn with_idempotency_key(mut self, key: &str) -> Self {
        if let Self::OutcomeUnknown {
            idempotency_key, ..
        } = &mut self
        {
            *idempotency_key = Some(key.to_string());
        }
        self
    }
}

/// An operation resource. `record` holds the server's JSON unchanged.
#[derive(Debug, Clone)]
pub struct OperationRecord {
    pub id: String,
    pub state: String,
    pub record: Value,
    /// Poll target captured from the 202 response body or Location header.
    pub poll_path: Option<String>,
}

impl OperationRecord {
    fn from_value(record: Value) -> Option<Self> {
        let id = record.get("id")?.as_str().filter(|id| !id.is_empty())?;
        Some(Self {
            id: id.to_string(),
            state: record
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            poll_path: None,
            record,
        })
    }

    fn link_href(&self, rel: &str) -> Option<String> {
        link_href(&self.record, rel)
    }
}

#[derive(Debug, Clone)]
pub struct ServerEvent {
    /// Opaque SSE cursor; do not parse or perform arithmetic on it.
    pub id: Option<String>,
    pub event: String,
    pub data: Value,
}

/// Deserialized entry document; values under `_links` are inspected lazily so
/// that unexpected members do not fail decoding.
#[derive(Debug, Default, Deserialize)]
struct LinkIndex {
    #[serde(default, rename = "_links")]
    links: HashMap<String, Value>,
    #[serde(default, rename = "_templates")]
    templates: HashMap<String, Value>,
}

impl LinkIndex {
    /// Look up a relation, `qs:`-prefixed first, then bare.
    fn link_href(&self, rel: &str) -> Option<String> {
        let value = self
            .links
            .get(&format!("qs:{rel}"))
            .or_else(|| self.links.get(rel))?;
        value.get("href").and_then(ValueExt::string)
    }
}

fn link_href(record: &Value, rel: &str) -> Option<String> {
    record
        .get("_links")?
        .get(rel)?
        .get("href")
        .and_then(ValueExt::string)
}

/// Discovery caches; the mutex is only held for reads and swaps, never
/// across an await.
#[derive(Debug, Default)]
struct Caches {
    capabilities: Option<Value>,
    capabilities_retry_at: Option<Instant>,
    entry: Option<Arc<LinkIndex>>,
}

/// Expand an RFC 6570 template supporting only `{var}` (percent-encoding
/// simple expansion), `{+var}` (reserved expansion for pre-encoded values),
/// and a final `{?var,...}` (form-style query, leaving out variables that are
/// not given). Any other operator or modifier makes the template unusable and
/// returns `None`, as does an unknown variable in a path expression. A
/// trailing `/` left by an empty expansion is trimmed.
fn expand_template(template: &str, params: &[(&str, &str)]) -> Option<String> {
    let valid_name = |name: &str| {
        !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    };
    let lookup = |name: &str| {
        params
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| *value)
    };
    let mut output = String::with_capacity(template.len());
    let mut query = String::new();
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        output.push_str(&rest[..start]);
        let after = &rest[start + 1..];
        let end = after.find('}')?;
        let expression = &after[..end];
        rest = &after[end + 1..];
        if let Some(names) = expression.strip_prefix('?') {
            if !rest.is_empty() {
                return None;
            }
            for name in names.split(',') {
                if !valid_name(name) {
                    return None;
                }
                if let Some(value) = lookup(name) {
                    query.push(if query.is_empty() { '?' } else { '&' });
                    query.push_str(name);
                    query.push('=');
                    query.push_str(&url_encode(value));
                }
            }
            continue;
        }
        let (raw, name) = match expression.strip_prefix('+') {
            Some(name) => (true, name),
            None => (false, expression),
        };
        if !valid_name(name) {
            return None;
        }
        let value = lookup(name)?;
        if raw {
            output.push_str(value);
        } else {
            output.push_str(&url_encode(value));
        }
    }
    if rest.contains('}') {
        return None;
    }
    output.push_str(rest);
    while output.len() > 1 && output.ends_with('/') {
        output.pop();
    }
    output.push_str(&query);
    Some(output)
}

#[derive(Debug, Clone)]
pub struct ServerClient {
    base_url: String,
    token: Option<String>,
    client: reqwest::Client,
    connect_timeout: Duration,
    /// Deadline for a whole request whose body is small, such as JSON.
    request_timeout: Duration,
    /// Limit on waiting for the response to a download, and on each wait for
    /// more of its body; a download as a whole has no deadline.
    read_timeout: Duration,
    /// Deadline for the health and capability probes.
    probe_timeout: Option<Duration>,
    caches: Arc<Mutex<Caches>>,
}

impl ServerClient {
    /// A client with a 3-second connection timeout, and a 120-second limit
    /// on requests and on downloads stalling.
    pub fn new(host: &str, port: u16, token: Option<String>) -> Self {
        Self::build(
            host,
            port,
            token,
            CONNECT_TIMEOUT,
            REQUEST_TIMEOUT,
            REQUEST_TIMEOUT,
        )
    }

    /// A client in which `timeout` limits connecting, each request, and each
    /// stall of a download.
    pub fn with_timeout(host: &str, port: u16, token: Option<String>, timeout: Duration) -> Self {
        Self::build(host, port, token, timeout, timeout, timeout)
    }

    fn build(
        host: &str,
        port: u16,
        token: Option<String>,
        connect_timeout: Duration,
        request_timeout: Duration,
        read_timeout: Duration,
    ) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .build()
            .expect("building qslib-server HTTP client");
        Self {
            base_url: format!("http://{host}:{port}"),
            token,
            client,
            connect_timeout,
            request_timeout,
            read_timeout,
            probe_timeout: None,
            caches: Arc::new(Mutex::new(Caches::default())),
        }
    }

    /// Set a shorter deadline for the health and capability probes.
    pub fn set_probe_timeout(&mut self, timeout: Option<Duration>) {
        self.probe_timeout = timeout;
    }

    fn lock_caches(&self) -> std::sync::MutexGuard<'_, Caches> {
        self.caches
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Forget the cached entry document and capabilities, so the next request
    /// rediscovers them (for example after a server redeployment).
    pub fn invalidate_discovery(&self) {
        *self.lock_caches() = Caches::default();
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Return the health resource, which answers whatever the credentials.
    pub async fn health<T: DeserializeOwned>(&self) -> Result<T, ServerError> {
        let request = self.get("/health")?.timeout(self.probe_deadline());
        self.read_json(request).await
    }

    /// Query capabilities once. A server that cannot be reached is not asked
    /// again for 30 seconds. Constructing a client does not probe the server.
    pub async fn capabilities<T: DeserializeOwned>(&self) -> Result<T, ServerError> {
        let value = self.capabilities_value().await?;
        serde_json::from_value(value)
            .map_err(|error| ServerError::Decode(format!("decoding capabilities: {error}")))
    }

    async fn capabilities_value(&self) -> Result<Value, ServerError> {
        {
            let caches = self.lock_caches();
            if let Some(capabilities) = &caches.capabilities {
                return Ok(capabilities.clone());
            }
            if caches
                .capabilities_retry_at
                .is_some_and(|retry_at| Instant::now() < retry_at)
            {
                return Err(ServerError::ProbeSuppressed);
            }
        }
        let request = self
            .get("/api/v1/capabilities")?
            .timeout(self.probe_deadline());
        match self.read_json::<Value>(request).await {
            Ok(capabilities) => {
                let mut caches = self.lock_caches();
                caches.capabilities_retry_at = None;
                Ok(caches
                    .capabilities
                    .get_or_insert_with(|| capabilities.clone())
                    .clone())
            }
            Err(error) => {
                if error.unreachable() {
                    self.lock_caches().capabilities_retry_at =
                        Some(Instant::now() + NEGATIVE_CACHE);
                }
                Err(error)
            }
        }
    }

    fn probe_deadline(&self) -> Duration {
        self.probe_timeout.unwrap_or(self.request_timeout)
    }

    /// Fetch and cache the entry document, which gives the paths of all
    /// resources except itself, the capabilities and the health resource.
    async fn entry_document(&self) -> Result<Arc<LinkIndex>, ServerError> {
        if let Some(entry) = &self.lock_caches().entry {
            return Ok(entry.clone());
        }
        let index = Arc::new(self.read_json::<LinkIndex>(self.get("/api/v1")?).await?);
        Ok(self.lock_caches().entry.get_or_insert(index).clone())
    }

    /// Whether the entry document advertises a relation.
    pub async fn has_link(&self, rel: &str) -> Result<bool, ServerError> {
        Ok(self.entry_document().await?.link_href(rel).is_some())
    }

    /// Whether the entry document advertises a mutation template, which the
    /// server does only when its policy and the caller's role allow it.
    pub async fn allows(&self, template_key: &str) -> Result<bool, ServerError> {
        Ok(self
            .entry_document()
            .await?
            .templates
            .contains_key(template_key))
    }

    /// Resolve a relation of the entry document to a request path. A link to
    /// another origin is refused, so that the bearer token is never sent
    /// there.
    async fn resolve(&self, rel: &str, params: &[(&str, &str)]) -> Result<String, ServerError> {
        let index = self.entry_document().await?;
        let href = index
            .link_href(rel)
            .ok_or_else(|| ServerError::MissingRelation {
                rel: rel.to_string(),
            })?;
        expand_template(&href, params)
            .and_then(|expanded| self.local_or_same_origin(&expanded))
            .ok_or_else(|| {
                ServerError::Decode(format!(
                    "cannot use the {rel} link {href:?} of qslib-server"
                ))
            })
    }

    /// Accept a local path or a same-origin URL (reduced to its path), so the
    /// bearer token is never sent to another origin.
    pub fn local_or_same_origin(&self, href: &str) -> Option<String> {
        if href.starts_with('/') && !href.starts_with("//") {
            return Some(href.to_string());
        }
        let url = reqwest::Url::parse(href).ok()?;
        let base = reqwest::Url::parse(&self.base_url).ok()?;
        (url.scheme() == base.scheme()
            && url.host_str() == base.host_str()
            && url.port_or_known_default() == base.port_or_known_default())
        .then(|| {
            let mut path = url.path().to_string();
            if let Some(query) = url.query() {
                path.push('?');
                path.push_str(query);
            }
            path
        })
    }

    pub async fn instrument_status<T: DeserializeOwned>(&self) -> Result<T, ServerError> {
        self.get_rel(STATUS_QUERY, &[]).await
    }

    /// Return the last `limit` entries of the instrument's error log, oldest
    /// first, or all of them if `limit` is 0.
    pub async fn instrument_errors<T: DeserializeOwned>(
        &self,
        limit: u32,
    ) -> Result<Vec<T>, ServerError> {
        let path = self.resolve("instrument-errors", &[]).await?;
        let request = self.get(&path)?.query(&[("limit", limit)]);
        let mut response: Value = self.read_json(request).await?;
        match response.get_mut("errors").map(Value::take) {
            Some(errors @ Value::Array(_)) => serde_json::from_value(errors).map_err(|error| {
                ServerError::Decode(format!("decoding error log entries: {error}"))
            }),
            _ => Ok(Vec::new()),
        }
    }

    /// Return the text of one of the instrument's operating system logs,
    /// `kernel` or `logcat`.
    pub async fn system_log(&self, name: &str) -> Result<String, ServerError> {
        let log: SystemLogDto = self
            .get_rel("instrument-system-log", &[("name", name)])
            .await?;
        Ok(log.text)
    }

    pub async fn current_run<T: DeserializeOwned>(&self) -> Result<T, ServerError> {
        self.get_rel("current-run", &[]).await
    }

    pub async fn set_power(&self, enabled: bool) -> Result<(), ServerError> {
        self.put_rel("instrument-power", serde_json::json!({"enabled": enabled}))
            .await
    }

    pub async fn set_block(&self, enabled: bool, target_c: Option<f64>) -> Result<(), ServerError> {
        self.put_rel(
            "instrument-block",
            serde_json::json!({"enabled": enabled, "target_c": target_c}),
        )
        .await
    }

    pub async fn set_indicator(&self, color: &str, mode: &str) -> Result<(), ServerError> {
        self.put_rel(
            "instrument-indicator",
            serde_json::json!({"color": color, "mode": mode}),
        )
        .await
    }

    pub async fn indicator_off(&self) -> Result<(), ServerError> {
        let path = self.resolve("instrument-indicator-off", &[]).await?;
        let state_query = self.resolve(STATUS_QUERY, &[]).await?;
        let response = self.send_mutation(self.post(&path)?, &state_query).await?;
        read_mutation_json::<Value>(response, &state_query).await?;
        Ok(())
    }

    pub async fn set_drawer(
        &self,
        position: &str,
        lower_cover: bool,
        verify: bool,
    ) -> Result<(), ServerError> {
        self.put_rel(
            "instrument-drawer",
            serde_json::json!({
                "position": position,
                "lower_cover": lower_cover,
                "verify": verify,
            }),
        )
        .await
    }

    /// Lower the cover; with `ensure_drawer`, the server first closes the
    /// drawer if it is open or its position is unknown.
    pub async fn set_cover(
        &self,
        position: &str,
        verify: bool,
        ensure_drawer: bool,
    ) -> Result<(), ServerError> {
        self.put_rel(
            "instrument-cover",
            serde_json::json!({
                "position": position,
                "verify": verify,
                "ensure_drawer": ensure_drawer,
            }),
        )
        .await
    }

    pub async fn list_experiments<T: DeserializeOwned>(&self) -> Result<T, ServerError> {
        self.get_rel("experiments", &[]).await
    }

    pub async fn experiment<T: DeserializeOwned>(&self, name: &str) -> Result<T, ServerError> {
        self.get_rel("experiment", &[("name", name)]).await
    }

    /// Stage an experiment package and return its ETag.
    pub async fn stage_package(
        &self,
        name: &str,
        package: Vec<u8>,
        timeout: Option<Duration>,
    ) -> Result<String, ServerError> {
        let path = self
            .resolve("experiment-package", &[("name", name)])
            .await?;
        let state_query = self.resolve("experiment", &[("name", name)]).await?;
        let mut request = self
            .request(reqwest::Method::PUT, &path)?
            .header(reqwest::header::CONTENT_TYPE, "application/zip")
            .body(package);
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        let response = self.send_mutation(request, &state_query).await?;
        let etag = header_string(&response, reqwest::header::ETAG);
        read_mutation_bytes(response, &state_query).await?;
        etag.ok_or_else(|| {
            ServerError::unknown(&state_query, "qslib-server package response omitted ETag")
        })
    }

    /// Delete a staged package only if its ETag still matches.
    pub async fn delete_staged_package(&self, name: &str, etag: &str) -> Result<(), ServerError> {
        let path = self
            .resolve("experiment-package", &[("name", name)])
            .await?;
        let state_query = self.resolve("experiment", &[("name", name)]).await?;
        let request = self
            .request(reqwest::Method::DELETE, &path)?
            .header(reqwest::header::IF_MATCH, etag);
        let response = self.send_mutation(request, &state_query).await?;
        read_mutation_bytes(response, &state_query).await?;
        Ok(())
    }

    /// Return a staged package and its ETag.
    pub async fn package(&self, name: &str) -> Result<(Vec<u8>, Option<String>), ServerError> {
        let path = self
            .resolve("experiment-package", &[("name", name)])
            .await?;
        self.download(&path, "application/zip").await
    }

    pub async fn delete_experiment(&self, name: &str) -> Result<(), ServerError> {
        let path = self.resolve("experiment", &[("name", name)]).await?;
        let response = self
            .send_mutation(self.request(reqwest::Method::DELETE, &path)?, &path)
            .await?;
        read_mutation_bytes(response, &path).await?;
        Ok(())
    }

    pub async fn list_runs(&self, location: &str) -> Result<Vec<String>, ServerError> {
        let path = self.resolve("runs", &[]).await?;
        let request = self.get(&path)?.query(&[("location", location)]);
        let runs: Value = self.read_json(request).await?;
        Ok(runs
            .get("runs")
            .and_then(Value::as_array)
            .map(|names| {
                names
                    .iter()
                    .map(|name| match name {
                        Value::String(name) => name.clone(),
                        other => other.to_string(),
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    pub async fn run<T: DeserializeOwned>(&self, name: &str) -> Result<T, ServerError> {
        self.get_rel("run", &[("name", name)]).await
    }

    /// Check whether starting `experiment` would conflict with existing
    /// state, without staging anything.
    pub async fn preflight_run(
        &self,
        experiment: &str,
        overwrite: &str,
    ) -> Result<(), ServerError> {
        let path = self
            .resolve(
                "run-preflight",
                &[("experiment", experiment), ("overwrite", overwrite)],
            )
            .await?;
        self.read_json::<Value>(self.get(&path)?).await?;
        Ok(())
    }

    pub async fn start_run(
        &self,
        input: &StartRunRequest,
        idempotency_key: &str,
        timeout: Option<Duration>,
    ) -> Result<OperationRecord, ServerError> {
        let path = self.resolve("runs", &[]).await?;
        let state_query = self.resolve("current-run", &[]).await?;
        let mut request = self.post(&path)?.json(input);
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        self.send_operation(request, &state_query, idempotency_key)
            .await
    }

    /// Return the instrument's active protocol.
    pub async fn running_protocol<T: DeserializeOwned>(&self) -> Result<T, ServerError> {
        self.get_rel("current-protocol", &[]).await
    }

    /// Replace the current run's live and persisted protocol, returning the
    /// server's response.
    pub async fn replace_protocol<T: DeserializeOwned>(
        &self,
        name: &str,
        scpi: &str,
        tcprotocol_xml: &str,
        qsl_tcprotocol_xml: &str,
    ) -> Result<T, ServerError> {
        let path = self.resolve("run-protocol", &[("name", name)]).await?;
        let state_query = self.resolve("current-protocol", &[]).await?;
        let request = self
            .request(reqwest::Method::PUT, &path)?
            .json(&serde_json::json!({
                "scpi": scpi,
                "tcprotocol_xml": tcprotocol_xml,
                "qsl_tcprotocol_xml": qsl_tcprotocol_xml,
            }));
        let response = self.send_mutation(request, &state_query).await?;
        read_mutation_json(response, &state_query).await
    }

    pub async fn eds(&self, name: &str) -> Result<Vec<u8>, ServerError> {
        let path = self.resolve("run-eds", &[("name", name)]).await?;
        Ok(self.download(&path, "application/zip").await?.0)
    }

    /// Restart the InstrumentServer. The server refuses this while a run is
    /// active unless `force` is set.
    pub async fn restart_instrument(
        &self,
        idempotency_key: &str,
        force: bool,
    ) -> Result<OperationRecord, ServerError> {
        let path = self.resolve("instrument-restart", &[]).await?;
        let state_query = self.resolve("health", &[]).await?;
        let request = self.post(&path)?.json(&serde_json::json!({"force": force}));
        self.send_operation(request, &state_query, idempotency_key)
            .await
    }

    /// Raw SCPI over an isolated connection, limited by the token's role and
    /// the server's policy.
    pub async fn raw_scpi(
        &self,
        command: &str,
        access: Option<&str>,
        timeout_ms: Option<u64>,
    ) -> Result<String, ServerError> {
        let path = self.resolve("scpi", &[]).await?;
        let state_query = self.resolve(STATUS_QUERY, &[]).await?;
        let mut body = serde_json::json!({"command": command});
        if let Some(access) = access {
            body["access"] = access.into();
        }
        if let Some(timeout_ms) = timeout_ms {
            body["timeout_ms"] = timeout_ms.into();
        }
        let timeout = Duration::from_millis(timeout_ms.unwrap_or(30_000)) + Duration::from_secs(5);
        let request = self.post(&path)?.json(&body).timeout(timeout);
        let response = self.send_mutation(request, &state_query).await?;
        let bytes = read_mutation_bytes(response, &state_query).await?;
        String::from_utf8(bytes).map_err(|_error| {
            ServerError::unknown(
                &state_query,
                "qslib-server raw SCPI response was not valid UTF-8",
            )
        })
    }

    pub async fn run_action(
        &self,
        name: &str,
        action: &str,
        idempotency_key: &str,
    ) -> Result<OperationRecord, ServerError> {
        let path = self
            .resolve("run-action", &[("name", name), ("action", action)])
            .await?;
        let state_query = self.resolve("run", &[("name", name)]).await?;
        self.send_operation(self.post(&path)?, &state_query, idempotency_key)
            .await
    }

    pub async fn operation<T: DeserializeOwned>(&self, id: &str) -> Result<T, ServerError> {
        self.get_rel("operation", &[("id", id)]).await
    }

    /// Wait for a previously accepted operation to succeed, preferring the
    /// poll target the server supplied with its 202 response.
    pub async fn wait_operation_record(
        &self,
        record: &OperationRecord,
        timeout: Duration,
    ) -> Result<OperationRecord, ServerError> {
        self.wait_operation(&record.id, record.poll_path.as_deref(), timeout)
            .await
    }

    /// Wait for an operation to succeed. `poll_path`, if usable, is polled
    /// instead of the `operation` relation. A failed operation gives
    /// `OperationFailed`; an operation whose state cannot be determined in
    /// time, or that ended in the `unknown` state, gives `OutcomeUnknown`.
    pub async fn wait_operation(
        &self,
        id: &str,
        poll_path: Option<&str>,
        timeout: Duration,
    ) -> Result<OperationRecord, ServerError> {
        let poll_path = match poll_path.and_then(|path| self.local_or_same_origin(path)) {
            Some(path) => path,
            None => self.resolve("operation", &[("id", id)]).await?,
        };
        let deadline = Instant::now() + timeout;
        // The last failed poll, if the server never answered after it, is
        // reported with the timeout.
        let mut last_error: Option<ServerError> = None;
        let timed_out = |last_error: &Option<ServerError>| {
            let (message, info) = match last_error {
                Some(error) => (
                    format!("timed out waiting for operation {id}; the last poll failed: {error}"),
                    match error {
                        ServerError::Http { info, .. } => info.clone(),
                        _ => Box::default(),
                    },
                ),
                None => (
                    format!("timed out waiting for operation {id}"),
                    Box::default(),
                ),
            };
            ServerError::OutcomeUnknown {
                state_query: poll_path.clone(),
                message,
                idempotency_key: None,
                info,
            }
        };
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(timed_out(&last_error));
            }
            let request = self.get(&poll_path)?;
            match tokio::time::timeout(remaining, self.read_json::<Value>(request)).await {
                Ok(Ok(value)) => {
                    last_error = None;
                    let state = value
                        .get("state")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let error = value.get("error").cloned().unwrap_or(Value::Null);
                    let message = |default: String| {
                        error
                            .get("message")
                            .and_then(Value::as_str)
                            .filter(|message| !message.is_empty())
                            .map(str::to_string)
                            .unwrap_or(default)
                    };
                    match state.as_str() {
                        "succeeded" => {
                            let mut record = OperationRecord::from_value(value.clone())
                                .unwrap_or_else(|| OperationRecord {
                                    id: id.to_string(),
                                    state: state.clone(),
                                    record: value,
                                    poll_path: None,
                                });
                            record.poll_path = Some(poll_path.clone());
                            return Ok(record);
                        }
                        "failed" => {
                            let mut info = ErrorInfo::from_operation_error(&error);
                            if info.outcome.is_none() {
                                info.outcome = Some(
                                    value
                                        .get("outcome")
                                        .and_then(Value::as_str)
                                        .filter(|outcome| !outcome.is_empty())
                                        .unwrap_or("not_started")
                                        .to_string(),
                                );
                            }
                            return Err(ServerError::OperationFailed {
                                message: message(format!("operation {id} failed")),
                                info: Box::new(info),
                            });
                        }
                        "unknown" => {
                            let mut info = ErrorInfo::from_operation_error(&error);
                            info.request_id = None;
                            return Err(ServerError::OutcomeUnknown {
                                state_query: poll_path.clone(),
                                message: message(format!("operation {id} outcome is unknown")),
                                idempotency_key: None,
                                info: Box::new(info),
                            });
                        }
                        _ => {}
                    }
                }
                Ok(Err(error)) if error.retryable_poll_failure() => last_error = Some(error),
                Ok(Err(error)) => {
                    let info = match &error {
                        ServerError::Http { info, .. } => info.clone(),
                        _ => Box::default(),
                    };
                    return Err(ServerError::OutcomeUnknown {
                        state_query: poll_path.clone(),
                        message: format!("could not determine outcome of operation {id}: {error}"),
                        idempotency_key: None,
                        info,
                    });
                }
                Err(_) => return Err(timed_out(&last_error)),
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(timed_out(&last_error));
            }
            tokio::time::sleep(remaining.min(Duration::from_millis(250))).await;
        }
    }

    async fn file_route(
        &self,
        rel: &str,
        context: &str,
        path: &str,
    ) -> Result<String, ServerError> {
        self.resolve(rel, &[("context", context), ("path", &encode_path(path))])
            .await
    }

    /// Read a file of a named context, from `range_start` if given.
    pub async fn get_file(
        &self,
        context: &str,
        path: &str,
        range_start: Option<u64>,
    ) -> Result<Vec<u8>, ServerError> {
        let mut data = Vec::new();
        self.copy_file(context, path, range_start, |chunk| {
            data.extend_from_slice(chunk);
            Ok(())
        })
        .await?;
        Ok(data)
    }

    /// Pass a file of a named context to `write` as it is received, checking
    /// that all of it arrives.
    pub async fn copy_file(
        &self,
        context: &str,
        path: &str,
        range_start: Option<u64>,
        write: impl FnMut(&[u8]) -> Result<(), ServerError> + Send,
    ) -> Result<u64, ServerError> {
        let route = self.file_route("file", context, path).await?;
        let mut request = self
            .stream_request(reqwest::Method::GET, &route)?
            .header(reqwest::header::ACCEPT, "application/octet-stream");
        if let Some(start) = range_start {
            request = request.header(reqwest::header::RANGE, format!("bytes={start}-"));
        }
        let mut body = self.send_stream(request, None).await?;
        let expected = body.content_length();
        let received = body.copy_to(write).await?;
        check_length(received, expected)?;
        Ok(received)
    }

    /// Replace `dest` with a file of a named context, writing it beside
    /// `dest` first so that `dest` is never partly written.
    pub async fn save_file(
        &self,
        context: &str,
        path: &str,
        range_start: Option<u64>,
        dest: &std::path::Path,
    ) -> Result<(), ServerError> {
        let directory = dest
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty());
        let name = dest.file_name().unwrap_or_default().to_string_lossy();
        let mut output = tempfile::Builder::new()
            .prefix(&format!(".{name}.download."))
            .tempfile_in(directory.unwrap_or(std::path::Path::new(".")))
            .map_err(|error| ServerError::local(dest, error))?;
        self.copy_file(context, path, range_start, |chunk| {
            std::io::Write::write_all(output.as_file_mut(), chunk)
                .map_err(|error| ServerError::local(dest, error))
        })
        .await?;
        output
            .persist(dest)
            .map_err(|error| ServerError::local(dest, error.error))?;
        Ok(())
    }

    /// Download a file of a named context to `dest`, continuing an earlier
    /// interrupted download where possible.
    ///
    /// Data is written to `.<name>.part` beside `dest`, and the server URL
    /// and ETag it came from to `.<name>.part.json`. A later call for the same
    /// URL requests only the rest, with `Range` and `If-Range`. If the partial
    /// data came from another URL, or the file has changed, the download
    /// starts over. Once the length matches the server's, the file is renamed
    /// to `dest`. If the call fails, the partial file is kept for the next
    /// call. `progress` is called with the bytes of the file received so far,
    /// counting earlier partial data, and its size if known.
    pub async fn download_file(
        &self,
        context: &str,
        path: &str,
        dest: &std::path::Path,
        timeout: Option<Duration>,
        mut progress: impl FnMut(u64, Option<u64>) -> Result<(), ServerError> + Send,
    ) -> Result<FileInfo, ServerError> {
        let name = dest.file_name().unwrap_or_default().to_string_lossy();
        let part = dest.with_file_name(format!(".{name}.part"));
        let info_file = dest.with_file_name(format!(".{name}.part.json"));
        let route = self.file_route("file", context, path).await?;
        let source = format!("{}{}", self.base_url, route);
        let mut resumable = true;
        loop {
            let (offset, saved_tag) = if resumable {
                partial_state(&part, &info_file, &source)
            } else {
                (0, None)
            };
            let mut request = self
                .stream_request(reqwest::Method::GET, &route)?
                .header(reqwest::header::ACCEPT, "application/octet-stream");
            if let Some(tag) = &saved_tag {
                request = request
                    .header(reqwest::header::RANGE, format!("bytes={offset}-"))
                    .header(reqwest::header::IF_RANGE, tag);
            }
            let start_over = || {
                let _ = std::fs::remove_file(&part);
                let _ = std::fs::remove_file(&info_file);
            };
            let mut body = match self.send_stream(request, timeout).await {
                // The partial file is already as long as the server's file.
                Err(ServerError::Http { status: 416, .. }) if saved_tag.is_some() => {
                    start_over();
                    resumable = false;
                    continue;
                }
                result => result?,
            };
            let etag = header_string(&body.response, reqwest::header::ETAG);
            let (mut done, total, append) = if body.response.status().as_u16() == 206 {
                let (start, total) = parse_content_range(
                    header_string(&body.response, reqwest::header::CONTENT_RANGE).as_deref(),
                )?;
                if start != offset || etag != saved_tag {
                    // A server without If-Range sent a range of a changed file.
                    start_over();
                    resumable = false;
                    continue;
                }
                (offset, total, true)
            } else {
                (0, body.content_length(), false)
            };
            let mut output = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .append(append)
                .truncate(!append)
                .open(&part)
                .map_err(|error| ServerError::local(&part, error))?;
            // Record the new ETag only once any old data has been truncated.
            match etag.as_deref().filter(|tag| !tag.starts_with("W/")) {
                Some(tag) => std::fs::write(
                    &info_file,
                    serde_json::json!({"source": source, "etag": tag}).to_string(),
                ),
                None => match std::fs::remove_file(&info_file) {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
                    _ => Ok(()),
                },
            }
            .map_err(|error| ServerError::local(&info_file, error))?;
            let last_modified = header_string(&body.response, reqwest::header::LAST_MODIFIED);
            body.copy_to(|chunk| {
                std::io::Write::write_all(&mut output, chunk)
                    .map_err(|error| ServerError::local(&part, error))?;
                done += chunk.len() as u64;
                progress(done, total)
            })
            .await?;
            drop(output);
            if let Some(total) = total {
                if done != total {
                    return Err(ServerError::Decode(format!(
                        "short qslib-server response: received {done} bytes, expected {total}"
                    )));
                }
            }
            std::fs::rename(&part, dest).map_err(|error| ServerError::local(dest, error))?;
            let _ = std::fs::remove_file(&info_file);
            return Ok(FileInfo {
                size: done,
                etag,
                mtime: last_modified
                    .and_then(|value| httpdate::parse_http_date(&value).ok())
                    .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|since| since.as_secs_f64()),
            });
        }
    }

    /// Return the size and ETag of a file of a named context.
    pub async fn file_head(
        &self,
        context: &str,
        path: &str,
        timeout: Option<Duration>,
    ) -> Result<(u64, Option<String>), ServerError> {
        let route = self.file_route("file", context, path).await?;
        let request = self.stream_request(reqwest::Method::HEAD, &route)?;
        let body = self.send_stream(request, timeout).await?;
        let size = header_string(&body.response, reqwest::header::CONTENT_LENGTH)
            .and_then(|length| length.parse().ok())
            .ok_or_else(|| {
                ServerError::Decode("qslib-server file response omitted its length".to_string())
            })?;
        Ok((size, header_string(&body.response, reqwest::header::ETAG)))
    }

    /// Read `count` bytes from `start` of a file of a named context, failing
    /// if its ETag is no longer `etag`.
    pub async fn file_range(
        &self,
        context: &str,
        path: &str,
        start: u64,
        count: u64,
        etag: Option<&str>,
        timeout: Option<Duration>,
    ) -> Result<Vec<u8>, ServerError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let route = self.file_route("file", context, path).await?;
        let mut request = self
            .stream_request(reqwest::Method::GET, &route)?
            .header(reqwest::header::ACCEPT, "application/octet-stream")
            .header(
                reqwest::header::RANGE,
                format!("bytes={start}-{}", start + count - 1),
            );
        if let Some(etag) = etag {
            request = request.header(reqwest::header::IF_RANGE, etag);
        }
        let mut body = self.send_stream(request, timeout).await?;
        if body.response.status().as_u16() != 206
            || header_string(&body.response, reqwest::header::ETAG).as_deref() != etag
        {
            return Err(ServerError::FileChanged);
        }
        let (range_start, _length) = parse_content_range(
            header_string(&body.response, reqwest::header::CONTENT_RANGE).as_deref(),
        )?;
        if range_start != start {
            return Err(ServerError::Decode(
                "qslib-server sent an unexpected range".to_string(),
            ));
        }
        let mut data = Vec::with_capacity(count as usize);
        body.copy_to(|chunk| {
            data.extend_from_slice(chunk);
            Ok(())
        })
        .await?;
        if data.len() as u64 != count {
            return Err(ServerError::Decode(format!(
                "short qslib-server range: received {} bytes, expected {count}",
                data.len()
            )));
        }
        Ok(data)
    }

    /// Write a file of a named context, only if its ETag is `etag` when
    /// given.
    pub async fn put_file(
        &self,
        context: &str,
        path: &str,
        body: Vec<u8>,
        etag: Option<&str>,
    ) -> Result<(), ServerError> {
        let route = self.file_route("file", context, path).await?;
        let mut request = self
            .request(reqwest::Method::PUT, &route)?
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(body);
        if let Some(etag) = etag {
            request = request.header(reqwest::header::IF_MATCH, etag);
        }
        let response = self.send_mutation(request, &route).await?;
        read_mutation_bytes(response, &route).await?;
        Ok(())
    }

    /// Save a ZIP archive of a directory of a named context to `dest`,
    /// leaving out the `/`-separated relative paths in `exclude` and
    /// everything under them. The server sends the archive as it builds it,
    /// so the read timeout applies to each read.
    pub async fn save_archive(
        &self,
        context: &str,
        path: &str,
        exclude: &[String],
        dest: &std::path::Path,
    ) -> Result<(), ServerError> {
        let route = self.file_route("archive", context, path).await?;
        let mut request = self
            .stream_request(reqwest::Method::GET, &route)?
            .header(reqwest::header::ACCEPT, "application/zip");
        if !exclude.is_empty() {
            let pairs: Vec<(&str, &str)> = exclude
                .iter()
                .map(|path| ("exclude", path.as_str()))
                .collect();
            request = request.query(&pairs);
        }
        let mut body = self.send_stream(request, None).await?;
        let expected = body.content_length();
        let mut output =
            std::fs::File::create(dest).map_err(|error| ServerError::local(dest, error))?;
        body.copy_to(|chunk| {
            std::io::Write::write_all(&mut output, chunk)
                .map_err(|error| ServerError::local(dest, error))
        })
        .await
        .and_then(|received| check_length(received, expected))
        .map_err(|error| match error {
            ServerError::Decode(message) => ServerError::Decode(format!(
                "could not download qslib-server directory {path:?}: {message}"
            )),
            error => error,
        })
    }

    /// Read the listed files of a named context with one archive request,
    /// and return their contents by the paths as given. Each path is
    /// `/`-separated and relative to the context; empty and `.` components
    /// are ignored. Paths that do not name a file on the server are left out.
    /// A server without archives of listed files gives `MissingRelation`.
    ///
    /// The whole archive is held in memory while its files are read from
    /// it, so the files should fit in memory twice over.
    pub async fn read_files(
        &self,
        context: &str,
        paths: &[String],
    ) -> Result<HashMap<String, Vec<u8>>, ServerError> {
        let mut requested: HashMap<String, Vec<&String>> = HashMap::new();
        let mut names = Vec::new();
        for path in paths {
            let name = normalize_relative(path);
            let entry = requested.entry(name.clone()).or_default();
            if entry.is_empty() {
                names.push(name);
            }
            entry.push(path);
        }
        let route = self
            .resolve("archive-files", &[("context", context)])
            .await?;
        let request = self
            .stream_request(reqwest::Method::POST, &route)?
            .header(reqwest::header::ACCEPT, "application/zip")
            .json(&serde_json::json!({ "paths": names }));
        let mut body = self.send_stream(request, None).await?;
        let expected = body.content_length();
        let mut data = Vec::new();
        let received = body
            .copy_to(|chunk| {
                data.extend_from_slice(chunk);
                Ok(())
            })
            .await?;
        check_length(received, expected)?;
        let members = archive_members(data).map_err(|message| {
            ServerError::Decode(format!("reading the file archive: {message}"))
        })?;
        let mut files = HashMap::with_capacity(paths.len());
        for (name, contents) in members {
            let Some(originals) = requested.get(&name) else {
                continue;
            };
            if let Some((last, others)) = originals.split_last() {
                for original in others {
                    files.insert((*original).clone(), contents.clone());
                }
                files.insert((*last).clone(), contents);
            }
        }
        Ok(files)
    }

    /// Read files of a named context, in the order given: with one archive
    /// request where the server offers it, and one by one when it does not,
    /// when it refuses the archive, or for files the archive does not hold,
    /// so that a missing file gives the error `get_file` gives.
    pub async fn get_files(
        &self,
        context: &str,
        paths: &[String],
    ) -> Result<Vec<Vec<u8>>, ServerError> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let mut archived = match self.read_files(context, paths).await {
            Ok(files) => files,
            Err(ServerError::MissingRelation { .. } | ServerError::Http { .. }) => HashMap::new(),
            Err(error) => return Err(error),
        };
        let mut contents = Vec::with_capacity(paths.len());
        for path in paths {
            contents.push(match archived.remove(path) {
                Some(data) => data,
                None => self.get_file(context, path, None).await?,
            });
        }
        Ok(contents)
    }

    /// List a directory of a named file context, matching `pattern` (a glob
    /// that may contain `/`), recursively if asked.
    pub async fn list_context_dir<T: DeserializeOwned>(
        &self,
        context: &str,
        path: &str,
        pattern: &str,
        recursive: bool,
    ) -> Result<Vec<T>, ServerError> {
        let path = self
            .resolve(
                "directory",
                &[("context", context), ("path", &encode_path(path))],
            )
            .await?;
        let request = self.get(&path)?.query(&[
            ("pattern", pattern),
            ("recursive", if recursive { "true" } else { "false" }),
        ]);
        let mut response: Value = self.read_json(request).await?;
        match response.get_mut("entries").map(Value::take) {
            Some(entries @ Value::Array(_)) => serde_json::from_value(entries).map_err(|error| {
                ServerError::Decode(format!("decoding directory entries: {error}"))
            }),
            _ => Err(ServerError::Decode(
                "qslib-server directory response omitted its entries list".to_string(),
            )),
        }
    }

    /// Map an absolute instrument path to a named context and a relative
    /// path, trying the server-reported roots (when capabilities are cached)
    /// before the static production table; the latter still resolves
    /// locator-derived production paths when the server's actual roots
    /// differ. Resolution is local and never contacts the server.
    pub fn absolute_context(&self, path: &str) -> Result<(String, String), ServerError> {
        let not_under_root = || ServerError::NotUnderRoot {
            abspath: path.to_string(),
        };
        let normalized = normalize_absolute_path(path).ok_or_else(not_under_root)?;
        let path = normalized.as_str();
        let roots: Vec<FileContextRoot> = self
            .lock_caches()
            .capabilities
            .as_ref()
            .and_then(|capabilities| capabilities.get("file_context_roots"))
            .and_then(|roots| roots.as_array())
            .map(|roots| {
                roots
                    .iter()
                    .filter_map(|entry| serde_json::from_value(entry.clone()).ok())
                    .collect()
            })
            .unwrap_or_default();
        roots
            .iter()
            .find_map(|entry| {
                let root = entry.root.trim_end_matches('/');
                if root.is_empty() || entry.context.is_empty() {
                    return None;
                }
                if path == root {
                    Some((entry.context.clone(), String::new()))
                } else {
                    path.strip_prefix(&format!("{root}/"))
                        .map(|relative| (entry.context.clone(), relative.to_string()))
                }
            })
            .or_else(|| {
                static_absolute_context(path)
                    .map(|(context, relative)| (context.to_string(), relative))
            })
            .ok_or_else(not_under_root)
    }

    /// Open a resumable event stream using an opaque SSE cursor.
    pub fn event_stream(&self, last_event_id: Option<String>) -> ServerEventStream {
        ServerEventStream {
            client: self.clone(),
            last_event_id,
            stream: None,
            bytes: Vec::new(),
        }
    }

    fn request(
        &self,
        method: reqwest::Method,
        path: &str,
    ) -> Result<reqwest::RequestBuilder, ServerError> {
        let request = self
            .client
            .request(method, self.url(path)?)
            .timeout(self.request_timeout);
        Ok(match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        })
    }

    /// A request whose body is read with `send_stream`, without a deadline
    /// for the whole request.
    fn stream_request(
        &self,
        method: reqwest::Method,
        path: &str,
    ) -> Result<reqwest::RequestBuilder, ServerError> {
        let request = self.client.request(method, self.url(path)?);
        Ok(match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        })
    }

    /// Send a read whose body is streamed. `timeout`, or else the client's
    /// read timeout, limits the wait for the response and for each read.
    async fn send_stream(
        &self,
        request: reqwest::RequestBuilder,
        timeout: Option<Duration>,
    ) -> Result<StreamBody, ServerError> {
        let read_timeout = timeout.unwrap_or(self.read_timeout);
        let response = tokio::time::timeout(read_timeout, self.send(request, false))
            .await
            .map_err(|_elapsed| ServerError::TimedOut {
                url: self.base_url.clone(),
                submitted: false,
                timeout: read_timeout,
            })??;
        Ok(StreamBody {
            response,
            read_timeout,
            url: self.base_url.clone(),
        })
    }

    /// Download a whole body. The read timeout limits each wait for the
    /// server, but not the transfer as a whole.
    async fn download(
        &self,
        path: &str,
        accept: &str,
    ) -> Result<(Vec<u8>, Option<String>), ServerError> {
        let request = self
            .stream_request(reqwest::Method::GET, path)?
            .header(reqwest::header::ACCEPT, accept);
        let mut body = self.send_stream(request, None).await?;
        let etag = header_string(&body.response, reqwest::header::ETAG);
        let expected = body.content_length();
        let mut data = Vec::new();
        let received = body
            .copy_to(|chunk| {
                data.extend_from_slice(chunk);
                Ok(())
            })
            .await?;
        check_length(received, expected)?;
        Ok((data, etag))
    }

    fn get(&self, path: &str) -> Result<reqwest::RequestBuilder, ServerError> {
        self.request(reqwest::Method::GET, path)
    }

    fn post(&self, path: &str) -> Result<reqwest::RequestBuilder, ServerError> {
        self.request(reqwest::Method::POST, path)
    }

    async fn get_rel<T: DeserializeOwned>(
        &self,
        rel: &str,
        params: &[(&str, &str)],
    ) -> Result<T, ServerError> {
        let path = self.resolve(rel, params).await?;
        self.read_json(self.get(&path)?).await
    }

    async fn put_rel(&self, rel: &str, value: Value) -> Result<(), ServerError> {
        let path = self.resolve(rel, &[]).await?;
        let state_query = self.resolve(STATUS_QUERY, &[]).await?;
        let request = self.request(reqwest::Method::PUT, &path)?.json(&value);
        let response = self.send_mutation(request, &state_query).await?;
        read_mutation_json::<Value>(response, &state_query).await?;
        Ok(())
    }

    /// Send a read and decode its JSON object response.
    async fn read_json<T: DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<T, ServerError> {
        let response = self.send(request, false).await?;
        let path = response.url().path().to_string();
        let bytes = self.read_bytes(response).await?;
        let value = if bytes.is_empty() {
            Value::Object(Default::default())
        } else {
            serde_json::from_slice::<Value>(&bytes).map_err(|_error| {
                ServerError::Decode(format!("qslib-server returned invalid JSON for {path}"))
            })?
        };
        if !value.is_object() {
            return Err(ServerError::Decode(format!(
                "qslib-server returned a non-object JSON response for {path}"
            )));
        }
        serde_json::from_value(value)
            .map_err(|error| ServerError::Decode(format!("decoding response for {path}: {error}")))
    }

    async fn read_bytes(&self, response: reqwest::Response) -> Result<Vec<u8>, ServerError> {
        response
            .bytes()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|error| ServerError::Decode(format!("reading the response failed: {error}")))
    }

    /// Submit a mutation that answers with an operation record, capturing
    /// the server-supplied poll target from the body's self link or the
    /// Location header.
    async fn send_operation(
        &self,
        request: reqwest::RequestBuilder,
        state_query: &str,
        idempotency_key: &str,
    ) -> Result<OperationRecord, ServerError> {
        let request = request.header("Idempotency-Key", idempotency_key);
        let result = async {
            let response = self.send_mutation(request, state_query).await?;
            let location = header_string(&response, reqwest::header::LOCATION);
            let value = read_mutation_json::<Value>(response, state_query).await?;
            let mut record = OperationRecord::from_value(value).ok_or_else(|| {
                ServerError::unknown(
                    state_query,
                    "qslib-server operation response omitted its id",
                )
            })?;
            record.poll_path = record
                .link_href("self")
                .and_then(|href| self.local_or_same_origin(&href))
                .or_else(|| location.and_then(|href| self.local_or_same_origin(&href)));
            Ok(record)
        }
        .await;
        result.map_err(|error: ServerError| error.with_idempotency_key(idempotency_key))
    }

    async fn send_mutation(
        &self,
        request: reqwest::RequestBuilder,
        state_query: &str,
    ) -> Result<reqwest::Response, ServerError> {
        match self.send(request, true).await {
            Err(
                error @ (ServerError::Unreachable {
                    submitted: true, ..
                }
                | ServerError::TimedOut {
                    submitted: true, ..
                }
                | ServerError::InvalidResponse { .. }),
            ) => Err(ServerError::unknown(
                state_query,
                format!("qslib-server mutation transport failed: {error}"),
            )),
            Err(ServerError::Http { message, info, .. })
                if !matches!(info.outcome.as_deref(), Some("not_started" | "applied")) =>
            {
                Err(ServerError::OutcomeUnknown {
                    state_query: state_query.to_string(),
                    message,
                    idempotency_key: None,
                    info,
                })
            }
            result => result,
        }
    }

    async fn send(
        &self,
        request: reqwest::RequestBuilder,
        mutation: bool,
    ) -> Result<reqwest::Response, ServerError> {
        let request = request
            .build()
            .map_err(|error| ServerError::Decode(format!("invalid request: {error}")))?;
        let limit = request.timeout().copied();
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|source| self.transport_error(source, mutation, limit))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let header_request_id = header_string(&response, "x-request-id");
        let body = response.bytes().await.unwrap_or_default();
        let parsed = serde_json::from_slice::<Value>(&body).ok();
        let default_message = || {
            let text = String::from_utf8_lossy(&body).trim().to_string();
            if text.is_empty() || parsed.is_some() {
                format!(
                    "HTTP Error {}: {}",
                    status.as_u16(),
                    status.canonical_reason().unwrap_or("server error")
                )
            } else {
                text
            }
        };
        let detail = parsed.as_ref().and_then(|parsed| parsed.get("error"));
        let request_id = parsed
            .as_ref()
            .and_then(|parsed| parsed.get("request_id"))
            .and_then(ValueExt::string)
            .or(header_request_id);
        let (message, mut info) = match detail {
            Some(Value::String(message)) => (message.clone(), ErrorInfo::default()),
            Some(detail @ Value::Object(_)) => (
                detail
                    .get("message")
                    .and_then(ValueExt::string)
                    .unwrap_or_else(default_message),
                ErrorInfo::from_operation_error(detail),
            ),
            _ => (default_message(), ErrorInfo::default()),
        };
        info.status = Some(status.as_u16());
        info.request_id = request_id;
        Err(ServerError::Http {
            status: status.as_u16(),
            message,
            info: Box::new(info),
        })
    }

    /// Classify a transport failure. A request that may have reached the
    /// server is `submitted`, unless the connection was never made. `limit`
    /// is the deadline the request had, if any.
    fn transport_error(
        &self,
        source: reqwest::Error,
        submitted: bool,
        limit: Option<Duration>,
    ) -> ServerError {
        let url = self.base_url.clone();
        if source.is_timeout() {
            let connecting = source.is_connect();
            return ServerError::TimedOut {
                url,
                submitted: submitted && !connecting,
                timeout: match limit {
                    Some(limit) if !connecting => limit,
                    Some(limit) => limit.min(self.connect_timeout),
                    None => self.connect_timeout,
                },
            };
        }
        if is_parse_error(&source) {
            return ServerError::InvalidResponse { url, source };
        }
        ServerError::Unreachable {
            url,
            submitted: submitted && !source.is_connect(),
            source,
        }
    }

    fn url(&self, path: &str) -> Result<reqwest::Url, ServerError> {
        reqwest::Url::parse(&format!("{}{}", self.base_url, path))
            .map_err(|error| ServerError::Decode(format!("invalid server URL: {error}")))
    }
}

/// Whether the response was not valid HTTP, rather than missing or cut short.
fn is_parse_error(error: &reqwest::Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = source {
        if let Some(hyper_error) = current.downcast_ref::<hyper::Error>() {
            return hyper_error.is_parse() || hyper_error.is_parse_status();
        }
        source = current.source();
    }
    false
}

/// A response whose body is read in chunks, each within `read_timeout`.
struct StreamBody {
    response: reqwest::Response,
    read_timeout: Duration,
    url: String,
}

impl StreamBody {
    fn content_length(&self) -> Option<u64> {
        header_string(&self.response, reqwest::header::CONTENT_LENGTH)
            .and_then(|length| length.parse().ok())
    }

    /// Pass each chunk to `write`, returning the number of bytes received.
    /// A wait longer than the read timeout is reported as `TimedOut`.
    async fn copy_to(
        &mut self,
        mut write: impl FnMut(&[u8]) -> Result<(), ServerError>,
    ) -> Result<u64, ServerError> {
        let mut received = 0u64;
        loop {
            let chunk = tokio::time::timeout(self.read_timeout, self.response.chunk())
                .await
                .map_err(|_elapsed| ServerError::TimedOut {
                    url: self.url.clone(),
                    submitted: false,
                    timeout: self.read_timeout,
                })?
                .map_err(|error| {
                    ServerError::Decode(format!("qslib-server response failed: {error}"))
                })?;
            let Some(chunk) = chunk else {
                return Ok(received);
            };
            received += chunk.len() as u64;
            write(&chunk)?;
        }
    }
}

/// A `/`-separated relative path without empty or `.` components, as
/// qslib-server names archive members.
fn normalize_relative(path: &str) -> String {
    path.split('/')
        .filter(|part| !part.is_empty() && *part != ".")
        .collect::<Vec<_>>()
        .join("/")
}

/// The files of a ZIP archive by member name.
fn archive_members(data: Vec<u8>) -> Result<HashMap<String, Vec<u8>>, String> {
    let mut archive =
        zip::ZipArchive::new(std::io::Cursor::new(data)).map_err(|error| error.to_string())?;
    let mut members = HashMap::with_capacity(archive.len());
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index).map_err(|error| error.to_string())?;
        if entry.is_dir() {
            continue;
        }
        let name = entry.name().map_err(|error| error.to_string())?.to_string();
        let mut contents = Vec::new();
        std::io::Read::read_to_end(&mut entry, &mut contents)
            .map_err(|error| format!("{name}: {error}"))?;
        if members.insert(name.clone(), contents).is_some() {
            return Err(format!("duplicate member {name:?}"));
        }
    }
    Ok(members)
}

fn check_length(received: u64, expected: Option<u64>) -> Result<(), ServerError> {
    match expected {
        Some(expected) if expected != received => Err(ServerError::Decode(format!(
            "short qslib-server response: received {received} bytes, expected {expected}"
        ))),
        _ => Ok(()),
    }
}

/// Size, ETag and modification time of a downloaded file.
#[derive(Debug, Clone, PartialEq)]
pub struct FileInfo {
    pub size: u64,
    pub etag: Option<String>,
    /// Seconds since the Unix epoch, from `Last-Modified`.
    pub mtime: Option<f64>,
}

/// The start and complete length from `bytes start-end/length`.
fn parse_content_range(value: Option<&str>) -> Result<(u64, Option<u64>), ServerError> {
    let invalid = || ServerError::Decode(format!("invalid qslib-server Content-Range: {value:?}"));
    let rest = value
        .map(str::trim)
        .and_then(|value| value.strip_prefix("bytes"))
        .filter(|rest| rest.starts_with(char::is_whitespace))
        .ok_or_else(invalid)?;
    let (range, length) = rest.trim_start().split_once('/').ok_or_else(invalid)?;
    let (start, end) = range.split_once('-').ok_or_else(invalid)?;
    let number = |text: &str| {
        (!text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| text.parse::<u64>().ok())
            .flatten()
    };
    let start = number(start).ok_or_else(invalid)?;
    number(end).ok_or_else(invalid)?;
    let length = match length {
        "*" => None,
        length => Some(number(length).ok_or_else(invalid)?),
    };
    Ok((start, length))
}

/// The length and ETag of partial data downloaded from `source`, or
/// `(0, None)` if there is none to continue from.
fn partial_state(
    part: &std::path::Path,
    info_file: &std::path::Path,
    source: &str,
) -> (u64, Option<String>) {
    let saved = std::fs::read(info_file)
        .ok()
        .and_then(|info| serde_json::from_slice::<Value>(&info).ok());
    let offset = std::fs::metadata(part).map(|meta| meta.len()).unwrap_or(0);
    match saved {
        Some(info) if offset > 0 && info.get("source").and_then(Value::as_str) == Some(source) => {
            match info.get("etag").and_then(ValueExt::string) {
                Some(etag) => (offset, Some(etag)),
                None => (0, None),
            }
        }
        _ => (0, None),
    }
}
fn header_string(
    response: &reqwest::Response,
    name: impl reqwest::header::AsHeaderName,
) -> Option<String> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

async fn read_mutation_bytes(
    response: reqwest::Response,
    state_query: &str,
) -> Result<Vec<u8>, ServerError> {
    response
        .bytes()
        .await
        .map(|bytes| bytes.to_vec())
        .map_err(|error| {
            ServerError::unknown(
                state_query,
                format!("qslib-server mutation response failed: {error}"),
            )
        })
}

/// Read a mutation's JSON object response; an empty body is an empty object.
async fn read_mutation_json<T: DeserializeOwned>(
    response: reqwest::Response,
    state_query: &str,
) -> Result<T, ServerError> {
    let bytes = read_mutation_bytes(response, state_query).await?;
    let value = if bytes.is_empty() {
        Value::Object(Default::default())
    } else {
        serde_json::from_slice::<Value>(&bytes).map_err(|_error| {
            ServerError::unknown(
                state_query,
                "qslib-server returned invalid JSON for a mutation",
            )
        })?
    };
    if !value.is_object() {
        return Err(ServerError::unknown(
            state_query,
            "qslib-server returned a non-object JSON mutation response",
        ));
    }
    serde_json::from_value(value).map_err(|error| {
        ServerError::unknown(
            state_query,
            format!("qslib-server mutation response could not be decoded: {error}"),
        )
    })
}

pub struct ServerEventStream {
    client: ServerClient,
    last_event_id: Option<String>,
    stream: Option<EventByteStream>,
    bytes: Vec<u8>,
}

impl ServerEventStream {
    /// Return the next event, reconnecting with the last cursor after the
    /// stream ends or fails while being read. Failures to connect are
    /// returned; calling `next` again retries them.
    pub async fn next(&mut self) -> Result<ServerEvent, ServerError> {
        loop {
            if let Some(event) = take_sse_event(&mut self.bytes)? {
                self.last_event_id = event.id.clone().or_else(|| self.last_event_id.clone());
                return Ok(event);
            }
            if self.stream.is_none() {
                let path = self.client.resolve("events", &[]).await?;
                let mut request = self
                    .client
                    .client
                    .get(self.client.url(&path)?)
                    .header(reqwest::header::ACCEPT, "text/event-stream");
                if let Some(token) = &self.client.token {
                    request = request.bearer_auth(token);
                }
                if let Some(id) = self.last_event_id.as_ref() {
                    request = request.header("Last-Event-ID", id);
                }
                let response =
                    match tokio::time::timeout(SSE_READ_TIMEOUT, self.client.send(request, false))
                        .await
                    {
                        Ok(response) => response?,
                        Err(_) => {
                            return Err(ServerError::TimedOut {
                                url: self.client.base_url.clone(),
                                submitted: false,
                                timeout: SSE_READ_TIMEOUT,
                            })
                        }
                    };
                self.stream = Some(Box::pin(response.bytes_stream()));
            }
            let stream = self.stream.as_mut().expect("stream initialized");
            match tokio::time::timeout(SSE_READ_TIMEOUT, stream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    self.bytes.extend_from_slice(&chunk);
                }
                Ok(Some(Err(_)) | None) | Err(_) => {
                    self.stream = None;
                    // Never join an unacknowledged partial event to a replay.
                    self.bytes.clear();
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        }
    }
}

fn take_sse_event(buffer: &mut Vec<u8>) -> Result<Option<ServerEvent>, ServerError> {
    let end = match sse_block_end(buffer) {
        Some(end) if end <= MAX_SSE_EVENT_BYTES => end,
        Some(_) => {
            return Err(ServerError::InvalidEvent(
                "qslib-server SSE event exceeds the 1 MiB limit".to_string(),
            ))
        }
        None if buffer.len() > MAX_SSE_EVENT_BYTES => {
            return Err(ServerError::InvalidEvent(
                "unterminated qslib-server SSE event exceeds the 1 MiB limit".to_string(),
            ))
        }
        None => return Ok(None),
    };
    let block = String::from_utf8(buffer.drain(..end).collect()).map_err(|_error| {
        ServerError::InvalidEvent("qslib-server SSE event is not valid UTF-8".to_string())
    })?;
    let lines = || block.split(['\r', '\n']).filter(|line| !line.is_empty());
    if lines().all(|line| line.starts_with(':')) {
        return Ok(None);
    }
    let mut id = None;
    let mut event = "message".to_string();
    let mut data: Option<String> = None;
    for line in lines() {
        if let Some(value) = line.strip_prefix("id:") {
            id = Some(value.trim().to_string());
        } else if let Some(value) = line.strip_prefix("event:") {
            event = value.trim().to_string();
        } else if let Some(value) = line.strip_prefix("data:") {
            let data = data.get_or_insert_with(String::new);
            if !data.is_empty() {
                data.push('\n');
            }
            data.push_str(value.trim_start());
        }
    }
    let data = match data {
        Some(data) => serde_json::from_str(&data).map_err(|_error| {
            ServerError::InvalidEvent("qslib-server SSE event contains invalid JSON".to_string())
        })?,
        None => Value::Null,
    };
    Ok(Some(ServerEvent { id, event, data }))
}

/// Find the end of an SSE block with CRLF, LF, or CR line endings.
fn sse_block_end(buffer: &[u8]) -> Option<usize> {
    let mut line_start = 0usize;
    let mut index = 0usize;
    while index < buffer.len() {
        let terminator_len = match buffer[index] {
            b'\n' => 1,
            b'\r' if buffer.get(index + 1) == Some(&b'\n') => 2,
            b'\r' => 1,
            _ => {
                index += 1;
                continue;
            }
        };
        if index == line_start {
            return Some(index + terminator_len);
        }
        index += terminator_len;
        line_start = index;
    }
    None
}

/// Normalise a path using InstrumentServer's filesystem rules: `/`, `\` and
/// `;` separate segments, empty and `.` segments are dropped, and `..` removes
/// the previous segment. A path that climbs above the root gives `None`.
fn normalize_absolute_path(path: &str) -> Option<String> {
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split(['/', '\\', ';']) {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            part => parts.push(part),
        }
    }
    Some(format!("/{}", parts.join("/")))
}

fn static_absolute_context(path: &str) -> Option<(&'static str, String)> {
    let roots = [
        ("/sdcard/private_run_complete", "private_run_complete"),
        ("/sdcard/public_run_complete", "public_run_complete"),
        ("/data/vendor/IS/calibrations", "calibrations"),
        ("/data/vendor/IS/experiments", "experiments"),
        ("/data/vendor/IS/templates", "templates"),
        ("/data/vendor/IS/runs", "runs"),
        ("/data/vendor/IS/logs", "logs"),
        ("/data/vendor/IS", "default"),
    ];
    roots.iter().find_map(|(root, context)| {
        if path == *root {
            Some((*context, String::new()))
        } else {
            path.strip_prefix(&format!("{root}/"))
                .map(|relative| (*context, relative.to_string()))
        }
    })
}

fn encode_path(value: &str) -> String {
    value
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(url_encode)
        .collect::<Vec<_>>()
        .join("/")
}

fn url_encode(value: &str) -> String {
    let mut output = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            output.push(byte as char);
        } else {
            output.push_str(&format!("%{byte:02X}"));
        }
    }
    output
}

trait ValueExt {
    fn string(&self) -> Option<String>;
}

impl ValueExt for Value {
    fn string(&self) -> Option<String> {
        self.as_str().map(str::to_string)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qslib_core::server_api::{
        CapabilitiesDto, HealthDto, ListEntryDto, RunStatusDto, RunningProtocolDto,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn sse_capability_extensions_default_false_for_older_servers() {
        let legacy: CapabilitiesDto = serde_json::from_value(serde_json::json!({
            "api_version": "v1",
            "resources": ["events"],
            "file_contexts": [],
            "max_access": "observer",
            "sse": true,
            "sse_cursor_format": "epoch-sequence",
            "raw_scpi": false,
            "scpi_tunnel": false,
            "file_writes": false,
            "controls": false
        }))
        .unwrap();
        assert!(!legacy.sse_event_context);
        assert!(!legacy.sse_initial_snapshot);

        let current: CapabilitiesDto = serde_json::from_value(serde_json::json!({
            "api_version": "v1",
            "max_access": "observer",
            "sse": true,
            "sse_event_context": true,
            "sse_initial_snapshot": true,
            "raw_scpi": false,
            "scpi_tunnel": false,
            "file_writes": false,
            "controls": false
        }))
        .unwrap();
        assert!(current.sse_event_context);
        assert!(current.sse_initial_snapshot);
    }

    #[test]
    fn archive_members_are_read_by_name() {
        let write = |names: &[&str]| {
            let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
            archive
                .add_directory("run/", zip::write::SimpleFileOptions::default())
                .unwrap();
            for (index, name) in names.iter().enumerate() {
                let method = if index % 2 == 0 {
                    zip::CompressionMethod::Stored
                } else {
                    zip::CompressionMethod::Deflated
                };
                archive
                    .start_file(
                        *name,
                        zip::write::SimpleFileOptions::default().compression_method(method),
                    )
                    .unwrap();
                std::io::Write::write_all(&mut archive, name.as_bytes()).unwrap();
            }
            archive.finish().unwrap().into_inner()
        };
        let members = archive_members(write(&["run/a.tiff", "run/b.txt"])).unwrap();
        assert_eq!(
            members,
            HashMap::from([
                ("run/a.tiff".to_string(), b"run/a.tiff".to_vec()),
                ("run/b.txt".to_string(), b"run/b.txt".to_vec()),
            ])
        );
        assert!(archive_members(b"not a zip".to_vec()).is_err());
    }

    /// An entry document advertising the relations these tests use, at the
    /// paths qslib-server gives them.
    fn entry_document() -> serde_json::Value {
        let links: serde_json::Map<String, serde_json::Value> = [
            ("health", "/health"),
            ("events", "/api/v1/events"),
            ("instrument-status", "/api/v1/instrument/status"),
            ("instrument-errors", "/api/v1/instrument/errors"),
            ("instrument-power", "/api/v1/instrument/power"),
            ("instrument-cover", "/api/v1/instrument/cover"),
            ("experiment", "/api/v1/experiments/{name}"),
            ("runs", "/api/v1/runs"),
            ("run", "/api/v1/runs/{name}"),
            ("run-protocol", "/api/v1/runs/{name}/protocol"),
            (
                "run-preflight",
                "/api/v1/runs/preflight{?experiment,overwrite}",
            ),
            ("current-run", "/api/v1/runs/current"),
            ("current-protocol", "/api/v1/runs/current/protocol"),
            ("operation", "/api/v1/operations/{id}"),
            ("file", "/api/v1/files/{context}/{+path}"),
            ("directory", "/api/v1/directories/{context}/{+path}"),
            ("scpi", "/api/v1/scpi"),
        ]
        .into_iter()
        .map(|(rel, href)| (format!("qs:{rel}"), serde_json::json!({"href": href})))
        .collect();
        serde_json::json!({"api_version": "v1", "_links": links})
    }

    async fn repeated_response_server(
        status: &'static str,
        response: serde_json::Value,
        count: usize,
    ) -> (ServerClient, tokio::task::JoinHandle<usize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let response = serde_json::to_vec(&response).unwrap();
        let task = tokio::spawn(async move {
            for _ in 0..count {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let read = socket.read(&mut buffer).await.unwrap();
                    assert!(read > 0, "client closed before completing HTTP request");
                    request.extend_from_slice(&buffer[..read]);
                }
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            response.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                socket.write_all(&response).await.unwrap();
            }
            count
        });
        (ServerClient::new("127.0.0.1", address.port(), None), task)
    }

    async fn response_sequence_server(
        responses: Vec<(&'static str, serde_json::Value)>,
    ) -> (ServerClient, tokio::task::JoinHandle<usize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let responses = responses
            .into_iter()
            .map(|(status, body)| (status, serde_json::to_vec(&body).unwrap()))
            .collect::<Vec<_>>();
        let count = responses.len();
        let task = tokio::spawn(async move {
            for (status, response) in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let read = socket.read(&mut buffer).await.unwrap();
                    assert!(read > 0, "client closed before completing HTTP request");
                    request.extend_from_slice(&buffer[..read]);
                }
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            response.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                socket.write_all(&response).await.unwrap();
            }
            count
        });
        (ServerClient::new("127.0.0.1", address.port(), None), task)
    }

    async fn truncated_response_server() -> (ServerClient, tokio::task::JoinHandle<Vec<u8>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let entry_error = serde_json::to_vec(&entry_document()).unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                let read = socket.read(&mut buffer).await.unwrap();
                assert!(read > 0, "client closed before completing HTTP request");
                request.extend_from_slice(&buffer[..read]);
            }
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        entry_error.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(&entry_error).await.unwrap();

            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            let (header_end, content_length) = loop {
                let read = socket.read(&mut buffer).await.unwrap();
                assert!(read > 0, "client closed before completing HTTP request");
                request.extend_from_slice(&buffer[..read]);
                if let Some(header_end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    break (header_end + 4, content_length);
                }
            };
            while request.len() < header_end + content_length {
                let read = socket.read(&mut buffer).await.unwrap();
                assert!(read > 0, "client closed before completing HTTP body");
                request.extend_from_slice(&buffer[..read]);
            }
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 128\r\nConnection: close\r\n\r\npartial",
                )
                .await
                .unwrap();
            request
        });
        (ServerClient::new("127.0.0.1", address.port(), None), task)
    }

    type CannedResponse = (&'static str, Vec<(&'static str, String)>, serde_json::Value);

    /// Serve a fixed sequence of responses, recording each raw request.
    async fn recording_sequence_server(
        responses: Vec<CannedResponse>,
    ) -> (ServerClient, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, headers, body) in responses {
                let body = serde_json::to_vec(&body).unwrap();
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 1024];
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let read = socket.read(&mut buffer).await.unwrap();
                    assert!(read > 0, "client closed before completing HTTP request");
                    request.extend_from_slice(&buffer[..read]);
                }
                let extra = headers
                    .iter()
                    .map(|(name, value)| format!("{name}: {value}\r\n"))
                    .collect::<String>();
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                socket.write_all(&body).await.unwrap();
                requests.push(request);
            }
            requests
        });
        (ServerClient::new("127.0.0.1", address.port(), None), task)
    }

    fn request_line(request: &[u8]) -> String {
        String::from_utf8_lossy(request)
            .lines()
            .next()
            .unwrap_or_default()
            .to_string()
    }

    fn status_body() -> serde_json::Value {
        serde_json::json!({
            "observed_at": "2026-01-01T00:00:00Z",
            "power_enabled": true,
            "block": {"enabled": false, "target_c": 25.0},
            "zone_count": 6,
            "drawer": "Closed",
            "cover": "Down",
            "lamp_status": "Off",
            "sample_temperatures_c": [],
            "block_temperatures_c": [],
            "cover_temperature_c": 25.0,
            "target_temperatures_c": {},
            "target_controlled": {},
            "led_temperature_c": 25.0,
            "indicator": {"color": null, "mode": "off"},
            "run": {
                "name": "-",
                "stage": -1,
                "stage_name": "-",
                "num_stages": -1,
                "cycle": -1,
                "num_cycles": -1,
                "step": -1,
                "point": -1,
                "state": "Idle"
            }
        })
    }

    fn request_body(request: &[u8]) -> &[u8] {
        let start = request
            .windows(4)
            .position(|part| part == b"\r\n\r\n")
            .unwrap()
            + 4;
        &request[start..]
    }

    #[test]
    fn template_expansion_supports_simple_reserved_and_query_expressions() {
        assert_eq!(
            expand_template("/api/v1/runs/{name}", &[("name", "demo run")]),
            Some("/api/v1/runs/demo%20run".to_string())
        );
        assert_eq!(
            expand_template(
                "/api/v1/runs/{name}/actions/{action}",
                &[("name", "demo"), ("action", "stop")]
            ),
            Some("/api/v1/runs/demo/actions/stop".to_string())
        );
        assert_eq!(
            expand_template(
                "/api/v1/files/{context}/{+path}",
                &[("context", "logs"), ("path", "run%20one/data.bin")]
            ),
            Some("/api/v1/files/logs/run%20one/data.bin".to_string())
        );
        assert_eq!(
            expand_template(
                "/api/v1/directories/{context}/{+path}",
                &[("context", "logs"), ("path", "")]
            ),
            Some("/api/v1/directories/logs".to_string())
        );
        assert_eq!(
            expand_template("/api/v1/runs/{name}", &[("other", "x")]),
            None
        );
        assert_eq!(
            expand_template("/api/v1/runs/preflight{?experiment,overwrite}", &[]),
            Some("/api/v1/runs/preflight".to_string())
        );
        assert_eq!(
            expand_template(
                "/api/v1/runs/preflight{?experiment,overwrite}",
                &[("overwrite", "true"), ("experiment", "a b")]
            ),
            Some("/api/v1/runs/preflight?experiment=a%20b&overwrite=true".to_string())
        );
        assert_eq!(expand_template("/api/v1/runs{?a}/x", &[("a", "1")]), None);
        assert_eq!(expand_template("/api/v1/runs{#a}", &[("a", "1")]), None);
        assert_eq!(
            expand_template("/api/v1/runs/{name:3}", &[("name", "x")]),
            None
        );
        assert_eq!(
            expand_template("/api/v1/runs", &[]),
            Some("/api/v1/runs".to_string())
        );
    }

    fn entry_document_with(links: serde_json::Value) -> serde_json::Value {
        serde_json::json!({"api_version": "v1", "_links": links})
    }

    type Route = fn(&str, &str, &[u8]) -> (&'static str, &'static str, Vec<u8>);

    /// A server that answers each request with `route(method, path, body)`
    /// and records `METHOD path body` for each one.
    async fn routed_server(route: Route) -> (ServerClient, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let requests = log.clone();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 4096];
                let head_end = loop {
                    if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                        break end + 4;
                    }
                    let read = socket.read(&mut buffer).await.unwrap();
                    if read == 0 {
                        break 0;
                    }
                    request.extend_from_slice(&buffer[..read]);
                };
                if head_end == 0 {
                    continue;
                }
                let head = String::from_utf8_lossy(&request[..head_end]).to_string();
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                while request.len() < head_end + length {
                    let read = socket.read(&mut buffer).await.unwrap();
                    request.extend_from_slice(&buffer[..read]);
                }
                let body = &request[head_end..head_end + length];
                let mut words = head.split_whitespace();
                let (method, path) = (words.next().unwrap(), words.next().unwrap());
                requests.lock().unwrap().push(
                    format!("{method} {path} {}", String::from_utf8_lossy(body))
                        .trim_end()
                        .to_string(),
                );
                let (status, content_type, reply) = route(method, path, body);
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            reply.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                socket.write_all(&reply).await.unwrap();
            }
        });
        (ServerClient::new("127.0.0.1", address.port(), None), log)
    }

    fn zip_of(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (name, contents) in files {
            archive
                .start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            std::io::Write::write_all(&mut archive, contents).unwrap();
        }
        archive.finish().unwrap().into_inner()
    }

    fn json_reply(value: serde_json::Value) -> (&'static str, &'static str, Vec<u8>) {
        (
            "200 OK",
            "application/json",
            serde_json::to_vec(&value).unwrap(),
        )
    }

    fn not_found() -> (&'static str, &'static str, Vec<u8>) {
        (
            "404 Not Found",
            "application/json",
            br#"{"error":{"code":"not_found","message":"file not found"}}"#.to_vec(),
        )
    }

    fn archive_route(
        method: &str,
        path: &str,
        _body: &[u8],
    ) -> (&'static str, &'static str, Vec<u8>) {
        match (method, path) {
            ("GET", "/api/v1") => json_reply(entry_document_with(serde_json::json!({
                "qs:file": {"href": "/api/v1/files/{context}/{+path}"},
                "qs:archive-files": {"href": "/api/v1/archives/{context}"},
            }))),
            ("POST", "/api/v1/archives/experiments") => (
                "200 OK",
                "application/zip",
                zip_of(&[("run/a.xml", b"a"), ("run/b.xml", b"b")]),
            ),
            ("GET", "/api/v1/files/experiments/run/c.xml") => {
                ("200 OK", "application/octet-stream", b"c".to_vec())
            }
            _ => not_found(),
        }
    }

    #[tokio::test]
    async fn listed_files_are_read_from_one_archive_by_the_paths_given() {
        let (client, requests) = routed_server(archive_route).await;
        let paths = ["run//a.xml", "./run/a.xml", "run/b.xml", "run/c.xml"].map(String::from);
        let files = client.read_files("experiments", &paths).await.unwrap();
        assert_eq!(
            files,
            HashMap::from([
                ("run//a.xml".to_string(), b"a".to_vec()),
                ("./run/a.xml".to_string(), b"a".to_vec()),
                ("run/b.xml".to_string(), b"b".to_vec()),
            ])
        );
        assert_eq!(
            requests.lock().unwrap().last().unwrap(),
            r#"POST /api/v1/archives/experiments {"paths":["run/a.xml","run/b.xml","run/c.xml"]}"#
        );

        requests.lock().unwrap().clear();
        let contents = client.get_files("experiments", &paths[2..]).await.unwrap();
        assert_eq!(contents, [b"b".to_vec(), b"c".to_vec()]);
        assert_eq!(
            *requests.lock().unwrap(),
            [
                r#"POST /api/v1/archives/experiments {"paths":["run/b.xml","run/c.xml"]}"#,
                "GET /api/v1/files/experiments/run/c.xml",
            ]
        );
        let missing = client
            .get_files("experiments", &["run/d.xml".to_string()])
            .await
            .unwrap_err();
        assert!(matches!(missing, ServerError::Http { status: 404, .. }));

        requests.lock().unwrap().clear();
        assert!(client
            .get_files("experiments", &[])
            .await
            .unwrap()
            .is_empty());
        assert!(requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn get_files_reads_one_by_one_without_or_after_a_refused_archive() {
        fn without_archives(
            method: &str,
            path: &str,
            _body: &[u8],
        ) -> (&'static str, &'static str, Vec<u8>) {
            match (method, path) {
                ("GET", "/api/v1") => json_reply(entry_document_with(serde_json::json!({
                    "qs:file": {"href": "/api/v1/files/{context}/{+path}"},
                }))),
                ("GET", "/api/v1/files/experiments/run/a.xml") => {
                    ("200 OK", "application/octet-stream", b"a".to_vec())
                }
                _ => not_found(),
            }
        }
        fn refused(method: &str, path: &str, body: &[u8]) -> (&'static str, &'static str, Vec<u8>) {
            match (method, path) {
                ("POST", "/api/v1/archives/experiments") => (
                    "503 Service Unavailable",
                    "application/json",
                    br#"{"error":{"code":"archive_busy","message":"busy","retryable":true}}"#
                        .to_vec(),
                ),
                ("GET", "/api/v1/files/experiments/run/a.xml") => {
                    ("200 OK", "application/octet-stream", b"a".to_vec())
                }
                _ => archive_route(method, path, body),
            }
        }
        for route in [without_archives as Route, refused as Route] {
            let (client, requests) = routed_server(route).await;
            let contents = client
                .get_files("experiments", &["run/a.xml".to_string()])
                .await
                .unwrap();
            assert_eq!(contents, [b"a".to_vec()]);
            assert_eq!(
                requests.lock().unwrap().last().unwrap(),
                "GET /api/v1/files/experiments/run/a.xml"
            );
        }
    }

    #[tokio::test]
    async fn requests_follow_the_advertised_links() {
        let (client, requests) = recording_sequence_server(vec![
            (
                "200 OK",
                Vec::new(),
                entry_document_with(serde_json::json!({
                    "qs:instrument-status": {"href": "/decoy/status"},
                    "qs:run-preflight": {"href": "/decoy/preflight{?experiment,overwrite}"},
                })),
            ),
            ("200 OK", Vec::new(), status_body()),
            ("200 OK", Vec::new(), serde_json::json!({})),
        ])
        .await;

        client.instrument_status::<Value>().await.unwrap();
        client.preflight_run("demo run", "false").await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(request_line(&requests[0]), "GET /api/v1 HTTP/1.1");
        assert_eq!(request_line(&requests[1]), "GET /decoy/status HTTP/1.1");
        assert_eq!(
            request_line(&requests[2]),
            "GET /decoy/preflight?experiment=demo%20run&overwrite=false HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn null_temperatures_are_read_as_nan_in_place() {
        let mut status = status_body();
        status["sample_temperatures_c"] = serde_json::json!([25.0, null, 26.0]);
        status["block_temperatures_c"] = serde_json::json!([null, 25.5]);
        status["cover_temperature_c"] = Value::Null;
        status["led_temperature_c"] = Value::Null;
        let (client, _requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            ("200 OK", Vec::new(), status),
        ])
        .await;

        let status = client
            .instrument_status::<qslib_core::server_api::InstrumentStatusDto>()
            .await
            .unwrap();
        let samples = &status.sample_temperatures_c;
        assert_eq!(samples.len(), 3);
        assert_eq!((samples[0], samples[2]), (25.0, 26.0));
        assert!(samples[1].is_nan());
        assert!(status.block_temperatures_c[0].is_nan());
        assert!(status.cover_temperature_c.is_nan());
        assert!(status.led_temperature_c.is_nan());
    }

    #[tokio::test]
    async fn an_unavailable_entry_document_is_reported_and_fetched_again() {
        let (client, requests) = recording_sequence_server(vec![
            (
                "503 Service Unavailable",
                Vec::new(),
                serde_json::json!({
                    "error": {"code": "unavailable", "message": "starting", "retryable": true}
                }),
            ),
            ("200 OK", Vec::new(), entry_document()),
            ("200 OK", Vec::new(), status_body()),
        ])
        .await;

        let error = client.instrument_status::<Value>().await.unwrap_err();
        assert!(
            matches!(error, ServerError::Http { status: 503, .. }),
            "{error:?}"
        );
        client.instrument_status::<Value>().await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(request_line(&requests[0]), "GET /api/v1 HTTP/1.1");
        assert_eq!(request_line(&requests[1]), "GET /api/v1 HTTP/1.1");
        assert_eq!(
            request_line(&requests[2]),
            "GET /api/v1/instrument/status HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn foreign_origin_links_are_refused() {
        let (client, _requests) = recording_sequence_server(vec![(
            "200 OK",
            Vec::new(),
            entry_document_with(serde_json::json!({
                "qs:instrument-status": {"href": "http://127.0.0.1:1/steal"},
                "qs:current-run": {"href": "//127.0.0.1:1/protocol-relative"},
            })),
        )])
        .await;

        for error in [
            client.instrument_status::<Value>().await.unwrap_err(),
            client.current_run::<Value>().await.unwrap_err(),
        ] {
            assert!(
                matches!(&error, ServerError::Decode(message) if message.contains("cannot use")),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn health_needs_no_entry_document() {
        let (client, requests) = recording_sequence_server(vec![(
            "200 OK",
            Vec::new(),
            serde_json::json!({"name": "qslib-server", "executable_sha256": "abc", "ready": true}),
        )])
        .await;
        let health: HealthDto = client.health().await.unwrap();
        assert!(health.ready);
        assert_eq!(health.executable_sha256, "abc");
        let requests = requests.await.unwrap();
        assert_eq!(request_line(&requests[0]), "GET /health HTTP/1.1");
    }

    #[test]
    fn same_origin_absolute_links_are_reduced_to_paths() {
        let client = ServerClient::new("127.0.0.1", 7500, None);
        assert_eq!(
            client.local_or_same_origin("http://127.0.0.1:7500/api/v1/instrument/status"),
            Some("/api/v1/instrument/status".to_string())
        );
        assert_eq!(client.local_or_same_origin("http://127.0.0.1:1/x"), None);
        assert_eq!(
            client.local_or_same_origin("http://example.org:7500/x"),
            None
        );
        assert_eq!(client.local_or_same_origin("//127.0.0.1:7500/x"), None);
        assert_eq!(
            client.local_or_same_origin("/api/v1/runs?location=working"),
            Some("/api/v1/runs?location=working".to_string())
        );
    }

    #[tokio::test]
    async fn discovery_invalidation_refetches_the_entry_document() {
        let (client, requests) = recording_sequence_server(vec![
            (
                "200 OK",
                Vec::new(),
                entry_document_with(serde_json::json!({
                    "qs:instrument-status": {"href": "/first/status"},
                })),
            ),
            ("200 OK", Vec::new(), status_body()),
            (
                "200 OK",
                Vec::new(),
                entry_document_with(serde_json::json!({
                    "qs:instrument-status": {"href": "/second/status"},
                })),
            ),
            ("200 OK", Vec::new(), status_body()),
        ])
        .await;

        client.instrument_status::<Value>().await.unwrap();
        client.invalidate_discovery();
        client.instrument_status::<Value>().await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(request_line(&requests[1]), "GET /first/status HTTP/1.1");
        assert_eq!(request_line(&requests[2]), "GET /api/v1 HTTP/1.1");
        assert_eq!(request_line(&requests[3]), "GET /second/status HTTP/1.1");
    }

    #[tokio::test]
    async fn unknown_relations_report_the_missing_feature() {
        let (client, _requests) = recording_sequence_server(vec![(
            "200 OK",
            Vec::new(),
            entry_document_with(serde_json::json!({})),
        )])
        .await;
        let error = client.resolve("future-feature", &[]).await.unwrap_err();
        assert!(matches!(
            error,
            ServerError::MissingRelation { ref rel } if rel == "future-feature"
        ));
    }

    #[tokio::test]
    async fn cached_context_roots_precede_the_static_table() {
        let (client, _requests) = recording_sequence_server(vec![(
            "200 OK",
            Vec::new(),
            serde_json::json!({
                "api_version": "v1",
                "resources": ["files"],
                "file_contexts": ["default", "experiments"],
                "file_context_roots": [
                    {"root": "/custom/root/experiments", "context": "experiments"},
                    {"root": "/custom/root", "context": "default"}
                ],
                "max_access": "controller",
                "sse": true,
                "raw_scpi": false,
                "scpi_tunnel": false,
                "file_writes": true,
                "controls": true
            }),
        )])
        .await;

        assert_eq!(
            client.absolute_context("/data/vendor/IS/logs/x.log").ok(),
            Some(("logs".to_string(), "x.log".to_string()))
        );
        client.capabilities::<Value>().await.unwrap();
        assert_eq!(
            client
                .absolute_context("/custom/root/experiments/run one/a.xml")
                .ok(),
            Some(("experiments".to_string(), "run one/a.xml".to_string()))
        );
        assert_eq!(
            client.absolute_context("/custom/root/logs/x.log").ok(),
            Some(("default".to_string(), "logs/x.log".to_string()))
        );
        assert_eq!(
            client.absolute_context("/data/vendor/IS/logs/x.log").ok(),
            Some(("logs".to_string(), "x.log".to_string()))
        );
        assert_eq!(client.absolute_context("/etc/passwd").ok(), None);
    }

    #[test]
    fn absolute_paths_map_to_named_contexts() {
        assert_eq!(
            static_absolute_context("/data/vendor/IS/experiments/run/a.xml"),
            Some(("experiments", "run/a.xml".to_string()))
        );
        assert_eq!(
            static_absolute_context("/sdcard/public_run_complete/a.eds"),
            Some(("public_run_complete", "a.eds".to_string()))
        );
        assert!(static_absolute_context("/etc/passwd").is_none());
    }

    #[test]
    fn absolute_paths_are_normalised_before_mapping() {
        let client = ServerClient::new("127.0.0.1", 1, None);
        assert_eq!(
            client
                .absolute_context("//data/vendor/IS/./experiments//run/../a.xml")
                .ok(),
            Some(("experiments".to_string(), "a.xml".to_string()))
        );
        assert_eq!(
            client
                .absolute_context("\\data\\vendor\\IS\\logs;x.log")
                .ok(),
            Some(("logs".to_string(), "x.log".to_string()))
        );
        assert_eq!(
            client.absolute_context("/data/vendor/IS/experiments/").ok(),
            Some(("experiments".to_string(), String::new()))
        );
        assert_eq!(
            client
                .absolute_context("/data/vendor/IS/experiments/../../IS2/x")
                .ok(),
            None
        );
        assert_eq!(client.absolute_context("/../data/vendor/IS/x").ok(), None);
    }

    #[test]
    fn parses_sse_event() {
        let mut bytes = b"id: 4\nevent: run\ndata: {\"state\":\"running\"}\n\n".to_vec();
        let event = take_sse_event(&mut bytes).unwrap().unwrap();
        assert_eq!(event.id.as_deref(), Some("4"));
        assert_eq!(event.event, "run");
    }

    #[test]
    fn parses_opaque_sse_cursor_and_waits_for_complete_event() {
        let mut bytes =
            b"id: 4db8d4e9-87a7-4ce7-8f5f-f6718c3887e1:42\nevent: run\ndata: {\"state\"".to_vec();
        assert!(take_sse_event(&mut bytes).unwrap().is_none());
        bytes.extend_from_slice(b":\"running\"}\n\n");
        let event = take_sse_event(&mut bytes).unwrap().unwrap();
        assert_eq!(
            event.id.as_deref(),
            Some("4db8d4e9-87a7-4ce7-8f5f-f6718c3887e1:42")
        );
    }

    #[test]
    fn parses_crlf_sse_event() {
        let mut bytes =
            b"id: epoch:7\r\nevent: status\r\ndata: {\"ready\":true}\r\n\r\nremaining".to_vec();
        let event = take_sse_event(&mut bytes).unwrap().unwrap();
        assert_eq!(event.id.as_deref(), Some("epoch:7"));
        assert_eq!(event.event, "status");
        assert_eq!(event.data["ready"], true);
        assert_eq!(bytes, b"remaining");
    }

    #[test]
    fn parses_mixed_and_cr_only_sse_line_endings() {
        let mut mixed =
            b"id: epoch:8\nevent: status\r\ndata: {\"ready\":true}\n\r\nremaining".to_vec();
        let event = take_sse_event(&mut mixed).unwrap().unwrap();
        assert_eq!(event.id.as_deref(), Some("epoch:8"));
        assert_eq!(event.data["ready"], true);
        assert_eq!(mixed, b"remaining");

        let mut cr_only = b"id: epoch:9\revent: status\rdata: {\"ready\":false}\r\r".to_vec();
        let event = take_sse_event(&mut cr_only).unwrap().unwrap();
        assert_eq!(event.id.as_deref(), Some("epoch:9"));
        assert_eq!(event.data["ready"], false);
    }

    #[test]
    fn rejects_oversized_sse_events() {
        let mut unterminated = vec![b'x'; MAX_SSE_EVENT_BYTES + 1];
        assert!(matches!(
            take_sse_event(&mut unterminated),
            Err(ServerError::InvalidEvent(message)) if message.contains("unterminated")
        ));

        let mut terminated = b"data: ".to_vec();
        terminated.resize(MAX_SSE_EVENT_BYTES + 1, b'x');
        terminated.extend_from_slice(b"\n\n");
        assert!(matches!(
            take_sse_event(&mut terminated),
            Err(ServerError::InvalidEvent(message)) if message.contains("exceeds")
        ));
    }

    #[tokio::test]
    async fn sse_body_is_not_subject_to_the_request_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let entry_error = serde_json::to_vec(&entry_document()).unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                let count = socket.read(&mut buffer).await.unwrap();
                assert!(count > 0);
                request.extend_from_slice(&buffer[..count]);
            }
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        entry_error.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(&entry_error).await.unwrap();

            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                let count = socket.read(&mut buffer).await.unwrap();
                assert!(count > 0);
                request.extend_from_slice(&buffer[..count]);
            }
            assert!(request.starts_with(b"GET /api/v1/events HTTP/1.1\r\n"));
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            socket
                .write_all(b"id: epoch:1\nevent: status\ndata: {\"ready\":true}\n\n")
                .await
                .unwrap();
        });
        let client = ServerClient::with_timeout(
            "127.0.0.1",
            address.port(),
            None,
            Duration::from_millis(20),
        );
        let mut stream = client.event_stream(None);

        let event = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(event.id.as_deref(), Some("epoch:1"));
        assert_eq!(event.event, "status");
        assert_eq!(event.data["ready"], true);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn directory_response_uses_entries_contract() {
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            (
                "200 OK",
                Vec::new(),
                serde_json::json!({
                    "entries": [
                        {
                            "path": "run/messages.log",
                            "type": "file",
                            "size": 42,
                            "mtime": 1.0,
                            "atime": 2.0,
                            "ctime": 3.0,
                            "attributes": {}
                        }
                    ]
                }),
            ),
            ("200 OK", Vec::new(), serde_json::json!({"files": []})),
        ])
        .await;
        let entries = client
            .list_context_dir::<ListEntryDto>("experiments", "run one", "*.log", true)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "run/messages.log");
        assert_eq!(entries[0].kind, "file");
        assert_eq!(entries[0].size, 42);
        assert_eq!(entries[0].mtime, 1.0);
        assert_eq!(entries[0].atime, 2.0);
        assert_eq!(entries[0].ctime, 3.0);
        assert!(entries[0].attributes.is_empty());
        let missing = client
            .list_context_dir::<ListEntryDto>("experiments", "", "*", false)
            .await
            .unwrap_err();
        assert!(matches!(missing, ServerError::Decode(message) if message.contains("entries")));
        let requests = requests.await.unwrap();
        assert_eq!(
            request_line(&requests[1]),
            "GET /api/v1/directories/experiments/run%20one?pattern=*.log&recursive=true HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn capability_authorization_failures_are_never_negative_cached() {
        for (status, expected) in [("401 Unauthorized", 401), ("403 Forbidden", 403)] {
            let (client, requests) = repeated_response_server(
                status,
                serde_json::json!({
                    "error": {
                        "code": "unauthorized",
                        "message": "credentials rejected",
                        "retryable": false,
                        "outcome": "not_started"
                    }
                }),
                2,
            )
            .await;

            for _ in 0..2 {
                let error = client.capabilities::<Value>().await.unwrap_err();
                assert!(matches!(
                    error,
                    ServerError::Http { status, .. } if status == expected
                ));
                assert!(client.lock_caches().capabilities_retry_at.is_none());
            }
            assert_eq!(requests.await.unwrap(), 2);
        }
    }

    #[tokio::test]
    async fn running_protocol_uses_current_protocol_resource() {
        let expected = RunningProtocolDto {
            name: "active".to_string(),
            sample_volume: 35.0,
            run_mode: "standard".to_string(),
            scpi: "PROT active <multiline.protocol></multiline.protocol>".to_string(),
        };
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            (
                "200 OK",
                Vec::new(),
                serde_json::json!({
                    "name": expected.name.clone(),
                    "sample_volume": expected.sample_volume,
                    "run_mode": expected.run_mode.clone(),
                    "scpi": expected.scpi.clone(),
                }),
            ),
        ])
        .await;

        assert_eq!(
            client
                .running_protocol::<RunningProtocolDto>()
                .await
                .unwrap(),
            expected
        );
        let requests = requests.await.unwrap();
        assert_eq!(
            request_line(&requests[1]),
            "GET /api/v1/runs/current/protocol HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn replace_protocol_sends_exact_documents_as_json() {
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            ("200 OK", Vec::new(), serde_json::json!({"name": "active"})),
        ])
        .await;
        let scpi = "PROT -volume=12 exact <multiline.protocol></multiline.protocol>";
        let display = "<TCProtocol><ProtocolName>display</ProtocolName></TCProtocol>";
        let qsl = "<QSTCProtocol><QSLibProtocolCommand>exact</QSLibProtocolCommand></QSTCProtocol>";

        client
            .replace_protocol::<Value>("active run", scpi, display, qsl)
            .await
            .unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(
            request_line(&requests[1]),
            "PUT /api/v1/runs/active%20run/protocol HTTP/1.1"
        );
        let body: serde_json::Value = serde_json::from_slice(request_body(&requests[1])).unwrap();
        assert_eq!(body["scpi"], scpi);
        assert_eq!(body["tcprotocol_xml"], display);
        assert_eq!(body["qsl_tcprotocol_xml"], qsl);
    }

    #[tokio::test]
    async fn set_cover_sends_ensure_drawer() {
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            ("200 OK", Vec::new(), serde_json::json!({})),
        ])
        .await;
        client.set_cover("down", true, true).await.unwrap();
        let requests = requests.await.unwrap();
        assert_eq!(
            request_line(&requests[1]),
            "PUT /api/v1/instrument/cover HTTP/1.1"
        );
        let body: serde_json::Value = serde_json::from_slice(request_body(&requests[1])).unwrap();
        assert_eq!(
            body,
            serde_json::json!({"position": "down", "verify": true, "ensure_drawer": true})
        );
    }

    #[tokio::test]
    async fn mutation_errors_without_a_terminal_outcome_are_unknown() {
        let failure = |outcome: Option<&str>| {
            let mut error = serde_json::json!({"code": "internal", "message": "failed"});
            if let Some(outcome) = outcome {
                error["outcome"] = outcome.into();
            }
            (
                "500 Internal Server Error",
                Vec::new(),
                serde_json::json!({"error": error}),
            )
        };
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            failure(None),
            failure(Some("payload_truncated")),
            failure(Some("not_started")),
            failure(Some("applied")),
            (
                "502 Bad Gateway",
                Vec::new(),
                serde_json::json!("bad gateway"),
            ),
        ])
        .await;
        for expected_unknown in [true, true, false, false, true] {
            let error = client.set_power(true).await.unwrap_err();
            assert_eq!(
                matches!(error, ServerError::OutcomeUnknown { .. }),
                expected_unknown,
                "{error:?}"
            );
        }
        requests.await.unwrap();
    }

    #[tokio::test]
    async fn mutation_http_unknown_outcome_requires_state_reconciliation() {
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            (
                "503 Service Unavailable",
                Vec::new(),
                serde_json::json!({
                    "error": {
                        "code": "operation_failed",
                        "message": "command may have completed",
                        "retryable": false,
                        "outcome": "unknown"
                    }
                }),
            ),
        ])
        .await;

        let error = client
            .replace_protocol::<Value>(
                "active",
                "PROT active <protocol/>",
                "<TCProtocol/>",
                "<QSTCProtocol/>",
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ServerError::OutcomeUnknown { ref state_query, .. }
                if state_query == "/api/v1/runs/current/protocol"
        ));
        requests.await.unwrap();
    }

    #[tokio::test]
    async fn raw_scpi_truncated_success_body_has_unknown_outcome() {
        let (client, request) = truncated_response_server().await;
        let error = client.raw_scpi("POW?", None, None).await.unwrap_err();
        assert!(matches!(
            error,
            ServerError::OutcomeUnknown { ref state_query, .. }
                if state_query == "/api/v1/instrument/status"
        ));
        request.await.unwrap();
    }

    #[tokio::test]
    async fn operation_poll_retries_transient_responses() {
        let id = "00000000-0000-0000-0000-000000000001";
        let (client, requests) = response_sequence_server(vec![
            ("200 OK", entry_document()),
            (
                "503 Service Unavailable",
                serde_json::json!({
                    "error": {
                        "code": "unavailable",
                        "message": "temporarily unavailable",
                        "retryable": true,
                        "outcome": "not_started"
                    }
                }),
            ),
            (
                "200 OK",
                serde_json::json!({
                    "id": id,
                    "kind": "run_start",
                    "state": "succeeded",
                    "result": {},
                    "error": null,
                    "outcome": "succeeded"
                }),
            ),
        ])
        .await;

        let operation = client
            .wait_operation(id, None, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(operation.state, "succeeded");
        assert_eq!(requests.await.unwrap(), 3);
    }

    fn queued_operation(id: &str, links: serde_json::Value) -> serde_json::Value {
        let mut record = serde_json::json!({
            "id": id,
            "kind": "run_start",
            "state": "queued",
            "result": null,
            "error": null,
            "outcome": "not_started"
        });
        if !links.is_null() {
            record["_links"] = links;
        }
        record
    }

    fn succeeded_operation(id: &str) -> serde_json::Value {
        serde_json::json!({
            "id": id,
            "kind": "run_start",
            "state": "succeeded",
            "result": {},
            "error": null,
            "outcome": "succeeded"
        })
    }

    fn start_request() -> StartRunRequest {
        StartRunRequest {
            experiment: "demo".to_string(),
            package_etag: "\"etag\"".to_string(),
            overwrite: "false".to_string(),
            require_exclusive: false,
            require_drawer_check: true,
        }
    }

    #[tokio::test]
    async fn accepted_operations_prefer_the_self_link_poll_target() {
        let id = "00000000-0000-0000-0000-000000000002";
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            (
                "202 Accepted",
                vec![("Location", "/location/ignored".to_string())],
                queued_operation(
                    id,
                    serde_json::json!({"self": {"href": "/decoy/operations/2"}}),
                ),
            ),
            ("200 OK", Vec::new(), succeeded_operation(id)),
        ])
        .await;

        let record = client
            .start_run(&start_request(), "key", None)
            .await
            .unwrap();
        let operation = client
            .wait_operation_record(&record, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(operation.state, "succeeded");
        let requests = requests.await.unwrap();
        assert_eq!(request_line(&requests[1]), "POST /api/v1/runs HTTP/1.1");
        assert_eq!(
            request_line(&requests[2]),
            "GET /decoy/operations/2 HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn accepted_operations_use_location_when_the_self_link_is_unusable() {
        let id = "00000000-0000-0000-0000-000000000003";
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            (
                "202 Accepted",
                vec![("Location", "/location/operations/3".to_string())],
                queued_operation(
                    id,
                    serde_json::json!({"self": {"href": "http://127.0.0.1:1/steal"}}),
                ),
            ),
            ("200 OK", Vec::new(), succeeded_operation(id)),
        ])
        .await;

        let record = client
            .start_run(&start_request(), "key", None)
            .await
            .unwrap();
        let operation = client
            .wait_operation_record(&record, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(operation.state, "succeeded");
        let requests = requests.await.unwrap();
        assert_eq!(
            request_line(&requests[2]),
            "GET /location/operations/3 HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn accepted_operations_without_poll_hints_resolve_the_operation_relation() {
        let id = "00000000-0000-0000-0000-000000000004";
        let (client, requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            (
                "202 Accepted",
                Vec::new(),
                queued_operation(id, serde_json::Value::Null),
            ),
            ("200 OK", Vec::new(), succeeded_operation(id)),
        ])
        .await;

        let record = client
            .start_run(&start_request(), "key", None)
            .await
            .unwrap();
        let operation = client
            .wait_operation_record(&record, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(operation.state, "succeeded");
        let requests = requests.await.unwrap();
        assert_eq!(
            request_line(&requests[2]),
            format!("GET /api/v1/operations/{id} HTTP/1.1")
        );
    }

    #[tokio::test]
    async fn operations_that_do_not_succeed_are_errors() {
        let (client, requests) = response_sequence_server(vec![
            ("200 OK", entry_document()),
            (
                "200 OK",
                serde_json::json!({
                    "id": "one",
                    "state": "failed",
                    "error": {
                        "status": 409,
                        "code": "working_exists",
                        "message": "already there",
                        "details": {"name": "run"}
                    },
                    "outcome": "not_started"
                }),
            ),
            (
                "200 OK",
                serde_json::json!({
                    "id": "two",
                    "state": "unknown",
                    "error": {"code": "deadline_exceeded", "message": "uncertain"}
                }),
            ),
            (
                "404 Not Found",
                serde_json::json!({"error": {"code": "not_found", "message": "gone"}}),
            ),
        ])
        .await;

        let failed = client
            .wait_operation("one", None, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &failed,
                ServerError::OperationFailed { message, info }
                    if message == "already there"
                        && info.status == Some(409)
                        && info.code.as_deref() == Some("working_exists")
                        && info.outcome.as_deref() == Some("not_started")
                        && info.details == Some(serde_json::json!({"name": "run"}))
            ),
            "{failed:?}"
        );
        let unknown = client
            .wait_operation("two", None, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &unknown,
                ServerError::OutcomeUnknown { state_query, info, .. }
                    if state_query == "/api/v1/operations/two"
                        && info.code.as_deref() == Some("deadline_exceeded")
            ),
            "{unknown:?}"
        );
        let gone = client
            .wait_operation("three", None, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &gone,
                ServerError::OutcomeUnknown { info, .. } if info.status == Some(404)
            ),
            "{gone:?}"
        );
        assert_eq!(requests.await.unwrap(), 4);
    }

    #[tokio::test]
    async fn operation_responses_without_an_id_keep_the_idempotency_key() {
        let (client, _requests) = recording_sequence_server(vec![
            ("200 OK", Vec::new(), entry_document()),
            ("202 Accepted", Vec::new(), serde_json::json!({})),
        ])
        .await;
        let error = client
            .start_run(&start_request(), "caller-key", None)
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                ServerError::OutcomeUnknown { state_query, idempotency_key: Some(key), .. }
                    if state_query == "/api/v1/runs/current" && key == "caller-key"
            ),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn only_unreachable_servers_are_not_probed_again() {
        let (client, requests) = repeated_response_server(
            "500 Internal Server Error",
            serde_json::json!({"error": {"code": "internal", "message": "failed"}}),
            2,
        )
        .await;
        for _ in 0..2 {
            assert!(matches!(
                client.capabilities::<Value>().await,
                Err(ServerError::Http { status: 500, .. })
            ));
        }
        assert_eq!(requests.await.unwrap(), 2);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let client = ServerClient::new("127.0.0.1", port, None);
        assert!(matches!(
            client.capabilities::<Value>().await,
            Err(ServerError::Unreachable {
                submitted: false,
                ..
            })
        ));
        assert!(matches!(
            client.capabilities::<Value>().await,
            Err(ServerError::ProbeSuppressed)
        ));
    }

    #[tokio::test]
    async fn operation_poll_honors_its_own_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let client = ServerClient::new("127.0.0.1", address.port(), None);

        let error = client
            .wait_operation(
                "pending",
                Some("/api/v1/operations/pending"),
                Duration::from_millis(25),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, ServerError::OutcomeUnknown { .. }));
        server.abort();
    }

    /// Answer one connection with `reply` after reading its request.
    async fn raw_reply_server(reply: &'static [u8]) -> ServerClient {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                let read = socket.read(&mut buffer).await.unwrap();
                if read == 0 {
                    return;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            socket.write_all(reply).await.unwrap();
        });
        ServerClient::new("127.0.0.1", port, None)
    }

    #[tokio::test]
    async fn replies_that_are_not_http_are_told_apart_from_closed_connections() {
        let client = raw_reply_server(b"SPAM 200 NOT HTTP\r\n\r\n").await;
        let error = client.capabilities::<Value>().await.unwrap_err();
        assert!(
            matches!(error, ServerError::InvalidResponse { .. }),
            "a hyper version unlike reqwest's would make this Unreachable: {error:?}"
        );

        let client = raw_reply_server(b"").await;
        let error = client.capabilities::<Value>().await.unwrap_err();
        assert!(
            matches!(error, ServerError::Unreachable { .. }),
            "{error:?}"
        );
    }

    #[test]
    fn content_ranges_are_parsed_strictly() {
        assert_eq!(
            parse_content_range(Some("bytes 10-19/100")).unwrap(),
            (10, Some(100))
        );
        assert_eq!(
            parse_content_range(Some(" bytes 0-0/* ")).unwrap(),
            (0, None)
        );
        for invalid in [
            None,
            Some("bytes=0-1/2"),
            Some("bytes 1-/2"),
            Some("items 0-1/2"),
        ] {
            assert!(parse_content_range(invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn partial_downloads_continue_only_from_the_same_source() {
        let directory = tempfile::tempdir().unwrap();
        let part = directory.path().join(".x.part");
        let info = directory.path().join(".x.part.json");
        assert_eq!(partial_state(&part, &info, "http://a/x"), (0, None));
        std::fs::write(&part, b"abc").unwrap();
        std::fs::write(&info, r#"{"source": "http://a/x", "etag": "\"e\""}"#).unwrap();
        assert_eq!(
            partial_state(&part, &info, "http://a/x"),
            (3, Some("\"e\"".to_string()))
        );
        assert_eq!(partial_state(&part, &info, "http://a/y"), (0, None));
        std::fs::write(&part, b"").unwrap();
        assert_eq!(partial_state(&part, &info, "http://a/x"), (0, None));
    }

    #[test]
    fn run_status_remaining_time_is_additive() {
        let base = serde_json::json!({
            "name": "test",
            "stage": 1,
            "stage_name": "1",
            "num_stages": 2,
            "cycle": 3,
            "num_cycles": 40,
            "step": 2,
            "point": 0,
            "state": "running"
        });
        let without: RunStatusDto = serde_json::from_value(base.clone()).unwrap();
        assert_eq!(without.remaining_time_s, None);

        let mut with = base;
        with["remaining_time_s"] = serde_json::json!(3723);
        let with: RunStatusDto = serde_json::from_value(with).unwrap();
        assert_eq!(with.remaining_time_s, Some(3723));
    }
}
