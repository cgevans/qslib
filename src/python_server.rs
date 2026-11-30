//! Python binding of the qslib-server client, wrapped by `qslib.server`.

use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyDict, PyList};
use pyo3::IntoPyObjectExt;
use serde_json::Value;
use tokio::runtime::Runtime;

use crate::python::block_on_with_signals;
use crate::server_api::StartRunRequest;
use crate::server_client::{
    ErrorInfo, OperationRecord, ServerClient, ServerError, ServerEventStream,
};

fn runtime() -> PyResult<&'static Runtime> {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("qslib-server-client")
        .enable_all()
        .build()?;
    Ok(RUNTIME.get_or_init(|| runtime))
}

/// Run a client call with the GIL released, converting its error to the
/// matching `qslib.server` exception.
fn run<F, T>(py: Python<'_>, future: F) -> PyResult<T>
where
    F: Future<Output = Result<T, ServerError>> + Send,
    T: Send,
{
    block_on_with_signals(py, runtime()?, future)?.map_err(|error| server_error(py, error))
}

fn seconds(value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value)
        .map_err(|_error| PyValueError::new_err(format!("invalid timeout: {value}")))
}

/// Build the `qslib.server` exception for a client error.
fn server_error(py: Python<'_>, error: ServerError) -> PyErr {
    match build_server_error(py, &error) {
        Ok(error) => error,
        Err(error) => error,
    }
}

fn build_server_error(py: Python<'_>, error: &ServerError) -> PyResult<PyErr> {
    let module = py.import("qslib.server")?;
    let kwargs = PyDict::new(py);
    let set_info = |info: &ErrorInfo, with_outcome: bool| -> PyResult<()> {
        kwargs.set_item("status", info.status)?;
        kwargs.set_item("code", info.code.as_deref())?;
        kwargs.set_item("retryable", info.retryable)?;
        if with_outcome {
            kwargs.set_item("outcome", info.outcome.as_deref())?;
        }
        kwargs.set_item("request_id", info.request_id.as_deref())?;
        kwargs.set_item(
            "details",
            info.details.as_ref().map(|d| to_py(py, d)).transpose()?,
        )?;
        Ok(())
    };
    let (class, args): (&str, Vec<String>) = match error {
        ServerError::Unreachable { .. }
        | ServerError::TimedOut { .. }
        | ServerError::ProbeSuppressed => {
            kwargs.set_item("retryable", true)?;
            kwargs.set_item("outcome", "not_started")?;
            ("ServerUnavailable", vec![error.to_string()])
        }
        ServerError::Http { message, info, .. }
        | ServerError::OperationFailed { message, info } => {
            set_info(info, true)?;
            ("ServerError", vec![message.clone()])
        }
        ServerError::OutcomeUnknown {
            state_query,
            message,
            idempotency_key,
            info,
        } => {
            set_info(info, false)?;
            kwargs.set_item("idempotency_key", idempotency_key.as_deref())?;
            (
                "ServerOutcomeUnknown",
                vec![message.clone(), state_query.clone()],
            )
        }
        ServerError::InvalidEvent(message) => {
            kwargs.set_item("status", 502)?;
            kwargs.set_item("code", "invalid_sse")?;
            ("ServerError", vec![message.clone()])
        }
        ServerError::MissingRelation { .. } => {
            kwargs.set_item("code", "unsupported_resource")?;
            kwargs.set_item("outcome", "not_started")?;
            ("ServerError", vec![error.to_string()])
        }
        ServerError::Decode(message) => ("ServerError", vec![message.clone()]),
        ServerError::FileChanged => {
            kwargs.set_item("code", "file_changed")?;
            ("ServerError", vec![error.to_string()])
        }
        ServerError::InvalidResponse { .. }
        | ServerError::NotUnderRoot { .. }
        | ServerError::Local { .. } => ("ServerError", vec![error.to_string()]),
    };
    let exception = module
        .getattr(class)?
        .call(pyo3::types::PyTuple::new(py, args)?, Some(&kwargs))?;
    Ok(PyErr::from_value(exception))
}

/// Convert JSON to the equivalent Python value, as `json.loads` would.
fn to_py(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    Ok(match value {
        Value::Null => py.None(),
        Value::Bool(value) => value.into_py_any(py)?,
        Value::Number(number) => match (number.as_i64(), number.as_u64()) {
            (Some(value), _) => value.into_py_any(py)?,
            (None, Some(value)) => value.into_py_any(py)?,
            _ => number.as_f64().unwrap_or(f64::NAN).into_py_any(py)?,
        },
        Value::String(value) => value.into_py_any(py)?,
        Value::Array(values) => {
            let list = PyList::empty(py);
            for value in values {
                list.append(to_py(py, value)?)?;
            }
            list.into_py_any(py)?
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (key, value) in map {
                dict.set_item(key, to_py(py, value)?)?;
            }
            dict.into_py_any(py)?
        }
    })
}

fn operation_to_py(py: Python<'_>, record: OperationRecord) -> PyResult<Py<PyAny>> {
    let mut value = record.record;
    if let (Some(poll_path), Value::Object(map)) = (record.poll_path, &mut value) {
        // A client-side annotation; every server-supplied field is kept.
        map.insert("_qslib_poll_path".to_string(), Value::String(poll_path));
    }
    to_py(py, &value)
}

/// Calls Python from inside a client call, keeping the first Python error so
/// that it is raised instead of the client error that stopped the call.
#[derive(Default, Clone)]
struct PythonCallback {
    error: Arc<Mutex<Option<PyErr>>>,
}

impl PythonCallback {
    /// Run `call` with the GIL, keeping its error.
    fn call(&self, call: impl FnOnce(Python<'_>) -> PyResult<()>) -> Result<(), ServerError> {
        Python::attach(call).map_err(|python_error| {
            let message = python_error.to_string();
            *self
                .error
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()) = Some(python_error);
            ServerError::Decode(message)
        })
    }

    fn finish<T>(&self, py: Python<'_>, result: Result<T, ServerError>) -> PyResult<T> {
        let error = self
            .error
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
        match (result, error) {
            (Err(_), Some(error)) => Err(error),
            (result, _) => result.map_err(|error| server_error(py, error)),
        }
    }
}

fn key(idempotency_key: Option<String>) -> String {
    idempotency_key.unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
}

/// Low-level HTTP client for qslib-server.
///
/// *LLM-written.*
///
/// Use :class:`qslib.server.ServerClient` in Python applications. This
/// class releases the GIL while waiting for the server and raises
/// exceptions from :mod:`qslib.server`.
///
/// Parameters
/// ----------
/// host : str
///     Server hostname or IP address.
/// port : int
///     Server port.
/// token : str, optional
///     Bearer token for server requests.
/// timeout : float, default=30.0
///     Default timeout in seconds for connections and requests. For
///     streamed downloads, it limits each wait for data, not the entire
///     transfer.
/// probe_timeout : float, optional
///     Timeout in seconds for health and capability checks. If omitted,
///     these checks use the default request timeout.
#[pyclass(module = "qslib._qslib", name = "ServerClientCore")]
pub struct PyServerClientCore {
    client: ServerClient,
}

#[pymethods]
impl PyServerClientCore {
    #[new]
    #[pyo3(signature = (host, port, token = None, timeout = 30.0, probe_timeout = None))]
    fn new(
        host: &str,
        port: u16,
        token: Option<String>,
        timeout: f64,
        probe_timeout: Option<f64>,
    ) -> PyResult<Self> {
        let mut client = ServerClient::with_timeout(host, port, token, seconds(timeout)?);
        client.set_probe_timeout(probe_timeout.map(seconds).transpose()?);
        Ok(Self { client })
    }

    fn clear_caches(&self) {
        self.client.invalidate_discovery();
    }

    fn health(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.health())?;
        to_py(py, &value)
    }

    fn capabilities(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.capabilities())?;
        to_py(py, &value)
    }

    fn has_link(&self, py: Python<'_>, rel: &str) -> PyResult<bool> {
        run(py, self.client.has_link(rel))
    }

    fn allows(&self, py: Python<'_>, template_key: &str) -> PyResult<bool> {
        run(py, self.client.allows(template_key))
    }

    fn absolute_context(&self, py: Python<'_>, path: &str) -> PyResult<(String, String)> {
        self.client
            .absolute_context(path)
            .map_err(|error| server_error(py, error))
    }

    fn instrument_status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.instrument_status())?;
        to_py(py, &value)
    }

    fn instrument_errors(&self, py: Python<'_>, limit: u32) -> PyResult<Py<PyAny>> {
        let errors: Vec<Value> = run(py, self.client.instrument_errors(limit))?;
        to_py(py, &Value::Array(errors))
    }

    fn current_run(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.current_run())?;
        to_py(py, &value)
    }

    fn set_power(&self, py: Python<'_>, enabled: bool) -> PyResult<()> {
        run(py, self.client.set_power(enabled))
    }

    #[pyo3(signature = (enabled, target_c = None))]
    fn set_block(&self, py: Python<'_>, enabled: bool, target_c: Option<f64>) -> PyResult<()> {
        run(py, self.client.set_block(enabled, target_c))
    }

    fn set_indicator(&self, py: Python<'_>, color: &str, mode: &str) -> PyResult<()> {
        run(py, self.client.set_indicator(color, mode))
    }

    fn indicator_off(&self, py: Python<'_>) -> PyResult<()> {
        run(py, self.client.indicator_off())
    }

    fn set_drawer(
        &self,
        py: Python<'_>,
        position: &str,
        lower_cover: bool,
        verify: bool,
    ) -> PyResult<()> {
        run(py, self.client.set_drawer(position, lower_cover, verify))
    }

    fn set_cover(
        &self,
        py: Python<'_>,
        position: &str,
        verify: bool,
        ensure_drawer: bool,
    ) -> PyResult<()> {
        run(py, self.client.set_cover(position, verify, ensure_drawer))
    }

    fn list_experiments(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.list_experiments())?;
        to_py(py, &value)
    }

    fn experiment(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.experiment(name))?;
        to_py(py, &value)
    }

    fn delete_experiment(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        run(py, self.client.delete_experiment(name))
    }

    fn list_runs(&self, py: Python<'_>, location: &str) -> PyResult<Vec<String>> {
        run(py, self.client.list_runs(location))
    }

    fn run(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.run(name))?;
        to_py(py, &value)
    }

    fn preflight_run(&self, py: Python<'_>, experiment: &str, overwrite: &str) -> PyResult<()> {
        run(py, self.client.preflight_run(experiment, overwrite))
    }

    #[pyo3(signature = (name, package, timeout = None))]
    fn stage_package(
        &self,
        py: Python<'_>,
        name: &str,
        package: PyBackedBytes,
        timeout: Option<f64>,
    ) -> PyResult<String> {
        let timeout = timeout.map(seconds).transpose()?;
        run(
            py,
            self.client.stage_package(name, package.to_vec(), timeout),
        )
    }

    fn delete_staged_package(&self, py: Python<'_>, name: &str, etag: &str) -> PyResult<()> {
        run(py, self.client.delete_staged_package(name, etag))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (experiment, package_etag, overwrite, require_exclusive, require_drawer_check, idempotency_key = None, timeout = None))]
    fn start_run(
        &self,
        py: Python<'_>,
        experiment: String,
        package_etag: String,
        overwrite: String,
        require_exclusive: bool,
        require_drawer_check: bool,
        idempotency_key: Option<String>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let request = StartRunRequest {
            experiment,
            package_etag,
            overwrite,
            require_exclusive,
            require_drawer_check,
        };
        let timeout = timeout.map(seconds).transpose()?;
        let key = key(idempotency_key);
        let record = run(py, self.client.start_run(&request, &key, timeout))?;
        operation_to_py(py, record)
    }

    #[pyo3(signature = (name, action, idempotency_key = None))]
    fn run_action(
        &self,
        py: Python<'_>,
        name: &str,
        action: &str,
        idempotency_key: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let key = key(idempotency_key);
        let record = run(py, self.client.run_action(name, action, &key))?;
        operation_to_py(py, record)
    }

    #[pyo3(signature = (idempotency_key = None, force = false))]
    fn restart_instrument(
        &self,
        py: Python<'_>,
        idempotency_key: Option<String>,
        force: bool,
    ) -> PyResult<Py<PyAny>> {
        let key = key(idempotency_key);
        let record = run(py, self.client.restart_instrument(&key, force))?;
        operation_to_py(py, record)
    }

    fn running_protocol(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.running_protocol())?;
        to_py(py, &value)
    }

    fn replace_protocol(
        &self,
        py: Python<'_>,
        name: &str,
        scpi: &str,
        tcprotocol_xml: &str,
        qsl_tcprotocol_xml: &str,
    ) -> PyResult<Py<PyAny>> {
        let value: Value = run(
            py,
            self.client
                .replace_protocol(name, scpi, tcprotocol_xml, qsl_tcprotocol_xml),
        )?;
        to_py(py, &value)
    }

    fn operation(&self, py: Python<'_>, operation_id: &str) -> PyResult<Py<PyAny>> {
        let value: Value = run(py, self.client.operation(operation_id))?;
        to_py(py, &value)
    }

    /// Poll the server until an operation succeeds or fails.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// operation_id : str
    ///     Operation identifier.
    /// poll_paths : list of str
    ///     Candidate polling paths in order of preference. The first
    ///     absolute path or URL on the server's origin is used. If none
    ///     qualifies, the client looks up the server's operation link
    ///     using ``operation_id``.
    /// timeout : float
    ///     Maximum polling time in seconds.
    ///
    /// Returns
    /// -------
    /// dict
    ///     The server's record of the completed operation.
    ///
    /// Raises
    /// ------
    /// qslib.server.ServerError
    ///     If the server reports that the operation failed.
    /// qslib.server.ServerOutcomeUnknown
    ///     If the outcome cannot be determined, including when polling
    ///     times out.
    fn wait_operation(
        &self,
        py: Python<'_>,
        operation_id: &str,
        poll_paths: Vec<String>,
        timeout: f64,
    ) -> PyResult<Py<PyAny>> {
        let poll_path = poll_paths
            .iter()
            .find_map(|path| self.client.local_or_same_origin(path));
        let record = run(
            py,
            self.client
                .wait_operation(operation_id, poll_path.as_deref(), seconds(timeout)?),
        )?;
        to_py(py, &record.record)
    }

    #[pyo3(signature = (context, path, range_start = None))]
    fn get_file<'py>(
        &self,
        py: Python<'py>,
        context: &str,
        path: &str,
        range_start: Option<u64>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let data = run(py, self.client.get_file(context, path, range_start))?;
        Ok(PyBytes::new(py, &data))
    }

    /// Read several files of a context with one archive request, as a dict
    /// from path to contents that leaves out files the server does not have.
    ///
    /// *LLM-written.*
    fn read_files<'py>(
        &self,
        py: Python<'py>,
        context: &str,
        paths: Vec<String>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let files = run(py, self.client.read_files(context, &paths))?;
        let result = PyDict::new(py);
        for (path, data) in files {
            result.set_item(path, PyBytes::new(py, &data))?;
        }
        Ok(result)
    }

    /// Save a server file to a local path.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// context : str
    ///     Name of the server's file context.
    /// path : str
    ///     File path relative to the context root.
    /// dest : str or os.PathLike
    ///     Local path to replace after the transfer succeeds.
    /// range_start : int, optional
    ///     Byte offset at which to start reading. If omitted, read the
    ///     entire file.
    ///
    /// Raises
    /// ------
    /// OSError
    ///     If the local file cannot be written or replaced.
    #[pyo3(signature = (context, path, dest, range_start = None))]
    fn save_file(
        &self,
        py: Python<'_>,
        context: &str,
        path: &str,
        dest: PathBuf,
        range_start: Option<u64>,
    ) -> PyResult<()> {
        match block_on_with_signals(
            py,
            runtime()?,
            self.client.save_file(context, path, range_start, &dest),
        )? {
            Err(ServerError::Local { path, source }) => Err(PyOSError::new_err((
                source.raw_os_error().unwrap_or(0),
                source.to_string(),
                path.display().to_string(),
            ))),
            result => result.map_err(|error| server_error(py, error)),
        }
    }

    /// Stream a server file into a writable binary stream.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// context : str
    ///     Name of the server's file context.
    /// path : str
    ///     File path relative to the context root.
    /// dest : BinaryIO
    ///     Destination stream. Chunks are sent to its ``write`` method.
    /// range_start : int, optional
    ///     Byte offset at which to start reading. If omitted, read the
    ///     entire file.
    ///
    /// Returns
    /// -------
    /// int
    ///     Number of bytes received from the server.
    #[pyo3(signature = (context, path, dest, range_start = None))]
    fn copy_file(
        &self,
        py: Python<'_>,
        context: &str,
        path: &str,
        dest: Py<PyAny>,
        range_start: Option<u64>,
    ) -> PyResult<u64> {
        let callback = PythonCallback::default();
        let write = |chunk: &[u8]| {
            callback.call(|py| {
                dest.call_method1(py, "write", (PyBytes::new(py, chunk),))?;
                Ok(())
            })
        };
        let result = block_on_with_signals(
            py,
            runtime()?,
            self.client.copy_file(context, path, range_start, write),
        )?;
        callback.finish(py, result)
    }

    /// Download a server file, resuming a partial download if possible.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// context : str
    ///     Name of the server's file context.
    /// path : str
    ///     File path relative to the context root.
    /// dest : str or os.PathLike
    ///     Local path to replace after the download succeeds. Partial data
    ///     is kept in a separate file beside this path.
    /// timeout : float, optional
    ///     Seconds to wait for a response or for the next chunk of data,
    ///     not a limit on the entire transfer. If omitted, use the client's
    ///     default timeout.
    /// progress : callable, optional
    ///     Called as ``progress(path, received, total)`` after each chunk.
    ///     ``received`` includes any resumed bytes. ``total`` is the file
    ///     size in bytes, or ``None`` if unknown.
    ///
    /// Returns
    /// -------
    /// dict
    ///     File metadata with ``size`` in bytes, ``etag``, and ``mtime`` in
    ///     seconds since the Unix epoch. ``etag`` and ``mtime`` are ``None``
    ///     when unavailable.
    #[pyo3(signature = (context, path, dest, timeout = None, progress = None))]
    fn download_file(
        &self,
        py: Python<'_>,
        context: &str,
        path: &str,
        dest: PathBuf,
        timeout: Option<f64>,
        progress: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let timeout = timeout.map(seconds).transpose()?;
        let callback = PythonCallback::default();
        let report = |done: u64, total: Option<u64>| match &progress {
            Some(progress) => callback.call(|py| {
                progress.call1(py, (path, done, total))?;
                Ok(())
            }),
            None => Ok(()),
        };
        let result = block_on_with_signals(
            py,
            runtime()?,
            self.client
                .download_file(context, path, &dest, timeout, report),
        )?;
        let info = callback.finish(py, result)?;
        let dict = PyDict::new(py);
        dict.set_item("size", info.size)?;
        dict.set_item("etag", info.etag)?;
        dict.set_item("mtime", info.mtime)?;
        dict.into_py_any(py)
    }

    #[pyo3(signature = (context, path, timeout = None))]
    fn file_head(
        &self,
        py: Python<'_>,
        context: &str,
        path: &str,
        timeout: Option<f64>,
    ) -> PyResult<(u64, Option<String>)> {
        let timeout = timeout.map(seconds).transpose()?;
        run(py, self.client.file_head(context, path, timeout))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (context, path, start, count, etag, timeout = None))]
    fn file_range<'py>(
        &self,
        py: Python<'py>,
        context: &str,
        path: &str,
        start: u64,
        count: u64,
        etag: Option<&str>,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let timeout = timeout.map(seconds).transpose()?;
        let data = run(
            py,
            self.client
                .file_range(context, path, start, count, etag, timeout),
        )?;
        Ok(PyBytes::new(py, &data))
    }

    #[pyo3(signature = (context, path, data, etag = None))]
    fn put_file(
        &self,
        py: Python<'_>,
        context: &str,
        path: &str,
        data: PyBackedBytes,
        etag: Option<&str>,
    ) -> PyResult<()> {
        run(py, self.client.put_file(context, path, data.to_vec(), etag))
    }

    /// Save a server directory as a local ZIP archive.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// context : str
    ///     Name of the server's file context.
    /// path : str
    ///     Directory path relative to the context root.
    /// exclude : list of str
    ///     Slash-separated paths relative to ``path``. These entries and
    ///     their descendants are omitted from the archive.
    /// dest : str or os.PathLike
    ///     Local output path. An existing file is overwritten, and a
    ///     failed transfer may leave a partial archive.
    fn save_archive(
        &self,
        py: Python<'_>,
        context: &str,
        path: &str,
        exclude: Vec<String>,
        dest: PathBuf,
    ) -> PyResult<()> {
        run(py, self.client.save_archive(context, path, &exclude, &dest))
    }

    fn list_context_dir(
        &self,
        py: Python<'_>,
        context: &str,
        path: &str,
        pattern: &str,
        recursive: bool,
    ) -> PyResult<Py<PyAny>> {
        let entries: Vec<Value> = run(
            py,
            self.client
                .list_context_dir(context, path, pattern, recursive),
        )?;
        to_py(py, &Value::Array(entries))
    }

    #[pyo3(signature = (command, access = None, timeout_ms = None))]
    fn raw_scpi(
        &self,
        py: Python<'_>,
        command: &str,
        access: Option<&str>,
        timeout_ms: Option<u64>,
    ) -> PyResult<String> {
        run(py, self.client.raw_scpi(command, access, timeout_ms))
    }

    #[pyo3(name = "package")]
    fn get_package<'py>(
        &self,
        py: Python<'py>,
        name: &str,
    ) -> PyResult<(Bound<'py, PyBytes>, Option<String>)> {
        let (data, etag) = run(py, self.client.package(name))?;
        Ok((PyBytes::new(py, &data), etag))
    }

    fn eds<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyBytes>> {
        let data = run(py, self.client.eds(name))?;
        Ok(PyBytes::new(py, &data))
    }

    #[pyo3(signature = (last_event_id = None))]
    fn events(&self, last_event_id: Option<String>) -> PyServerEvents {
        PyServerEvents {
            client: self.client.clone(),
            last_event_id: Mutex::new(last_event_id),
            stream: Mutex::new(None),
        }
    }
}

/// Iterate over server-sent events from qslib-server.
///
/// *LLM-written.*
///
/// Each event is a dictionary with ``event`` and ``data`` keys and an
/// ``id`` key if the server supplied one. After a connection drops, the
/// iterator reconnects using the last event ID it received.
///
/// Notes
/// -----
/// Use the iterator from one thread at a time. If another thread calls
/// ``next()`` while a call is waiting for an event, it can open a second
/// stream from the same event ID.
#[pyclass(module = "qslib._qslib", name = "ServerEvents")]
pub struct PyServerEvents {
    client: ServerClient,
    last_event_id: Mutex<Option<String>>,
    stream: Mutex<Option<ServerEventStream>>,
}

/// Whether reconnecting might help: a non-retryable HTTP error or an invalid
/// event will not go away.
fn reconnectable(error: &ServerError) -> bool {
    match error {
        ServerError::Http { info, .. } => info.retryable,
        ServerError::InvalidEvent(_)
        | ServerError::MissingRelation { .. }
        | ServerError::OutcomeUnknown { .. } => false,
        _ => true,
    }
}

#[pymethods]
impl PyServerEvents {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        loop {
            let taken = self
                .stream
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .take();
            let mut stream = match taken {
                Some(stream) => stream,
                None => {
                    let cursor = self
                        .last_event_id
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .clone();
                    self.client.event_stream(cursor)
                }
            };
            let (stream, result) = block_on_with_signals(py, runtime()?, async move {
                let result = stream.next().await;
                (stream, result)
            })?;
            *self
                .stream
                .lock()
                .unwrap_or_else(|poison| poison.into_inner()) = Some(stream);
            match result {
                Ok(event) => {
                    if let Some(id) = &event.id {
                        *self
                            .last_event_id
                            .lock()
                            .unwrap_or_else(|poison| poison.into_inner()) = Some(id.clone());
                    }
                    let dict = PyDict::new(py);
                    dict.set_item("event", &event.event)?;
                    if let Some(id) = &event.id {
                        dict.set_item("id", id)?;
                    }
                    dict.set_item("data", to_py(py, &event.data)?)?;
                    return dict.into_py_any(py);
                }
                Err(error) if reconnectable(&error) => {
                    block_on_with_signals(py, runtime()?, async {
                        tokio::time::sleep(Duration::from_millis(250)).await
                    })?;
                }
                Err(error) => return Err(server_error(py, error)),
            }
        }
    }
}
