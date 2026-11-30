use crate::com::{
    CommandError as CoreCommandError, ConnectionType, QSConnection, ResponseReceiver,
    RestartMachineError, TlsConfig,
};
use crate::com_ext::QSConnectionExt;
use crate::commands::{AccessLevel, ReceiveOkResponseError};
use crate::parser::Command;
use crate::parser::{ErrorResponse, LogMessage, MessageIdent, MessageResponse, OkResponse};
use crate::protocol::{Protocol, Stage, StageStep, Step};
use crate::server_client::ServerClient;
use crate::server_deployment::{
    sha256_hex, stop_recorded_server, DeployOutcome, DeploymentError, ServerDeployment,
};
use pyo3::exceptions::{PyException, PyStopIteration, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::future::Future;
use std::sync::Arc;
use tokio::runtime::Runtime;
use tokio::select;
use tokio::time::Duration;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::{StreamExt, StreamMap};

pyo3::create_exception!(qslib._qslib, QslibException, PyException);
pyo3::create_exception!(
    qslib._qslib,
    CommandResponseError,
    QslibException,
    "Error in a command response from the instrument."
);
pyo3::create_exception!(
    qslib._qslib,
    CommandError,
    CommandResponseError,
    "The instrument returned an error in response to a command."
);
pyo3::create_exception!(
    qslib._qslib,
    UnexpectedMessageResponse,
    CommandResponseError
);
pyo3::create_exception!(
    qslib._qslib,
    DisconnectedBeforeResponse,
    CommandResponseError,
    "The connection was lost before a response was received."
);

const SIGNAL_CHECK_INTERVAL: Duration = Duration::from_millis(100);

pub(crate) fn block_on_with_signals<F>(
    py: Python<'_>,
    rt: &Runtime,
    future: F,
) -> PyResult<F::Output>
where
    F: Future + Send,
    F::Output: Send,
{
    tokio::pin!(future);
    loop {
        let result = py.detach(|| {
            rt.block_on(async {
                select! {
                    result = &mut future => Some(result),
                    _ = tokio::time::sleep(SIGNAL_CHECK_INTERVAL) => None,
                }
            })
        });
        if let Some(result) = result {
            return Ok(result);
        }
        py.check_signals()?;
    }
}

/// Parse newline- or whitespace-separated SCPI commands, reporting `what`
/// and the unparsed text on failure.
fn parse_scpi_commands(s: &str, what: &str) -> PyResult<Vec<Command>> {
    let mut input = s.as_bytes();
    let mut cmds = Vec::new();
    loop {
        while let [b'\n' | b'\r' | b' ' | b'\t', rest @ ..] = input {
            input = rest;
        }
        if input.is_empty() {
            return Ok(cmds);
        }
        let remaining_preview = String::from_utf8_lossy(&input[..input.len().min(200)]).to_string();
        match Command::parse(&mut input) {
            Ok(cmd) => cmds.push(cmd),
            Err(e) => {
                return Err(PyValueError::new_err(format!(
                    "Failed to parse {what} at: {remaining_preview:?}\nError: {e}"
                )))
            }
        }
    }
}

#[pyclass(module = "qslib._qslib")]
#[pyo3(name = "RustStep")]
pub struct PyStep {
    step: Step,
}

#[pymethods]
impl PyStep {
    #[new]
    #[pyo3(signature = (time, temperature, collect=None, temp_increment=0.0, temp_incrementcycle=2,
        temp_incrementpoint=None, time_increment=0, time_incrementcycle=2,
        time_incrementpoint=None, filters=vec![], pcr=false, quant=true,
        tiff=false, repeat=1, ramp_rate=100.0))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        time: i64,
        temperature: Vec<f64>,
        collect: Option<bool>,
        temp_increment: f64,
        temp_incrementcycle: i64,
        temp_incrementpoint: Option<i64>,
        time_increment: i64,
        time_incrementcycle: i64,
        time_incrementpoint: Option<i64>,
        filters: Vec<String>,
        pcr: bool,
        quant: bool,
        tiff: bool,
        repeat: i64,
        ramp_rate: f64,
    ) -> Self {
        PyStep {
            step: Step {
                time,
                temperature,
                collect,
                temp_increment,
                temp_incrementcycle,
                temp_incrementpoint,
                time_increment,
                time_incrementcycle,
                time_incrementpoint,
                filters,
                pcr,
                quant,
                tiff,
                repeat,
                ramp_rate,
                default_filters: vec![],
            },
        }
    }

    #[getter]
    fn time(&self) -> i64 {
        self.step.time
    }
    #[getter]
    fn temperature(&self) -> Vec<f64> {
        self.step.temperature.clone()
    }
    #[getter]
    fn collect(&self) -> Option<bool> {
        self.step.collect
    }
    #[getter]
    fn temp_increment(&self) -> f64 {
        self.step.temp_increment
    }
    #[getter]
    fn temp_incrementcycle(&self) -> i64 {
        self.step.temp_incrementcycle
    }
    #[getter]
    fn temp_incrementpoint(&self) -> Option<i64> {
        self.step.temp_incrementpoint
    }
    #[getter]
    fn time_increment(&self) -> i64 {
        self.step.time_increment
    }
    #[getter]
    fn time_incrementcycle(&self) -> i64 {
        self.step.time_incrementcycle
    }
    #[getter]
    fn time_incrementpoint(&self) -> Option<i64> {
        self.step.time_incrementpoint
    }
    #[getter]
    fn filters(&self) -> Vec<String> {
        self.step.filters.clone()
    }
    #[getter]
    fn pcr(&self) -> bool {
        self.step.pcr
    }
    #[getter]
    fn quant(&self) -> bool {
        self.step.quant
    }
    #[getter]
    fn tiff(&self) -> bool {
        self.step.tiff
    }
    #[getter]
    fn repeat(&self) -> i64 {
        self.step.repeat
    }
    #[getter]
    fn ramp_rate(&self) -> f64 {
        self.step.ramp_rate
    }
    #[getter]
    fn default_filters(&self) -> Vec<String> {
        self.step.default_filters.clone()
    }

    fn to_scpi_string(&self, step_index: i64, default_filters: Vec<String>) -> String {
        self.step.to_scpi_string(step_index, &default_filters)
    }

    fn info_str(&self, index: Option<i64>, repeats: i64) -> String {
        self.step.info_str(index, repeats)
    }

    fn __repr__(&self) -> String {
        format!(
            "RustStep(time={}, temperature={:?}, collect={:?})",
            self.step.time, self.step.temperature, self.step.collect
        )
    }
}

#[pyclass(module = "qslib._qslib")]
#[pyo3(name = "RustStage")]
pub struct PyStage {
    stage: Stage,
}

#[pymethods]
impl PyStage {
    #[new]
    #[pyo3(signature = (steps, repeat=1, index=None, label=None, custom_step_scpi=vec![]))]
    fn new(
        steps: Vec<PyRef<PyStep>>,
        repeat: i64,
        index: Option<i64>,
        label: Option<String>,
        custom_step_scpi: Vec<(usize, String)>,
    ) -> PyResult<Self> {
        let mut rust_steps: Vec<StageStep> = steps
            .iter()
            .map(|s| StageStep::Standard(s.step.clone()))
            .collect();
        // Insert custom steps at specified positions
        for (pos, scpi) in custom_step_scpi {
            let cmds = parse_scpi_commands(&scpi, "custom step SCPI")?;
            if pos <= rust_steps.len() {
                rust_steps.insert(pos, StageStep::Custom(cmds));
            } else {
                rust_steps.push(StageStep::Custom(cmds));
            }
        }
        Ok(PyStage {
            stage: Stage {
                steps: rust_steps,
                repeat,
                index,
                label,
                default_filters: vec![],
            },
        })
    }

    #[getter]
    fn repeat(&self) -> i64 {
        self.stage.repeat
    }
    #[getter]
    fn index(&self) -> Option<i64> {
        self.stage.index
    }
    #[getter]
    fn label(&self) -> Option<String> {
        self.stage.label.clone()
    }
    #[getter]
    fn default_filters(&self) -> Vec<String> {
        self.stage.default_filters.clone()
    }

    #[getter]
    fn steps(&self) -> Vec<PyStep> {
        self.stage
            .steps
            .iter()
            .filter_map(|s| match s {
                StageStep::Standard(step) => Some(PyStep { step: step.clone() }),
                StageStep::Custom(_) => None,
            })
            .collect()
    }

    #[getter]
    fn has_custom_steps(&self) -> bool {
        self.stage
            .steps
            .iter()
            .any(|s| matches!(s, StageStep::Custom(_)))
    }

    /// Returns all steps as a list of ("standard", PyStep) or ("custom", scpi_body_string) tuples,
    /// preserving their original order (including interleaved custom steps).
    fn all_steps(&self, py: Python<'_>) -> Vec<(String, Py<PyAny>)> {
        self.stage
            .steps
            .iter()
            .map(|s| match s {
                StageStep::Standard(step) => (
                    "standard".to_string(),
                    PyStep { step: step.clone() }
                        .into_pyobject(py)
                        .unwrap()
                        .into_any()
                        .unbind(),
                ),
                StageStep::Custom(cmds) => {
                    let body = cmds
                        .iter()
                        .map(|c| String::from(c.clone()))
                        .collect::<Vec<_>>()
                        .join("\n");
                    (
                        "custom".to_string(),
                        body.into_pyobject(py).unwrap().into_any().unbind(),
                    )
                }
            })
            .collect()
    }

    fn to_scpi_string(&self, stage_index: i64, default_filters: Vec<String>) -> String {
        self.stage.to_scpi_string(stage_index, &default_filters)
    }

    fn info_str(&self, index: Option<i64>) -> String {
        self.stage.info_str(index)
    }

    fn __repr__(&self) -> String {
        let custom = self
            .stage
            .steps
            .iter()
            .filter(|s| matches!(s, StageStep::Custom(_)))
            .count();
        if custom > 0 {
            format!(
                "RustStage(repeat={}, steps={}, custom={})",
                self.stage.repeat,
                self.stage.steps.len(),
                custom
            )
        } else {
            format!(
                "RustStage(repeat={}, steps={})",
                self.stage.repeat,
                self.stage.steps.len()
            )
        }
    }
}

#[pyclass(module = "qslib._qslib")]
#[pyo3(name = "Protocol")]
pub struct PyProtocol {
    pub(crate) protocol: Protocol,
}

#[pymethods]
impl PyProtocol {
    fn __str__(&self) -> String {
        format!("{}", self.protocol)
    }

    fn __repr__(&self) -> String {
        format!(
            "Protocol(name='{}', volume={}, runmode='{}', stages={})",
            self.protocol.name,
            self.protocol.volume,
            self.protocol.runmode,
            self.protocol.stages.len()
        )
    }

    #[getter]
    fn name(&self) -> String {
        self.protocol.name.clone()
    }

    #[getter]
    fn volume(&self) -> f64 {
        self.protocol.volume
    }

    #[getter]
    fn runmode(&self) -> String {
        self.protocol.runmode.clone()
    }

    #[getter]
    fn covertemperature(&self) -> f64 {
        self.protocol.covertemperature
    }

    #[getter]
    fn filters(&self) -> Vec<String> {
        self.protocol.filters.clone()
    }

    #[getter]
    fn num_stages(&self) -> usize {
        self.protocol.stages.len()
    }

    #[getter]
    fn stages(&self) -> Vec<PyStage> {
        self.protocol
            .stages
            .iter()
            .map(|s| PyStage { stage: s.clone() })
            .collect()
    }

    #[getter]
    fn prerun(&self) -> Vec<String> {
        self.protocol
            .prerun
            .iter()
            .map(|c| String::from(c.clone()))
            .collect()
    }

    #[getter]
    fn postrun(&self) -> Vec<String> {
        self.protocol
            .postrun
            .iter()
            .map(|c| String::from(c.clone()))
            .collect()
    }

    /// Serialize to SCPI command string.
    fn to_scpi_string(&self) -> String {
        self.protocol.to_scpi_string()
    }

    /// Generate (tcprotocol_xml, qsl_tcprotocol_xml) pair.
    #[pyo3(signature = (cover_temperature, version, machine_toml=None))]
    fn to_xml_pair(
        &self,
        cover_temperature: f64,
        version: &str,
        machine_toml: Option<&str>,
    ) -> (String, String) {
        self.protocol
            .to_xml_pair(cover_temperature, version, machine_toml)
    }

    /// Parse a Protocol from tcprotocol.xml content.
    #[staticmethod]
    fn from_xml_string(xml: &str) -> PyResult<PyProtocol> {
        let protocol = Protocol::from_xml_str(xml)
            .map_err(|e| PyValueError::new_err(format!("Failed to parse tcprotocol XML: {}", e)))?;
        Ok(PyProtocol { protocol })
    }

    /// Extract QSLibProtocolCommand text from qsl-tcprotocol.xml.
    #[staticmethod]
    fn parse_qsl_tcprotocol_command(xml: &str) -> Option<String> {
        Protocol::parse_qsl_tcprotocol_command(xml)
    }

    /// Extract MachineConnection TOML text from qsl-tcprotocol.xml.
    #[staticmethod]
    fn parse_qsl_machine_connection(xml: &str) -> Option<String> {
        Protocol::parse_qsl_machine_connection(xml)
    }

    /// Parse a protocol from an SCPI command string.
    #[staticmethod]
    fn from_scpi_string(s: &str) -> PyResult<PyProtocol> {
        let cmd = Command::try_from(s)
            .map_err(|e| PyValueError::new_err(format!("Failed to parse SCPI command: {}", e)))?;
        let protocol = Protocol::from_scpicommand(&cmd)
            .map_err(|e| PyValueError::new_err(format!("Failed to parse protocol: {}", e)))?;
        Ok(PyProtocol { protocol })
    }

    /// Create a Protocol from components.
    #[allow(clippy::too_many_arguments)]
    #[staticmethod]
    #[pyo3(signature = (name, stages, volume=50.0, runmode="standard".to_string(),
        filters=vec![], covertemperature=105.0, prerun=vec![], postrun=vec![]))]
    fn create(
        name: String,
        stages: Vec<PyRef<PyStage>>,
        volume: f64,
        runmode: String,
        filters: Vec<String>,
        covertemperature: f64,
        prerun: Vec<String>,
        postrun: Vec<String>,
    ) -> PyResult<PyProtocol> {
        let rust_stages: Vec<Stage> = stages.iter().map(|s| s.stage.clone()).collect();

        let parse_commands = |strings: Vec<String>| -> PyResult<Vec<Command>> {
            let mut cmds = Vec::new();
            for s in strings {
                cmds.extend(parse_scpi_commands(&s, "SCPI command")?);
            }
            Ok(cmds)
        };

        Ok(PyProtocol {
            protocol: Protocol {
                stages: rust_stages,
                name,
                volume,
                runmode,
                filters,
                covertemperature,
                prerun: parse_commands(prerun)?,
                postrun: parse_commands(postrun)?,
            },
        })
    }
}

/// A direct SCPI connection to InstrumentServer.
#[pyclass(module = "qslib._qslib")]
#[pyo3(name = "QSConnection")]
pub struct PyQSConnection {
    conn: QSConnection,
    rt: Arc<Runtime>,
}

fn response_bytes(
    res: Result<Result<OkResponse, ErrorResponse>, ReceiveOkResponseError>,
) -> PyResult<Vec<u8>> {
    match res {
        Ok(Ok(message)) => Ok(message.to_bytes()),
        Ok(Err(error)) => Err(CommandError::new_err(error)),
        Err(e) => Err(receive_error(e)),
    }
}

fn receive_error(error: ReceiveOkResponseError) -> PyErr {
    match error {
        ReceiveOkResponseError::Timeout => {
            PyTimeoutError::new_err("Timed out waiting for response")
        }
        ReceiveOkResponseError::ConnectionClosed => {
            DisconnectedBeforeResponse::new_err("Disconnected before response")
        }
        ReceiveOkResponseError::UnexpectedMessage(message) => UnexpectedMessageResponse::new_err(
            format!("Received log message as response to command: {:?}", message),
        ),
        e @ ReceiveOkResponseError::ResponseParsingError(_) => {
            CommandResponseError::new_err(e.to_string())
        }
    }
}

fn command_error(error: CoreCommandError<ErrorResponse>) -> PyErr {
    match error {
        CoreCommandError::CommandError(error) => CommandError::new_err(error),
        CoreCommandError::ParseResponseError(error) => receive_error(error),
        CoreCommandError::SendCommandError(error) => error.into(),
        error @ CoreCommandError::InternalError(_) => {
            CommandResponseError::new_err(error.to_string())
        }
    }
}

#[pyclass(module = "qslib._qslib")]
#[pyo3(name = "MessageResponse")]
pub struct PyMessageResponse {
    rx: ResponseReceiver,
    rt: Arc<Runtime>,
}

impl PyMessageResponse {
    fn new(rx: ResponseReceiver, rt: &Arc<Runtime>) -> Self {
        Self {
            rx,
            rt: Arc::clone(rt),
        }
    }
}

#[pymethods]
impl PyMessageResponse {
    /// Get the response from the server
    ///
    /// Returns:
    ///     str: Response message from server
    ///
    /// Raises:
    ///     ValueError: If response is an error or invalid
    pub fn get_response_bytes(&mut self, py: Python<'_>) -> PyResult<Vec<u8>> {
        let rt = Arc::clone(&self.rt);
        let res = block_on_with_signals(py, &rt, self.rx.get_response())?;
        response_bytes(res)
    }

    /// Wait for the final command response, ignoring ``NEXT`` messages.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// timeout : float
    ///     Maximum wait in seconds, including time spent waiting after any
    ///     ``NEXT`` messages.
    ///
    /// Returns
    /// -------
    /// bytes
    ///     The payload of the instrument's ``OK`` or warning response.
    ///
    /// Raises
    /// ------
    /// TimeoutError
    ///     If the final response does not arrive in time.
    /// ValueError
    ///     If the timeout is negative, non-finite, or too large.
    /// CommandError
    ///     If the instrument returns an error.
    /// DisconnectedBeforeResponse
    ///     If the connection closes before the final response.
    /// UnexpectedMessageResponse
    ///     If a log message arrives in place of a command response.
    pub fn get_response_bytes_with_timeout(
        &mut self,
        py: Python<'_>,
        timeout: f64,
    ) -> PyResult<Vec<u8>> {
        let timeout = Duration::try_from_secs_f64(timeout)
            .map_err(|e| PyValueError::new_err(format!("invalid timeout: {e}")))?;
        let rt = Arc::clone(&self.rt);
        let res = block_on_with_signals(py, &rt, self.rx.get_response_with_timeout(timeout))?;
        response_bytes(res)
    }

    pub fn get_response(&mut self, py: Python<'_>) -> PyResult<String> {
        let bytes = self.get_response_bytes(py)?;
        String::from_utf8(bytes).map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Get acknowledgment from server
    ///
    /// Returns:
    ///     str: Empty string on success
    ///
    /// Raises:
    ///     ValueError: If response is not an acknowledgment
    pub fn get_ack(&mut self, py: Python<'_>) -> PyResult<()> {
        let rt = Arc::clone(&self.rt);
        let x = block_on_with_signals(py, &rt, self.rx.recv_initial())?;
        match x {
            Ok(MessageResponse::Ok { ident: _, message })
            | Ok(MessageResponse::Warning { ident: _, message }) => {
                Err(UnexpectedMessageResponse::new_err(format!(
                    "OK message received as acknowledgment: {:?}",
                    message
                )))
            }
            Ok(MessageResponse::CommandError { ident: _, error }) => {
                Err(CommandError::new_err(error.to_string()))
            }
            Ok(MessageResponse::Next { ident: _ }) => Ok(()),
            Ok(MessageResponse::Message(message)) => Err(UnexpectedMessageResponse::new_err(
                format!("Received log message as response to command: {:?}", message),
            )),
            Err(ReceiveOkResponseError::Timeout) => Err(PyTimeoutError::new_err(
                "Timed out waiting for acknowledgment",
            )),
            Err(_) => Err(DisconnectedBeforeResponse::new_err(
                "Disconnected before response",
            )),
        }
    }

    /// Get response from server with timeout
    ///
    /// Args:
    ///     timeout: Timeout in seconds
    ///
    /// Returns:
    ///     str: Response message from server
    ///
    /// Raises:
    ///     TimeoutError: If timeout occurs
    ///     ValueError: If response is an error or invalid
    pub fn get_response_with_timeout(&mut self, py: Python<'_>, timeout: u64) -> PyResult<String> {
        let rt = Arc::clone(&self.rt);
        let x = block_on_with_signals(py, &rt, async {
            select! {
                rx = self.rx.recv() => Ok(rx),
                _ = tokio::time::sleep(Duration::from_secs(timeout)) => {
                    Err(())
                }
            }
        })?
        .map_err(|()| PyTimeoutError::new_err("Timeout"))?;
        match x {
            Some(x) => match x {
                MessageResponse::Ok { ident: _, message }
                | MessageResponse::Warning { ident: _, message } => Ok(message.to_string()),
                MessageResponse::CommandError { ident: _, error } => {
                    Err(CommandError::new_err(error.to_string()))
                }
                MessageResponse::Next { ident: _ } => {
                    Err(UnexpectedMessageResponse::new_err("Next message received"))
                }
                MessageResponse::Message(message) => Err(UnexpectedMessageResponse::new_err(
                    format!("Received log message as response to command: {:?}", message),
                )),
            },
            None => Err(DisconnectedBeforeResponse::new_err(
                "Disconnected before response",
            )),
        }
    }
}

#[pyclass(module = "qslib._qslib")]
#[pyo3(name = "LogReceiver")]
pub struct PyLogReceiver {
    rx: StreamMap<String, BroadcastStream<LogMessage>>,
    rt: Arc<Runtime>,
}

#[pymethods]
impl PyLogReceiver {
    fn __next__(&mut self, py: Python<'_>) -> PyResult<LogMessage> {
        let rt = Arc::clone(&self.rt);
        let x = block_on_with_signals(py, &rt, self.rx.next())?;
        match x {
            Some(x) => x.1.map_err(|e| PyValueError::new_err(e.to_string())),
            None => Err(PyStopIteration::new_err("Connection closed")),
        }
    }

    fn next(&mut self, py: Python<'_>) -> PyResult<LogMessage> {
        self.__next__(py)
    }
}

#[derive(Debug, Clone, FromPyObject)]
enum CommandInput {
    String(String),
    Bytes(Vec<u8>),
}

#[pymethods]
impl PyQSConnection {
    /// Open an Auto, SSL, or TCP SCPI connection.
    ///
    /// SSL connections accept optional PEM certificate, key, CA, and
    /// expected-server-name paths.
    #[allow(clippy::too_many_arguments)]
    #[new]
    #[pyo3(signature = (host, port = 7443, connection_type = "Auto", timeout = 10, client_cert_path = None, client_key_path = None, server_ca_path = None, tls_server_name = None))]
    fn new(
        host: &str,
        port: u16,
        connection_type: &str,
        timeout: Option<u64>,
        client_cert_path: Option<String>,
        client_key_path: Option<String>,
        server_ca_path: Option<String>,
        tls_server_name: Option<String>,
    ) -> PyResult<Self> {
        let rt = Runtime::new()?;

        let connection_type = match connection_type {
            "SSL" => ConnectionType::SSL,
            "TCP" => ConnectionType::TCP,
            "Auto" => ConnectionType::Auto,
            _ => return Err(PyValueError::new_err("Invalid connection type")),
        };

        let tls_config = TlsConfig {
            client_cert_path,
            client_key_path,
            server_ca_path,
            tls_server_name,
        };

        let conn = match timeout {
            Some(timeout) => rt.block_on(QSConnection::connect_with_timeout_and_config(
                host,
                port,
                connection_type,
                Duration::from_secs(timeout),
                tls_config,
            ))?,
            None => rt.block_on(QSConnection::connect_with_config(
                host,
                port,
                connection_type,
                tls_config,
            ))?,
        };
        Ok(Self {
            conn,
            rt: Arc::new(rt),
        })
    }

    /// Send a command
    ///
    /// Args:
    ///     command: Command string or bytes to send
    ///
    /// Returns:
    ///     MessageResponse object to get the server's response
    ///
    /// Raises:
    ///     ValueError: If command is invalid or connection error occurs
    fn run_command(&mut self, command: CommandInput) -> PyResult<PyMessageResponse> {
        let command = match command {
            CommandInput::String(s) => Command::try_from(s)?,
            CommandInput::Bytes(b) => Command::try_from(b)?,
        };
        let rx = self.rt.block_on(self.conn.send_command(command))?;
        Ok(PyMessageResponse::new(rx, &self.rt))
    }

    fn expect_ident(&mut self, ident: MessageIdent) -> PyResult<PyMessageResponse> {
        let rx = self.rt.block_on(self.conn.expect_ident(ident))?;
        Ok(PyMessageResponse::new(rx, &self.rt))
    }

    /// Send a raw bytes command
    ///
    /// Args:
    ///     bytes: Raw command bytes to send
    ///
    /// Returns:
    ///     MessageResponse object to get the server's response
    ///
    /// Raises:
    ///     ValueError: If command is invalid or connection error occurs
    #[pyo3(signature = (bytes)) ]
    fn run_command_bytes(&mut self, bytes: &[u8]) -> PyResult<PyMessageResponse> {
        let rx = self.rt.block_on(self.conn.send_command_bytes(bytes))?;
        Ok(PyMessageResponse::new(rx, &self.rt))
    }

    /// Subscribe to log messages for specified topics
    ///
    /// Args:
    ///     topics: List of topic strings to subscribe to
    ///
    /// Returns:
    ///     LogReceiver object to receive log messages
    ///
    /// Raises:
    ///     ValueError: If subscription fails
    #[pyo3(signature = (topics) )]
    fn subscribe_log(&mut self, topics: Vec<String>) -> PyResult<PyLogReceiver> {
        let topics_refs: Vec<&str> = topics.iter().map(|s| s.as_str()).collect();
        let rx = self
            .rt
            .block_on(self.conn.subscribe_log(&topics_refs))
            .map_err(|error| pyo3::exceptions::PyValueError::new_err(error.to_string()))?;
        Ok(PyLogReceiver {
            rx,
            rt: self.rt.clone(),
        })
    }

    /// Check if the connection is still active
    ///
    /// Returns:
    ///     bool: True if connected, False otherwise
    fn connected(&self) -> bool {
        self.rt.block_on(self.conn.is_connected())
    }

    /// Send QUIT command to the server for a clean disconnect.
    fn disconnect(&self) {
        self.rt.block_on(self.conn.disconnect());
    }

    fn product(&self) -> Option<String> {
        self.conn
            .ready_message
            .args
            .get("product")
            .map(ToString::to_string)
    }

    /// Authenticate with a password
    ///
    /// *Partly LLM-written.*
    ///
    /// Args:
    ///     password: Password string
    ///
    /// Raises:
    ///     CommandError: If the instrument rejects the password, with the
    ///         instrument's error response (error "AuthError")
    ///     TimeoutError: If the instrument does not reply in time
    ///     DisconnectedBeforeResponse: If the connection closes first
    fn authenticate(&mut self, py: Python<'_>, password: &str) -> PyResult<()> {
        block_on_with_signals(py, &self.rt, self.conn.authenticate(password))?
            .map_err(command_error)
    }

    fn _current_run_name(&self, py: Python<'_>) -> PyResult<Option<String>> {
        block_on_with_signals(py, &self.rt, self.conn.get_current_run_name())?
            .map_err(command_error)
    }

    fn _stop_current_run(&self, py: Python<'_>) -> PyResult<()> {
        block_on_with_signals(py, &self.rt, self.conn.stop_current_run())?
            .map_err(command_error)?
            .map_err(CommandError::new_err)
    }

    fn _restart_system(&self, py: Python<'_>) -> PyResult<()> {
        block_on_with_signals(py, &self.rt, self.conn.restart_system(None))?.map_err(command_error)
    }

    #[pyo3(signature = (wait_timeout = None))]
    fn _restart_machine(&self, py: Python<'_>, wait_timeout: Option<f64>) -> PyResult<()> {
        let wait_timeout = wait_timeout
            .map(Duration::try_from_secs_f64)
            .transpose()
            .map_err(|error| PyValueError::new_err(format!("invalid timeout: {error}")))?;
        block_on_with_signals(py, &self.rt, self.conn.restart_machine(wait_timeout))?.map_err(
            |error| match error {
                RestartMachineError::Command(error) => command_error(error),
                RestartMachineError::ReadinessTimeout => PyTimeoutError::new_err(error.to_string()),
            },
        )
    }

    /// Set access level
    ///
    /// *Partly LLM-written.*
    ///
    /// Args:
    ///     level: Access level string ("Guest", "Observer", "Controller", "Administrator", "Full"),
    ///         in any case
    ///
    /// Raises:
    ///     CommandError: If setting access level fails
    fn set_access_level(&mut self, level: &str) -> PyResult<()> {
        let access_level = AccessLevel::try_from(level.to_string())
            .map_err(|()| PyValueError::new_err(format!("Invalid access level: {}", level)))?;
        self.rt
            .block_on(self.conn.set_access_level(access_level))
            .map_err(|e| CommandError::new_err(e.to_string()))
    }

    /// Get the currently running protocol (parsed by Rust)
    ///
    /// Returns:
    ///     The parsed protocol.
    ///
    /// Raises:
    ///     CommandError: If no protocol is running or if an error occurs
    fn get_running_protocol(&mut self) -> PyResult<PyProtocol> {
        let result = self.rt.block_on(self.conn.get_running_protocol());
        match result {
            Ok(protocol) => Ok(PyProtocol { protocol }),
            Err(e) => Err(CommandError::new_err(e.to_string())),
        }
    }
}

// Core error conversions live in qslib-core to satisfy the orphan rule.

pyo3::create_exception!(qslib._qslib, ServerDeploymentError, QslibException);

/// Settings for installing and starting qslib-server over SCPI.
///
/// *LLM-written.*
///
/// Parameters
/// ----------
/// remote_path : str
///     Path to the server executable on the instrument.
/// file_root : str
///     Base directory for the server's named file contexts.
/// listen : str
///     IP address and port on which the server listens on the instrument.
/// token : str or None
///     Token for Controller access to qslib-server. With ``None``, the
///     server starts in read-only mode without HTTP authentication.
/// token_name : str
///     Name of the token in the server's authentication configuration.
/// unauthenticated_observer : bool
///     If a token is set, whether to also allow unauthenticated read-only
///     access.
/// extra_args : list of str
///     Additional arguments passed to qslib-server at startup.
/// lock_owner : str
///     Name identifying this deployer in the deployment lock.
/// start_timeout : float
///     Seconds to wait for the new server to report the expected identity.
/// scpi_password : str, optional
///     Password the server uses to authenticate with the instrument.
///
/// Raises
/// ------
/// ValueError
///     If the settings are invalid.
#[pyclass(module = "qslib._qslib", name = "ServerDeployment", frozen)]
pub struct PyServerDeployment {
    deployment: ServerDeployment,
}

#[pymethods]
impl PyServerDeployment {
    #[new]
    #[pyo3(signature = (*, remote_path, file_root, listen, token, token_name, unauthenticated_observer, extra_args, lock_owner, start_timeout, scpi_password = None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        remote_path: String,
        file_root: String,
        listen: &str,
        token: Option<String>,
        token_name: String,
        unauthenticated_observer: bool,
        extra_args: Vec<String>,
        lock_owner: String,
        start_timeout: f64,
        scpi_password: Option<String>,
    ) -> PyResult<Self> {
        let listen = listen.parse().map_err(|error| {
            PyValueError::new_err(format!("listen must be an IP address and port: {error}"))
        })?;
        let start_timeout = Duration::try_from_secs_f64(start_timeout)
            .map_err(|error| PyValueError::new_err(format!("invalid timeout: {error}")))?;
        let deployment = ServerDeployment {
            remote_path,
            file_root,
            listen,
            token,
            token_name,
            unauthenticated_observer,
            scpi_password,
            extra_args,
            lock_owner,
            reclaim_stale_lock: false,
            start_timeout,
        };
        deployment
            .validate()
            .map_err(|error| PyValueError::new_err(format!("{error:#}")))?;
        Ok(Self { deployment })
    }

    /// Install qslib-server and wait for it to start.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// connection : QSConnection
    ///     SCPI connection to the instrument, with Controller access.
    /// binary : bytes
    ///     Contents of the qslib-server executable.
    /// server_host : str
    ///     Hostname or IP address used to check whether the server is ready.
    /// server_port : int
    ///     Port used to check whether the server is ready.
    ///
    /// Returns
    /// -------
    /// bool
    ///     ``True`` if the new server was installed and started. ``False``
    ///     if a server was already ready when checked under the deployment
    ///     lock and the installation was left unchanged.
    ///
    /// Raises
    /// ------
    /// ServerDeploymentError
    ///     If deployment fails. The exception arguments are
    ///     ``(code, message, details)``.
    ///
    /// Notes
    /// -----
    /// A Python interrupt does not cancel an in-progress deployment.
    fn deploy(
        &self,
        py: Python<'_>,
        connection: &PyQSConnection,
        binary: Vec<u8>,
        server_host: &str,
        server_port: u16,
    ) -> PyResult<bool> {
        let client = ServerClient::new(server_host, server_port, self.deployment.token.clone());
        let sha256 = sha256_hex(&binary);
        let conn = &connection.conn;
        let deployment = &self.deployment;
        let result = py.detach(|| {
            connection
                .rt
                .block_on(deployment.install_and_launch(conn, &client, &binary, &sha256, None))
        });
        match result {
            Ok(DeployOutcome::Deployed) => Ok(true),
            Ok(DeployOutcome::AlreadyRunning) => Ok(false),
            Err(error) => Err(deployment_error(py, error)),
        }
    }

    /// Stop the qslib-server process recorded in ``<remote_path>.pid``.
    ///
    /// *LLM-written.*
    ///
    /// Parameters
    /// ----------
    /// connection : QSConnection
    ///     SCPI connection to the instrument, with Controller access.
    /// remote_path : str
    ///     Path to the server executable on the instrument.
    ///
    /// Raises
    /// ------
    /// ServerDeploymentError
    ///     If the server cannot be stopped safely. The error code is
    ///     ``"stop_failed"``.
    ///
    /// Notes
    /// -----
    /// The process is signalled only if it matches the PID and start time
    /// recorded in the file and was started from ``remote_path``. If the
    /// recorded process has already exited, the call succeeds.
    #[staticmethod]
    fn stop(py: Python<'_>, connection: &PyQSConnection, remote_path: &str) -> PyResult<()> {
        let conn = &connection.conn;
        let result = py.detach(|| {
            connection
                .rt
                .block_on(stop_recorded_server(conn, remote_path))
        });
        result.map_err(|error| {
            ServerDeploymentError::new_err((
                "stop_failed",
                format!("{error:#}"),
                PyDict::new(py).unbind(),
            ))
        })
    }
}

fn deployment_error(py: Python<'_>, error: DeploymentError) -> PyErr {
    let details = PyDict::new(py);
    let (code, message) = match &error {
        DeploymentError::Locked { lock, owner } => {
            let _ = details.set_item("lock", lock);
            let _ = details.set_item("owner", owner);
            ("deployment_locked", error.to_string())
        }
        DeploymentError::RollbackIncomplete { lock, .. } => {
            let _ = details.set_item("lock", lock);
            ("deployment_rollback_failed", error.to_string())
        }
        DeploymentError::LockRelease { lock, deployed, .. } => {
            let _ = details.set_item("lock", lock);
            let _ = details.set_item("deployed", deployed);
            ("deployment_cleanup_failed", error.to_string())
        }
        DeploymentError::Other(source) => ("deployment_failed", format!("{source:#}")),
    };
    ServerDeploymentError::new_err((code, message, details.unbind()))
}
