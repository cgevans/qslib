use std::{collections::VecDeque, future::Future, io::Write, marker::PhantomData, time::Duration};

use log::warn;
use thiserror::Error;

#[cfg(feature = "python")]
use pyo3::prelude::*;

use crate::{
    com::{QSConnection, QSConnectionError, ResponseReceiver, SendCommandError},
    parser::{ArgMap, Command, ErrorResponse, MessageResponse, OkResponse, ParseError, Value},
};

pub struct CommandReceiver<T: TryFrom<OkResponse>, E: From<ErrorResponse>> {
    pub message_content: Vec<u8>,
    pub response: ResponseReceiver,
    pub response_type: PhantomData<T>,
    pub error_type: PhantomData<E>,
}

#[derive(Debug, Error)]
pub enum OkParseError {
    #[error("Unexpected values: {1} ({0:?})")]
    UnexpectedValues(OkResponse, String),
    #[error("Parse error: {0:?}")]
    ParseError(#[from] ParseError),
}

#[derive(Debug, Error)]
pub enum ReceiveOkResponseError {
    #[error("Connection closed.")]
    ConnectionClosed,
    #[error("OK response parsing error: {0:?}")]
    ResponseParsingError(#[from] OkParseError),
    #[error("Unexpected message response: {0:?}")]
    UnexpectedMessage(crate::parser::LogMessage),
    #[error("Timeout waiting for response")]
    Timeout,
}

#[derive(Debug, Error)]
pub enum ReceiveNextResponseError {
    #[error("Connection closed.")]
    ConnectionClosed,
    #[error("Unexpected OK response.")]
    UnexpectedOk(OkResponse),
    #[error("Unexpected error response.")]
    UnexpectedError(ErrorResponse),
    #[error("Unexpected message response: {0:?}")]
    UnexpectedMessage(crate::parser::LogMessage),
    #[error("Timeout waiting for response")]
    Timeout,
}

impl<T: TryFrom<OkResponse, Error = OkParseError>, E: From<ErrorResponse>> CommandReceiver<T, E> {
    pub async fn receive_response(&mut self) -> Result<Result<T, E>, ReceiveOkResponseError> {
        match self.response.get_response().await? {
            Ok(ok) => Ok(Ok(ok.try_into()?)),
            Err(error) => Ok(Err(error.into())),
        }
    }

    pub async fn receive_response_with_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Result<T, E>, ReceiveOkResponseError> {
        match self.response.get_response_with_timeout(timeout).await? {
            Ok(ok) => Ok(Ok(ok.try_into()?)),
            Err(error) => Ok(Err(error.into())),
        }
    }

    pub async fn receive_next(&mut self) -> Result<Result<(), E>, ReceiveNextResponseError> {
        match self.response.recv_initial().await {
            Err(ReceiveOkResponseError::Timeout) => Err(ReceiveNextResponseError::Timeout),
            Err(_) => Err(ReceiveNextResponseError::ConnectionClosed),
            Ok(MessageResponse::CommandError { error, .. }) => Ok(Err(error.into())),
            Ok(MessageResponse::Next { .. }) => Ok(Ok(())),
            Ok(MessageResponse::Ok { message, .. } | MessageResponse::Warning { message, .. }) => {
                Err(ReceiveNextResponseError::UnexpectedOk(message))
            }
            Ok(MessageResponse::Message(message)) => {
                Err(ReceiveNextResponseError::UnexpectedMessage(message))
            }
        }
    }
}

pub trait CommandBuilder: Clone + Send + Sync {
    const COMMAND: &'static [u8];
    fn args(&self) -> Option<Vec<Value>> {
        None
    }
    fn options(&self) -> Option<ArgMap> {
        None
    }
    fn write_command(&self, bytes: &mut impl Write) -> Result<(), QSConnectionError> {
        bytes.write_all(Self::COMMAND)?;
        if let Some(options) = self.options() {
            for (key, value) in options {
                bytes.write_all(b" -")?;
                bytes.write_all(key.as_bytes())?;
                bytes.write_all(b"=")?;
                value.write_bytes(bytes)?;
            }
        }
        if let Some(args) = self.args() {
            for arg in args {
                bytes.write_all(b" ")?;
                arg.write_bytes(bytes)?;
            }
        }
        Ok(())
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut v = Vec::new();
        self.write_command(&mut v).unwrap();
        v
    }

    // fn command(&self) -> Command {
    //     let mut c = Command::raw(Self::COMMAND);
    //     if let Some(args) = self.args() {
    //         for arg in args {
    //             c = c.with_arg(arg);
    //         }
    //     }
    //     if let Some(options) = self.options() {
    //         for (key, value) in options {
    //             c = c.with_option(&key, value);
    //         }
    //     }
    //     c
    // }

    type Response: TryFrom<OkResponse>;
    type Error: From<ErrorResponse>;
    // fn send(&self) -> impl Future<Output = Result<CommandReceiver<Self::Response>, QSConnectionError>> + Send;
    fn send(
        self,
        connection: &QSConnection,
    ) -> impl Future<Output = Result<CommandReceiver<Self::Response, Self::Error>, SendCommandError>>
           + Send {
        let content = self.to_bytes();
        let r = connection.send_command(self);
        async move {
            let r = r.await?;
            Ok(CommandReceiver {
                message_content: content,
                response: r,
                response_type: PhantomData,
                error_type: PhantomData,
            })
        }
    }
}

impl TryFrom<OkResponse> for () {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        if value.args.is_empty() && value.options.is_empty() {
            Ok(())
        } else {
            Err(OkParseError::UnexpectedValues(
                value,
                "response should have been empty".to_string(),
            ))
        }
    }
}

#[derive(Debug, Clone)]
pub struct Subscribe {
    pub topics: Vec<String>,
    pub timestamp: bool,
}

impl Subscribe {
    pub fn topic(topic: &str) -> Self {
        Self {
            topics: vec![topic.to_string()],
            timestamp: false,
        }
    }

    pub fn topics(topics: &[&str]) -> Self {
        Self {
            topics: topics.iter().map(|t| t.to_string()).collect(),
            timestamp: false,
        }
    }

    pub fn with_timestamp(mut self, timestamp: bool) -> Self {
        self.timestamp = timestamp;
        self
    }
}

impl CommandBuilder for Subscribe {
    const COMMAND: &'static [u8] = b"SUBS+";
    type Response = ();
    type Error = ErrorResponse;
    fn args(&self) -> Option<Vec<Value>> {
        Some(self.topics.iter().map(|t| t.clone().into()).collect())
    }
    fn options(&self) -> Option<ArgMap> {
        if self.timestamp {
            let mut opts = ArgMap::new();
            opts.insert("timestamp", Value::Bool(true));
            Some(opts)
        } else {
            None
        }
    }
}

/// InstrumentServer connection access level: ``Guest``, ``Observer``,
/// ``Controller`` or ``Administrator``, in increasing order.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "python", pyclass(frozen, module = "qslib._qslib"))]
pub enum AccessLevel {
    Guest,
    Observer,
    Controller,
    Administrator,
    Full,
}

impl AccessLevel {
    fn order(&self) -> u8 {
        match self {
            AccessLevel::Guest => 0,
            AccessLevel::Observer => 1,
            AccessLevel::Controller => 2,
            AccessLevel::Administrator => 3,
            AccessLevel::Full => 4,
        }
    }
}

impl PartialOrd for AccessLevel {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for AccessLevel {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.order().cmp(&other.order())
    }
}

impl From<AccessLevel> for String {
    fn from(level: AccessLevel) -> Self {
        match level {
            AccessLevel::Guest => "Guest".to_string(),
            AccessLevel::Observer => "Observer".to_string(),
            AccessLevel::Controller => "Controller".to_string(),
            AccessLevel::Administrator => "Administrator".to_string(),
            AccessLevel::Full => "Full".to_string(),
        }
    }
}

impl TryFrom<String> for AccessLevel {
    type Error = ();
    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.to_lowercase().as_str() {
            "guest" => Ok(AccessLevel::Guest),
            "observer" => Ok(AccessLevel::Observer),
            "controller" => Ok(AccessLevel::Controller),
            "administrator" => Ok(AccessLevel::Administrator),
            "full" => Ok(AccessLevel::Full),
            _ => Err(()),
        }
    }
}

impl TryFrom<OkResponse> for AccessLevel {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        // QS6 Pro reports `-level=...`; other machines report it positionally.
        let level = if let Some(level) = value.options.get("level").cloned() {
            level.try_into_string()?
        } else if let Some(arg) = value.args.first() {
            arg.clone().try_into_string()?
        } else {
            return Err(OkParseError::UnexpectedValues(
                value,
                "missing access level argument".to_string(),
            ));
        };
        AccessLevel::try_from(level).map_err(|_| {
            OkParseError::UnexpectedValues(value, "unexpected access level".to_string())
        })
    }
}

#[cfg(feature = "python")]
impl AccessLevel {
    fn extract_comparable(other: &Bound<'_, pyo3::PyAny>) -> PyResult<AccessLevel> {
        if let Ok(level) = other.extract::<AccessLevel>() {
            return Ok(level);
        }
        if let Ok(s) = other.extract::<String>() {
            if let Ok(level) = AccessLevel::try_from(s) {
                return Ok(level);
            }
        }
        Err(pyo3::exceptions::PyValueError::new_err(format!(
            "Cannot compare AccessLevel with {:?}",
            other
        )))
    }
}

#[cfg(feature = "python")]
#[pymethods]
impl AccessLevel {
    #[new]
    fn py_new(value: &Bound<'_, pyo3::PyAny>) -> PyResult<Self> {
        // Allow constructing from an existing AccessLevel (idempotent)
        if let Ok(level) = value.extract::<AccessLevel>() {
            return Ok(level);
        }
        // Allow constructing from a string
        if let Ok(s) = value.extract::<String>() {
            return AccessLevel::try_from(s).map_err(|_| {
                pyo3::exceptions::PyValueError::new_err(format!("Invalid access level: {}", value))
            });
        }
        Err(pyo3::exceptions::PyValueError::new_err(format!(
            "Invalid access level: {:?}",
            value
        )))
    }

    fn __str__(&self) -> String {
        String::from(self.clone())
    }

    fn __repr__(&self) -> String {
        format!("AccessLevel.{}", String::from(self.clone()))
    }

    fn __lt__(&self, other: &Bound<'_, pyo3::PyAny>) -> PyResult<bool> {
        let other_level = Self::extract_comparable(other)?;
        Ok(self.order() < other_level.order())
    }

    fn __le__(&self, other: &Bound<'_, pyo3::PyAny>) -> PyResult<bool> {
        let other_level = Self::extract_comparable(other)?;
        Ok(self.order() <= other_level.order())
    }

    fn __gt__(&self, other: &Bound<'_, pyo3::PyAny>) -> PyResult<bool> {
        let other_level = Self::extract_comparable(other)?;
        Ok(self.order() > other_level.order())
    }

    fn __ge__(&self, other: &Bound<'_, pyo3::PyAny>) -> PyResult<bool> {
        let other_level = Self::extract_comparable(other)?;
        Ok(self.order() >= other_level.order())
    }

    fn __eq__(&self, other: &Bound<'_, pyo3::PyAny>) -> PyResult<bool> {
        if let Ok(other_level) = other.extract::<AccessLevel>() {
            return Ok(self == &other_level);
        }
        if let Ok(s) = other.extract::<String>() {
            if let Ok(other_level) = AccessLevel::try_from(s) {
                return Ok(self == &other_level);
            }
        }
        Ok(false)
    }

    fn __hash__(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }

    #[getter]
    fn value(&self) -> String {
        String::from(self.clone())
    }
}

impl From<AccessLevel> for Value {
    fn from(level: AccessLevel) -> Self {
        Value::String(level.into())
    }
}

#[derive(Debug, Clone)]
pub struct AccessLevelSet {
    pub level: AccessLevel,
    pub exclusive: bool,
    pub stealth: bool,
}

impl AccessLevelSet {
    pub fn new(level: AccessLevel) -> Self {
        Self {
            level,
            exclusive: false,
            stealth: false,
        }
    }

    pub fn with_exclusive(mut self, exclusive: bool) -> Self {
        self.exclusive = exclusive;
        self
    }

    pub fn with_stealth(mut self, stealth: bool) -> Self {
        self.stealth = stealth;
        self
    }
}

impl CommandBuilder for AccessLevelSet {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"ACC";
    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![self.level.clone().into()])
    }
    fn options(&self) -> Option<ArgMap> {
        let mut opts = ArgMap::new();
        opts.insert("exclusive", Value::Bool(self.exclusive));
        opts.insert("stealth", Value::Bool(self.stealth));
        Some(opts)
    }
}

#[derive(Debug, Clone)]
pub struct AccessLevelQuery;

impl CommandBuilder for AccessLevelQuery {
    type Response = AccessLevel;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"ACC?";
}

/// The full stateful SCPI access tuple returned by `ACC?`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessState {
    pub level: AccessLevel,
    pub exclusive: bool,
    pub stealth: bool,
}

impl TryFrom<OkResponse> for AccessState {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        let level = AccessLevel::try_from(value.clone())?;
        let bool_option = |name: &str| -> Result<bool, OkParseError> {
            match value.options.get(name) {
                Some(v) => v.clone().try_into_bool().map_err(|e| {
                    OkParseError::UnexpectedValues(
                        value.clone(),
                        format!("invalid {name} access flag: {e}"),
                    )
                }),
                None => Ok(false),
            }
        };
        Ok(Self {
            level,
            exclusive: bool_option("exclusive")?,
            stealth: bool_option("stealth")?,
        })
    }
}

/// Query the complete access tuple rather than only its level.
#[derive(Debug, Clone)]
pub struct AccessStateQuery;

impl CommandBuilder for AccessStateQuery {
    type Response = AccessState;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"ACC?";
}

/// Query the server for a 6-digit random authentication key.
///
/// Requires Controller or higher access. The key is valid for 10 minutes
/// and grants Administrator access when used with the AUTH challenge-response.
/// Only one key is active at a time; calling this again before expiry returns
/// the same key.
#[derive(Debug, Clone)]
pub struct RandomKeyQuery;

/// The 6-digit random key returned by RAND?.
#[derive(Debug, Clone)]
pub struct RandomKey(pub String);

impl TryFrom<OkResponse> for RandomKey {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        let key = value
            .args
            .first()
            .ok_or_else(|| {
                OkParseError::UnexpectedValues(value.clone(), "missing random key".to_string())
            })?
            .to_string();
        Ok(RandomKey(key))
    }
}

impl CommandBuilder for RandomKeyQuery {
    type Response = RandomKey;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"RAND?";
}

#[derive(Debug, Clone)]

pub struct Unsubscribe(pub String);

impl CommandBuilder for Unsubscribe {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"UNS";
    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![self.0.clone().into()])
    }
}

impl Unsubscribe {
    pub fn topic(topic: &str) -> Self {
        Self(topic.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PowerStatus {
    On,
    Off,
}

#[derive(Debug, Clone)]
pub struct PowerQuery;

impl CommandBuilder for PowerQuery {
    type Response = PowerStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"POW?";
}

impl TryFrom<OkResponse> for PowerStatus {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        match value.args.first() {
            Some(Value::String(s)) if s.to_uppercase() == "ON" => Ok(PowerStatus::On),
            Some(Value::String(s)) if s.to_uppercase() == "OFF" => Ok(PowerStatus::Off),
            Some(Value::Bool(true)) => Ok(PowerStatus::On),
            Some(Value::Bool(false)) => Ok(PowerStatus::Off),
            _ => Err(OkParseError::UnexpectedValues(
                value,
                "response should have been ON or OFF".to_string(),
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PowerSet(pub PowerStatus);

impl CommandBuilder for PowerSet {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"POW";
    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![self.0.into()])
    }
}

impl PowerSet {
    pub fn on() -> Self {
        Self(PowerStatus::On)
    }

    pub fn off() -> Self {
        Self(PowerStatus::Off)
    }

    pub fn set(power: impl Into<PowerStatus>) -> Self {
        Self(power.into())
    }
}

impl From<PowerStatus> for Value {
    fn from(power: PowerStatus) -> Self {
        match power {
            PowerStatus::On => Value::String("ON".to_string()),
            PowerStatus::Off => Value::String("OFF".to_string()),
        }
    }
}

impl From<PowerStatus> for bool {
    fn from(power: PowerStatus) -> Self {
        match power {
            PowerStatus::On => true,
            PowerStatus::Off => false,
        }
    }
}

impl From<bool> for PowerStatus {
    fn from(value: bool) -> Self {
        if value {
            PowerStatus::On
        } else {
            PowerStatus::Off
        }
    }
}

impl From<PowerSet> for Command {
    fn from(command: PowerSet) -> Self {
        Command::new("POW").with_arg(match command.0 {
            PowerStatus::On => "ON",
            PowerStatus::Off => "OFF",
        })
    }
}

/// Color of the front-panel status LED.
///
/// The status LED is the machine's indicator light, distinct from the optical
/// excitation lamp. The seven colors and their numeric codes match the firmware
/// (`statusled.mod`): RED=1, GREEN=2, BLUE=3, YELLOW=4, CYAN=5, MAGENTA=6, WHITE=7.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "python", pyclass(frozen, module = "qslib._qslib"))]
pub enum StatusLedColor {
    Red,
    Green,
    Blue,
    Yellow,
    Cyan,
    Magenta,
    White,
}

impl StatusLedColor {
    /// Numeric color code used by the firmware `StatusLED:ColorType` register.
    pub fn number(&self) -> u8 {
        match self {
            StatusLedColor::Red => 1,
            StatusLedColor::Green => 2,
            StatusLedColor::Blue => 3,
            StatusLedColor::Yellow => 4,
            StatusLedColor::Cyan => 5,
            StatusLedColor::Magenta => 6,
            StatusLedColor::White => 7,
        }
    }

    /// Uppercase name, as used in the SCPI verb (`LED:<NAME>ON`) and returned by `LED:COLor?`.
    pub fn name(&self) -> &'static str {
        match self {
            StatusLedColor::Red => "RED",
            StatusLedColor::Green => "GREEN",
            StatusLedColor::Blue => "BLUE",
            StatusLedColor::Yellow => "YELLOW",
            StatusLedColor::Cyan => "CYAN",
            StatusLedColor::Magenta => "MAGENTA",
            StatusLedColor::White => "WHITE",
        }
    }
}

impl TryFrom<&str> for StatusLedColor {
    type Error = ();
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value.to_lowercase().as_str() {
            "red" => Ok(StatusLedColor::Red),
            "green" => Ok(StatusLedColor::Green),
            "blue" => Ok(StatusLedColor::Blue),
            "yellow" => Ok(StatusLedColor::Yellow),
            "cyan" => Ok(StatusLedColor::Cyan),
            "magenta" => Ok(StatusLedColor::Magenta),
            "white" => Ok(StatusLedColor::White),
            _ => Err(()),
        }
    }
}

impl From<StatusLedColor> for String {
    fn from(color: StatusLedColor) -> Self {
        color.name().to_string()
    }
}

/// Mode of the status LED: solid on, off, or blinking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "python", pyclass(frozen, module = "qslib._qslib"))]
pub enum StatusLedMode {
    On,
    Off,
    Blink,
}

impl StatusLedMode {
    /// Suffix used in the SCPI verb (`LED:<COLOR><NAME>`).
    pub fn name(&self) -> &'static str {
        match self {
            StatusLedMode::On => "ON",
            StatusLedMode::Off => "OFF",
            StatusLedMode::Blink => "BLINK",
        }
    }
}

impl TryFrom<&str> for StatusLedMode {
    type Error = ();
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        // Accept both the SCPI words and the parser's boolean-normalized forms
        // (`LED:STATus?` returns e.g. `BLUE true` / `- false`; `BLINK` passes through).
        match value.to_lowercase().as_str() {
            "on" | "true" | "yes" | "1" => Ok(StatusLedMode::On),
            "off" | "false" | "no" | "0" => Ok(StatusLedMode::Off),
            "blink" => Ok(StatusLedMode::Blink),
            _ => Err(()),
        }
    }
}

impl From<StatusLedMode> for String {
    fn from(mode: StatusLedMode) -> Self {
        mode.name().to_string()
    }
}

/// Set the status LED to a color and mode.
///
/// Uses the low-level per-color verbs (`LED:GREENON`, `LED:GREENBLINK`,
/// `LED:GREENOFF`), which are unrestricted — unlike the `LED:<COLOR>:ON` form,
/// they set/clear any color including red.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "python", pyclass(frozen, get_all, module = "qslib._qslib"))]
pub struct StatusLedSet {
    pub color: StatusLedColor,
    pub mode: StatusLedMode,
}

impl StatusLedSet {
    pub fn new(color: StatusLedColor, mode: StatusLedMode) -> Self {
        Self { color, mode }
    }

    /// The SCPI command string, e.g. `LED:GREENON`.
    pub fn scpi_command(&self) -> String {
        format!("LED:{}{}", self.color.name(), self.mode.name())
    }
}

impl CommandBuilder for StatusLedSet {
    type Response = ();
    type Error = ErrorResponse;
    // Placeholder: the real verb is color-dependent and emitted by write_command.
    // Response routing is by message ident, not by COMMAND, so this is safe.
    const COMMAND: &'static [u8] = b"LED";
    fn write_command(&self, bytes: &mut impl Write) -> Result<(), QSConnectionError> {
        bytes.write_all(self.scpi_command().as_bytes())?;
        Ok(())
    }
}

/// Current color and mode of the status LED (from `LED:STATus?`).
///
/// `color` is `None` when the LED is off (the firmware reports the color as `-`).
#[derive(Debug, Clone)]
#[cfg_attr(feature = "python", pyclass(frozen, get_all, module = "qslib._qslib"))]
pub struct StatusLedState {
    pub color: Option<StatusLedColor>,
    pub mode: StatusLedMode,
}

impl StatusLedState {
    /// The SCPI query for status LED state.
    pub const COMMAND: &'static [u8] = b"LED:STATus?";

    /// Build from the two response tokens `<color> <mode>`.
    fn from_tokens(tokens: &[String]) -> Result<Self, String> {
        let color = match tokens.first() {
            Some(c) if c == "-" => None,
            Some(c) => Some(
                StatusLedColor::try_from(c.as_str())
                    .map_err(|_| format!("unexpected status LED color: {}", c))?,
            ),
            None => return Err("missing status LED color".to_string()),
        };
        let mode = tokens
            .get(1)
            .ok_or_else(|| "missing status LED mode".to_string())?;
        let mode = StatusLedMode::try_from(mode.as_str())
            .map_err(|_| format!("unexpected status LED mode: {}", mode))?;
        Ok(StatusLedState { color, mode })
    }

    /// Parse a raw `LED:STATus?` response body (e.g. `b"BLUE true"`).
    pub fn parse(response: &[u8]) -> Result<Self, OkParseError> {
        let empty = || OkResponse {
            args: vec![],
            options: ArgMap::new(),
        };
        let s = std::str::from_utf8(response).map_err(|e| {
            OkParseError::UnexpectedValues(empty(), format!("invalid UTF-8: {}", e))
        })?;
        let tokens = shell_words::split(s)
            .map_err(|e| OkParseError::UnexpectedValues(empty(), format!("split error: {}", e)))?;
        Self::from_tokens(&tokens).map_err(|m| OkParseError::UnexpectedValues(empty(), m))
    }
}

impl TryFrom<OkResponse> for StatusLedState {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        let tokens: Vec<String> = value.args.iter().map(|v| v.to_string()).collect();
        Self::from_tokens(&tokens).map_err(|m| OkParseError::UnexpectedValues(value.clone(), m))
    }
}

impl std::fmt::Display for StatusLedState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.color {
            Some(c) => write!(
                f,
                "StatusLedState(color={}, mode={})",
                c.name(),
                self.mode.name()
            ),
            None => write!(f, "StatusLedState(color=None, mode={})", self.mode.name()),
        }
    }
}

/// Query the status LED state.
#[derive(Debug, Clone)]
pub struct StatusLedQuery;

impl CommandBuilder for StatusLedQuery {
    type Response = StatusLedState;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"LED:STATus?";
}

#[cfg(feature = "python")]
fn extract_status_led_color(obj: &Bound<'_, pyo3::PyAny>) -> PyResult<StatusLedColor> {
    if let Ok(c) = obj.extract::<StatusLedColor>() {
        return Ok(c);
    }
    if let Ok(s) = obj.extract::<String>() {
        if let Ok(c) = StatusLedColor::try_from(s.as_str()) {
            return Ok(c);
        }
    }
    Err(pyo3::exceptions::PyValueError::new_err(format!(
        "Invalid status LED color: {:?}",
        obj
    )))
}

#[cfg(feature = "python")]
fn extract_status_led_mode(obj: &Bound<'_, pyo3::PyAny>) -> PyResult<StatusLedMode> {
    if let Ok(m) = obj.extract::<StatusLedMode>() {
        return Ok(m);
    }
    if let Ok(s) = obj.extract::<String>() {
        if let Ok(m) = StatusLedMode::try_from(s.as_str()) {
            return Ok(m);
        }
    }
    Err(pyo3::exceptions::PyValueError::new_err(format!(
        "Invalid status LED mode: {:?}",
        obj
    )))
}

#[cfg(feature = "python")]
#[pymethods]
impl StatusLedColor {
    #[new]
    fn py_new(value: &Bound<'_, pyo3::PyAny>) -> PyResult<Self> {
        extract_status_led_color(value)
    }

    fn __str__(&self) -> String {
        self.name().to_string()
    }

    fn __repr__(&self) -> String {
        format!("StatusLedColor.{}", self.name())
    }

    fn __eq__(&self, other: &Bound<'_, pyo3::PyAny>) -> bool {
        if let Ok(c) = other.extract::<StatusLedColor>() {
            return self == &c;
        }
        false
    }

    fn __hash__(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }

    #[getter]
    fn value(&self) -> String {
        self.name().to_string()
    }

    #[getter]
    fn get_number(&self) -> u8 {
        self.number()
    }
}

#[cfg(feature = "python")]
#[pymethods]
impl StatusLedMode {
    #[new]
    fn py_new(value: &Bound<'_, pyo3::PyAny>) -> PyResult<Self> {
        extract_status_led_mode(value)
    }

    fn __str__(&self) -> String {
        self.name().to_string()
    }

    fn __repr__(&self) -> String {
        format!("StatusLedMode.{}", self.name())
    }

    fn __eq__(&self, other: &Bound<'_, pyo3::PyAny>) -> bool {
        if let Ok(m) = other.extract::<StatusLedMode>() {
            return self == &m;
        }
        false
    }

    fn __hash__(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }

    #[getter]
    fn value(&self) -> String {
        self.name().to_string()
    }
}

#[cfg(feature = "python")]
#[pymethods]
impl StatusLedSet {
    #[new]
    fn py_new(color: &Bound<'_, pyo3::PyAny>, mode: &Bound<'_, pyo3::PyAny>) -> PyResult<Self> {
        Ok(Self {
            color: extract_status_led_color(color)?,
            mode: extract_status_led_mode(mode)?,
        })
    }

    /// The SCPI command string, e.g. `"LED:GREENON"`.
    #[pyo3(name = "command_string")]
    fn py_command_string(&self) -> String {
        self.scpi_command()
    }

    fn __repr__(&self) -> String {
        format!(
            "StatusLedSet(color={}, mode={})",
            self.color.name(),
            self.mode.name()
        )
    }
}

#[cfg(feature = "python")]
#[pymethods]
impl StatusLedState {
    #[staticmethod]
    fn from_bytes(response: &[u8]) -> PyResult<Self> {
        Self::parse(response).map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("{}", e)))
    }

    #[staticmethod]
    fn command() -> &'static [u8] {
        Self::COMMAND
    }

    fn __repr__(&self) -> String {
        self.to_string()
    }

    fn __str__(&self) -> String {
        self.to_string()
    }
}

// '-RunMode=- -Step=- -RunTitle=- -Cycle=- -Stage=-'
#[derive(Debug, Clone)]
pub struct RunProgress {
    pub run_mode: String,
    pub step: String,
    pub run_title: String,
    pub cycle: String,
    /// Raw stage token reported by the machine.
    pub stage: String,
}

impl RunProgress {
    /// True when the machine reports none of the stage, cycle and step (each
    /// is `-`). The instrument clears the stage and cycle at the end of every
    /// stage, and the step at the end of every step, so during a run this is
    /// the case before the first stage, between stages, after the last stage
    /// while the run finishes, and while an aborted run is cleaned up.
    pub fn reports_no_stage(&self) -> bool {
        self.stage == "-" && self.cycle == "-" && self.step == "-"
    }
}

#[derive(Debug)]
pub enum PossibleRunProgress {
    Running(RunProgress),
    NotRunning(RunProgress),
}

impl TryFrom<OkResponse> for PossibleRunProgress {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        let rp = RunProgress {
            run_mode: value
                .options
                .get("RunMode")
                .ok_or_else(|| {
                    OkParseError::UnexpectedValues(value.clone(), "missing RunMode".to_string())
                })?
                .to_string(),
            step: value
                .options
                .get("Step")
                .ok_or_else(|| {
                    OkParseError::UnexpectedValues(value.clone(), "missing Step".to_string())
                })?
                .to_string(),
            run_title: value
                .options
                .get("RunTitle")
                .ok_or_else(|| {
                    OkParseError::UnexpectedValues(value.clone(), "missing RunTitle".to_string())
                })?
                .to_string(),
            cycle: value
                .options
                .get("Cycle")
                .ok_or_else(|| {
                    OkParseError::UnexpectedValues(value.clone(), "missing Cycle".to_string())
                })?
                .to_string(),
            stage: value
                .options
                .get("Stage")
                .ok_or_else(|| {
                    OkParseError::UnexpectedValues(value.clone(), "missing Stage".to_string())
                })?
                .to_string(),
        };

        // At the end of a run the instrument clears the run title before the
        // run mode, so for a moment the reply has a run mode and no title.
        if rp.run_title == "-" {
            return Ok(PossibleRunProgress::NotRunning(rp));
        }
        if rp.run_mode == "-" {
            if rp.step != "-" || rp.cycle != "-" || rp.stage != "-" {
                warn!("Not running but some fields were not empty: {:?}", value);
            }
            return Ok(PossibleRunProgress::NotRunning(rp));
        }

        if !value.args.is_empty() {
            return Err(OkParseError::UnexpectedValues(
                value,
                "unexpected arguments".to_string(),
            ));
        }
        for (key, _) in value.options.iter() {
            if !["RunMode", "Step", "RunTitle", "Cycle", "Stage"].contains(&key.as_str()) {
                return Err(OkParseError::UnexpectedValues(
                    value.clone(),
                    format!("unexpected option {}", key),
                ));
            }
        }

        Ok(PossibleRunProgress::Running(rp))
    }
}

#[derive(Debug, Clone)]
pub struct RunProgressQuery;

impl CommandBuilder for RunProgressQuery {
    type Response = PossibleRunProgress;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"RUN?";
}

impl From<RunProgressQuery> for Command {
    fn from(_command: RunProgressQuery) -> Self {
        Command::new("RunProgress?")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DrawerStatus {
    Closed,
    Open,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoverPosition {
    Up,
    Down,
    Unknown,
}

#[derive(Debug, Clone)]
pub struct CoverPositionQuery;

impl CommandBuilder for CoverPositionQuery {
    type Response = CoverPosition;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"eng?";
}

impl TryFrom<OkResponse> for CoverPosition {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        let first = match value.args.first() {
            Some(v) => v,
            None => return Ok(CoverPosition::Unknown),
        };
        // The parser may interpret "On"/"Off" as Bool(true)/Bool(false)
        let position_str = match first {
            Value::String(s) => s.to_lowercase(),
            Value::Bool(true) => "on".to_string(),
            Value::Bool(false) => "off".to_string(),
            other => other.to_string().to_lowercase(),
        };
        match position_str.as_str() {
            "up" | "on" => Ok(CoverPosition::Up),
            "down" | "off" => Ok(CoverPosition::Down),
            _ => {
                warn!("Unexpected cover position: {}", position_str);
                Ok(CoverPosition::Unknown)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct CoverHeatStatus {
    pub on: bool,
    pub temperature: f64,
}

// drawer?
// OK drawer? Closed

impl TryFrom<OkResponse> for DrawerStatus {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        match value.args.first() {
            Some(Value::String(s)) if s == "Closed" => Ok(DrawerStatus::Closed),
            Some(Value::String(s)) if s == "Open" => Ok(DrawerStatus::Open),
            Some(Value::String(s)) if s == "Unknown" => Ok(DrawerStatus::Unknown),
            // The parser may interpret "Closed"/"Open" as booleans
            Some(Value::Bool(false)) => Ok(DrawerStatus::Closed),
            Some(Value::Bool(true)) => Ok(DrawerStatus::Open),
            _ => Err(OkParseError::UnexpectedValues(
                value.clone(),
                "unexpected drawer status".to_string(),
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct DrawerStatusQuery;

impl CommandBuilder for DrawerStatusQuery {
    type Response = DrawerStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"drawer?";
}

// cover?
// OK cover? UP 105.0

impl TryFrom<OkResponse> for CoverHeatStatus {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        let first = value.args.first().ok_or_else(|| {
            OkParseError::UnexpectedValues(
                value.clone(),
                "missing cover position argument".to_string(),
            )
        })?;
        // The parser may interpret "On"/"Off" as Bool(true)/Bool(false)
        let on = match first {
            Value::Bool(b) => *b,
            Value::String(s) => match s.to_lowercase().as_str() {
                "up" | "on" | "true" => true,
                "down" | "off" | "false" => false,
                _ => {
                    return Err(OkParseError::UnexpectedValues(
                        value.clone(),
                        "unexpected cover position".to_string(),
                    ))
                }
            },
            _ => {
                return Err(OkParseError::UnexpectedValues(
                    value.clone(),
                    "unexpected cover position type".to_string(),
                ))
            }
        };
        let temperature = value
            .args
            .get(1)
            .ok_or_else(|| {
                OkParseError::UnexpectedValues(
                    value.clone(),
                    "missing temperature argument".to_string(),
                )
            })?
            .clone()
            .try_into_f64()?;
        Ok(CoverHeatStatus { on, temperature })
    }
}

#[derive(Debug, Clone)]
pub struct CoverHeatStatusQuery;

impl CommandBuilder for CoverHeatStatusQuery {
    type Response = CoverHeatStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"cover?";
}

#[derive(Debug)]
pub struct QuickStatus {
    pub power: PowerStatus,
    pub drawer: DrawerStatus,
    pub cover: CoverHeatStatus,
    pub temperature_control: TemperatureControlStatus,
    pub sample_temperatures: Vec<f64>,
    pub block_temperatures: Vec<f64>,
    pub set_temperatures: SetTemperatures,
    pub runprogress: PossibleRunProgress,
}

impl TryFrom<OkResponse> for QuickStatus {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        const REQUIRED_ARGS: usize = 8;
        let args_len = value.args.len();
        if args_len < REQUIRED_ARGS {
            return Err(OkParseError::UnexpectedValues(
                value,
                format!("expected {} arguments, got {}", REQUIRED_ARGS, args_len),
            ));
        }

        let args = value.args.into_iter();
        let mut args_deque = args.into_iter().collect::<VecDeque<_>>();

        fn into_okresponse(value: Value) -> Result<OkResponse, OkParseError> {
            // Convert the value to a string for re-parsing as an OkResponse.
            // Bools need special handling since try_into_string doesn't cover them,
            // but the server may return "on"/"off"/"True"/"False" etc. which the
            // parser converts to Bool.
            let s = match value {
                Value::Bool(true) => "on".to_string(),
                Value::Bool(false) => "off".to_string(),
                other => other.try_into_string()?,
            };
            let x = OkResponse::try_from(s)?;
            Ok(x)
        }

        // We've already verified we have enough args, so these unwraps are safe
        let power = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;
        let drawer = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;
        let cover = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;
        let set_temperatures = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;
        let temperature_control = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;
        let sample_temperatures = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;
        let block_temperatures = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;
        let runprogress = into_okresponse(args_deque.pop_front().unwrap())?.try_into()?;

        Ok(QuickStatus {
            power,
            drawer,
            cover,
            temperature_control,
            sample_temperatures,
            block_temperatures,
            set_temperatures,
            runprogress,
        })
    }
}

impl std::fmt::Display for QuickStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Power: {:?}\nDrawer: {:?}\nCover: {:?}\nSample Temperatures: {:?}\nBlock Temperatures: {:?}",
            self.power,
            self.drawer,
            self.cover,
            self.sample_temperatures,
            self.block_temperatures,
        )
    }
}

impl QuickStatus {
    pub fn to_html(&self) -> String {
        format!(
            "<ul>
<li>Power: {:?} | Drawer: {:?} | Cover: {:?} ({:.1}°C)</li>
<li>Set Temperatures: {} {} Cover: {}</li>
<li>Current Temperatures - Sample: {} | Block: {}</li>
<li>Run Status: {}</li>
</ul>",
            self.power,
            self.drawer,
            {
                if self.cover.on {
                    "<span style=\"color: red\">on</span>"
                } else {
                    "<span style=\"color: blue\">off</span>"
                }
            },
            if self.cover.on {
                format!(
                    "<span style=\"color: red\">{:.1}</span>",
                    self.cover.temperature
                )
            } else {
                format!(
                    "<span style=\"color: gray\">{:.1}</span>",
                    self.cover.temperature
                )
            },
            self.set_temperatures
                .zones
                .iter()
                .zip(self.temperature_control.zones.iter())
                .enumerate()
                .map(|(i, (temp, enabled))| format!(
                    "Zone{}: {}{:.1}°C{}",
                    i + 1,
                    if *enabled { "<b>" } else { "<i>" },
                    temp,
                    if *enabled { "</b>" } else { "</i>" }
                ))
                .collect::<Vec<_>>()
                .join(" "),
            self.set_temperatures
                .fans
                .iter()
                .zip(self.temperature_control.fans.iter())
                .enumerate()
                .map(|(i, (temp, enabled))| format!(
                    "Fan{}: {}{:.1}°C{}",
                    i + 1,
                    if *enabled { "<b>" } else { "<i>" },
                    temp,
                    if *enabled { "</b>" } else { "</i>" }
                ))
                .collect::<Vec<_>>()
                .join(" "),
            if self.temperature_control.cover {
                format!("<b>{:.1}°C</b>", self.set_temperatures.cover)
            } else {
                format!("<i>{:.1}°C</i>", self.set_temperatures.cover)
            },
            self.sample_temperatures
                .iter()
                .map(|t| format!("{:.1}°C", t))
                .collect::<Vec<_>>()
                .join(", "),
            self.block_temperatures
                .iter()
                .map(|t| format!("{:.1}°C", t))
                .collect::<Vec<_>>()
                .join(", "),
            match &self.runprogress {
                PossibleRunProgress::Running(progress) => {
                    let escaped_title = progress
                        .run_title
                        .replace('&', "&amp;")
                        .replace('<', "&lt;")
                        .replace('>', "&gt;")
                        .replace('"', "&quot;");
                    if progress.reports_no_stage() {
                        format!("Running {}: no stage reported", escaped_title)
                    } else {
                        format!(
                            "Running {}: Stage {}, Cycle {}, Step {}",
                            escaped_title, progress.stage, progress.cycle, progress.step
                        )
                    }
                }
                PossibleRunProgress::NotRunning(_) => "Not Running".to_string(),
            }
        )
    }
}

#[derive(Debug, Clone)]
pub struct QuickStatusQuery;

impl CommandBuilder for QuickStatusQuery {
    type Response = QuickStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"RET $(POW?) $(drawer?) $(cover?) $(TBC:SETT?) $(TBC:CONT?) $(TBC:SampleTemperatures?) $(TBC:BlockTemperatures?) $(RunProgress?)";

    fn write_command(&self, bytes: &mut impl Write) -> Result<(), QSConnectionError> {
        bytes.write_all(Self::COMMAND)?;
        Ok(())
    }
}

// TBC:SETT?
// OK TBC:SETT? -Zone1=25.0 -Zone2=25.0 -Zone3=25.0 -Zone4=25.0 -Zone5=25.0 -Zone6=25.0 -Fan1=44.0 -Cover=30.0
#[derive(Debug, Clone)]
pub struct SetTemperaturesQuery;

#[derive(Debug, Clone)]
pub struct SetTemperatures {
    pub zones: Vec<f64>,
    pub fans: Vec<f64>,
    pub cover: f64,
}

impl TryFrom<OkResponse> for SetTemperatures {
    type Error = OkParseError;
    fn try_from(resp: OkResponse) -> Result<Self, Self::Error> {
        let mut zones = Vec::new();
        let mut fans = Vec::new();
        let mut cover = 0.0;

        for (key, value) in resp.options.iter() {
            if let Some(zone_num) = key.strip_prefix("Zone") {
                let zone_num = zone_num.parse::<usize>().map_err(|_| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Invalid zone number: {}", zone_num),
                    )
                })?;
                if zone_num != zones.len() + 1 {
                    return Err(OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Zone {} is out of range", zone_num),
                    ));
                }
                zones.push(value.clone().try_into_f64().map_err(|e| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Failed to parse zone temperature: {}", e),
                    )
                })?);
            } else if let Some(fan_num) = key.strip_prefix("Fan") {
                let fan_num = fan_num.parse::<usize>().map_err(|_| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Invalid fan number: {}", fan_num),
                    )
                })?;
                if fan_num != fans.len() + 1 {
                    return Err(OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Fan {} is out of range", fan_num),
                    ));
                }
                fans.push(value.clone().try_into_f64().map_err(|e| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Failed to parse fan temperature: {}", e),
                    )
                })?);
            } else if key == "Cover" {
                cover = value.clone().try_into_f64().map_err(|e| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Failed to parse cover temperature: {}", e),
                    )
                })?;
            }
        }

        Ok(SetTemperatures { zones, fans, cover })
    }
}

impl CommandBuilder for SetTemperaturesQuery {
    type Response = SetTemperatures;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"TBC:SETT?";
}
// TBC:SampleTemperatures?
// OK TBC:SampleTemperatures? 21.1804 21.1467 21.1609 21.1917 21.1596 21.1843

#[derive(Debug, Clone)]
pub struct SampleTemperaturesQuery;

impl CommandBuilder for SampleTemperaturesQuery {
    type Response = Vec<f64>;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"TBC:SampleTemperatures?";
}

// TBC:CONT?
// OK TBC:CONT? -Zone1=False -Zone2=False -Zone3=False -Zone4=False -Zone5=False -Zone6=False -Fan1=False -Cover=False

#[derive(Debug, Clone)]
pub struct TemperatureControlStatus {
    pub zones: Vec<bool>,
    pub fans: Vec<bool>,
    pub cover: bool,
}

impl TryFrom<OkResponse> for TemperatureControlStatus {
    type Error = OkParseError;
    fn try_from(resp: OkResponse) -> Result<Self, Self::Error> {
        let mut zones = Vec::new();
        let mut fans = Vec::new();
        let mut cover = false;

        for (key, value) in resp.options.iter() {
            if let Some(zone_num) = key.strip_prefix("Zone") {
                let zone_num = zone_num.parse::<usize>().map_err(|_| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Invalid zone number: {}", zone_num),
                    )
                })?;
                if zone_num != zones.len() + 1 {
                    return Err(OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Zone {} is out of range", zone_num),
                    ));
                }
                zones.push(value.clone().try_into_bool().map_err(|e| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Failed to parse zone control: {}", e),
                    )
                })?);
            } else if let Some(fan_num) = key.strip_prefix("Fan") {
                let fan_num = fan_num.parse::<usize>().map_err(|_| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Invalid fan number: {}", fan_num),
                    )
                })?;
                if fan_num != fans.len() + 1 {
                    return Err(OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Fan {} is out of range", fan_num),
                    ));
                }
                fans.push(value.clone().try_into_bool().map_err(|e| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Failed to parse fan control: {}", e),
                    )
                })?);
            } else if key == "Cover" {
                cover = value.clone().try_into_bool().map_err(|e| {
                    OkParseError::UnexpectedValues(
                        resp.clone(),
                        format!("Failed to parse cover control: {}", e),
                    )
                })?;
            }
        }

        Ok(TemperatureControlStatus { zones, fans, cover })
    }
}

#[derive(Debug, Clone)]
pub struct TemperatureControlStatusQuery;

impl CommandBuilder for TemperatureControlStatusQuery {
    type Response = TemperatureControlStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"TBC:CONT?";
}

#[derive(Debug, Clone)]
pub struct BlockTemperaturesQuery;

impl CommandBuilder for BlockTemperaturesQuery {
    type Response = Vec<f64>;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"TBC:BlockTemperatures?";
}

/// Query the number of temperature control zones.
///
/// The server returns the zone count dynamically (typically 6 for current
/// QuantStudio instruments). Use this instead of assuming `DEFAULT_NUM_ZONES`.
#[derive(Debug, Clone)]
pub struct ControlZonesQuery;

impl CommandBuilder for ControlZonesQuery {
    type Response = usize;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"TBC:ControlZones?";
}

impl TryFrom<OkResponse> for usize {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        value
            .args
            .first()
            .ok_or_else(|| {
                OkParseError::UnexpectedValues(value.clone(), "missing value".to_string())
            })?
            .clone()
            .try_into_i64()
            .map(|v| v as usize)
            .map_err(|e| OkParseError::UnexpectedValues(value, format!("expected integer: {}", e)))
    }
}

#[derive(Debug, Clone)]
pub struct AbortRun(pub String);

impl CommandBuilder for AbortRun {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"AbortRun";
    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![self.0.clone().into()])
    }
}

#[derive(Debug, Clone)]
pub struct StopRun(pub String);

impl CommandBuilder for StopRun {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"StopRun";
    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![self.0.clone().into()])
    }
}

/// Whether the current run has been asked to stop at the end of its cycle.
///
/// The instrument's `StopRun` acknowledges with `NEXT`, sets `RunControl` to
/// `Stopped`, and replies `OK` only once the run has stopped, at the end of
/// the current cycle. The run clears `RunControl` as it finishes.
#[derive(Debug, Clone)]
pub struct StopRequestedQuery;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StopRequested(pub bool);

impl CommandBuilder for StopRequestedQuery {
    type Response = StopRequested;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"RET ${RunControl:--}";
}

impl TryFrom<OkResponse> for StopRequested {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        match value.args.first() {
            Some(control) => Ok(Self(control.to_string().eq_ignore_ascii_case("Stopped"))),
            None => Err(OkParseError::UnexpectedValues(
                value,
                "missing RunControl value".to_string(),
            )),
        }
    }
}

/// Block temperature-control state.
#[derive(Debug, Clone, PartialEq)]
pub struct BlockStatus {
    pub enabled: bool,
    pub target_c: f64,
}

impl TryFrom<OkResponse> for BlockStatus {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        if value.args.len() < 2 {
            return Err(OkParseError::UnexpectedValues(
                value,
                "BLOCK? requires enabled and target temperature".to_string(),
            ));
        }
        let enabled = value.args[0].clone().try_into_bool().map_err(|e| {
            OkParseError::UnexpectedValues(value.clone(), format!("invalid block state: {e}"))
        })?;
        let target_c = value.args[1].clone().try_into_f64().map_err(|e| {
            OkParseError::UnexpectedValues(value.clone(), format!("invalid block target: {e}"))
        })?;
        Ok(Self { enabled, target_c })
    }
}

#[derive(Debug, Clone)]
pub struct BlockQuery;

impl CommandBuilder for BlockQuery {
    type Response = BlockStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"BLOCK?";
}

#[derive(Debug, Clone)]
pub struct BlockSet {
    pub enabled: bool,
    pub target_c: Option<f64>,
}

impl CommandBuilder for BlockSet {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"BLOCK";

    fn args(&self) -> Option<Vec<Value>> {
        let mut args = vec![Value::String(
            if self.enabled { "ON" } else { "OFF" }.to_string(),
        )];
        if let Some(target) = self.target_c {
            args.push(Value::Float(target));
        }
        Some(args)
    }
}

macro_rules! unit_command {
    ($name:ident, $command:literal) => {
        #[derive(Debug, Clone)]
        pub struct $name;

        impl CommandBuilder for $name {
            type Response = ();
            type Error = ErrorResponse;
            const COMMAND: &'static [u8] = $command;
        }
    };
}

unit_command!(DrawerOpen, b"OPEN");
unit_command!(DrawerClose, b"CLOSE");
unit_command!(CoverDown, b"COVerDOWN");
unit_command!(StatusLedOff, b"LED:LightOFF");
unit_command!(PauseRun, b"PAUSe");
unit_command!(ResumeRun, b"RESume");

#[derive(Debug, Clone)]
pub struct ExperimentNew {
    pub name: String,
    pub template: String,
}

impl CommandBuilder for ExperimentNew {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"EXP:NEW";

    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![self.name.clone().into(), self.template.clone().into()])
    }
}

#[derive(Debug, Clone)]
pub struct RunStart {
    pub sample_volume: f64,
    pub run_mode: String,
    pub protocol: String,
    pub experiment: String,
}

/// Dispatch the InstrumentServer's asynchronous EDS compilation workflow.
///
/// This command has a block expression which cannot be represented by the
/// normal argument serializer, so the builder owns the complete rendering.
#[derive(Debug, Clone)]
pub struct ExperimentCompile {
    pub name: String,
}

impl CommandBuilder for ExperimentCompile {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"EXP:RUN";

    fn write_command(&self, bytes: &mut impl Write) -> Result<(), QSConnectionError> {
        bytes.write_all(b"EXP:RUN -asynchronous <block> zip ")?;
        Value::QuotedString(format!("{}.eds", self.name)).write_bytes(bytes)?;
        bytes.write_all(b" ")?;
        Value::QuotedString(self.name.clone()).write_bytes(bytes)?;
        bytes.write_all(b" </block>")?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct FileMove {
    pub source: String,
    pub destination: String,
}

impl CommandBuilder for FileMove {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"FILE:MOVE";

    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![
            Value::QuotedString(self.source.clone()),
            Value::QuotedString(self.destination.clone()),
        ])
    }
}

#[derive(Debug, Clone)]
pub struct ExperimentCollected {
    pub name: String,
}

impl CommandBuilder for ExperimentCollected {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"EXP:ATTR=";

    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![
            Value::QuotedString(self.name.clone()),
            Value::String("collected".to_string()),
            Value::Bool(true),
        ])
    }
}

impl CommandBuilder for RunStart {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"RP";

    fn options(&self) -> Option<ArgMap> {
        let mut options = ArgMap::new();
        options.insert("samplevolume", Value::Float(self.sample_volume));
        options.insert("runmode", self.run_mode.clone());
        Some(options)
    }

    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![
            self.protocol.clone().into(),
            self.experiment.clone().into(),
        ])
    }
}

/// Restart the Android framework and InstrumentServer through Android init.
///
/// InstrumentServer may close the connection before sending a response.
#[derive(Debug, Clone)]
pub struct RestartSystem;

impl CommandBuilder for RestartSystem {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"SYST:EXEC";

    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![Value::QuotedString(
            "setprop ctl.restart zygote && setprop ctl.restart instrument".to_string(),
        )])
    }
}

/// Flush pending writes and reboot the instrument's computer.
///
/// The instrument may close the connection before sending a response.
#[derive(Debug, Clone)]
pub struct RestartMachine;

impl CommandBuilder for RestartMachine {
    type Response = ();
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"SYST:EXEC";

    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![Value::QuotedString("sync; reboot".to_string())])
    }
}

impl TryFrom<OkResponse> for Vec<f64> {
    type Error = OkParseError;
    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        let mut result = Vec::new();
        for v in &value.args {
            match v.clone().try_into_f64() {
                Ok(f) => result.push(f),
                Err(_) => {
                    return Err(OkParseError::UnexpectedValues(
                        value.clone(),
                        "not a float".to_string(),
                    ))
                }
            }
        }
        Ok(result)
    }
}

// ---- Status Parsing: compound RET responses ----

use std::collections::HashMap;

/// Status of the current run on the machine.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "python", pyclass(frozen, get_all, module = "qslib._qslib"))]
pub struct RunStatus {
    pub name: String,
    /// Stage position, with PRERUN = 0, numbered stage k = k, POSTRUN = N + 1.
    pub stage: i64,
    /// Raw stage token reported by the machine.
    pub stage_name: String,
    pub num_stages: i64,
    pub cycle: i64,
    pub num_cycles: i64,
    pub step: i64,
    /// Collection point within the step, or -1 with no run in progress.
    pub point: i64,
    pub state: String,
}

impl RunStatus {
    /// The SCPI command to fetch run status via compound RET.
    ///
    /// The two count lookups are prefixed with "=" because the machine joins
    /// the reply fields with spaces: a variable that does not exist gives an
    /// empty field, which then disappears from the reply rather than arriving
    /// as an empty token.
    pub const COMMAND: &'static [u8] = b"RET ${RunTitle:--} ${Stage:--1} \"=$(PROTODEF:VAR? -ignoreMissing ${RunMacro:--}-Stages)\" ${Cycle:--1} \"=$(PROTODEF:VAR? -ignoreMissing ${RunMacro:--}-Stage${Stage:--1}-Count)\" ${Step:--1} ${Point:--1} $(ISTAT?) \"$(OPeration?)\"";

    /// The command used for the QuantStudio 6 Pro. It leaves out
    /// `OPeration?`, which has not been tried on a 6 Pro. Without it a pause
    /// cannot be told apart from running, so the parsed state is `Unknown`
    /// wherever the machine reports `Running`.
    pub const COMMAND_NO_COUNTS: &'static [u8] =
        b"RET ${RunTitle:--} ${Stage:--1} ${Cycle:--1} ${Step:--1} ${Point:--1} $(ISTAT?)";

    /// Parse a compound RET response into a RunStatus.
    pub fn parse(response: &[u8]) -> Result<Self, OkParseError> {
        Self::parse_inner(response, true)
    }

    pub fn parse_no_counts(response: &[u8]) -> Result<Self, OkParseError> {
        Self::parse_inner(response, false)
    }

    fn parse_inner(response: &[u8], has_counts: bool) -> Result<Self, OkParseError> {
        let empty = || OkResponse {
            args: vec![],
            options: ArgMap::new(),
        };
        let s = std::str::from_utf8(response).map_err(|e| {
            OkParseError::UnexpectedValues(empty(), format!("invalid UTF-8: {}", e))
        })?;
        let tokens = shell_words::split(s).map_err(|e| {
            OkParseError::UnexpectedValues(empty(), format!("shell split error: {}", e))
        })?;
        let expected = if has_counts { 8 } else { 6 };
        if tokens.len() < expected {
            return Err(OkParseError::UnexpectedValues(
                empty(),
                format!(
                    "expected at least {} tokens, got {}",
                    expected,
                    tokens.len()
                ),
            ));
        }
        let (cycle_i, step_i, point_i, state_i) = if has_counts {
            (3, 5, 6, 7)
        } else {
            (2, 3, 4, 5)
        };
        let count = |token: &str| -> i64 {
            token
                .strip_prefix('=')
                .unwrap_or(token)
                .parse()
                .unwrap_or(-1)
        };
        let num_stages = if has_counts { count(&tokens[2]) } else { -1 };
        let num_cycles = if has_counts { count(&tokens[4]) } else { -1 };
        // Strip XML-like tags from name: <tag>content</tag> → content
        let name = regex::Regex::new(r"(<[\w.]+>)?([^<]*)(</[\w.]+>)?")
            .unwrap()
            .replace_all(&tokens[0], "$2")
            .to_string();
        // The machine does not clear its Point variable when a run ends, so it
        // keeps reporting the last point of the previous run. With no run title
        // there is no run, and so no point.
        let running = !name.is_empty() && name != "-";
        let point = if running {
            tokens[point_i].parse().unwrap_or(-1)
        } else {
            -1
        };
        let stage_name = tokens[1].clone();
        let stage = if stage_name.eq_ignore_ascii_case("PRERUN") {
            0
        } else if stage_name.eq_ignore_ascii_case("POSTRUN") {
            if num_stages >= 0 {
                num_stages + 1
            } else {
                -1
            }
        } else {
            stage_name.parse().unwrap_or(-1)
        };
        // ISTAT stays Running during a pause; the operation identifies it.
        let paused = running
            && tokens[state_i].eq_ignore_ascii_case("running")
            && tokens
                .get(state_i + 1)
                .and_then(|operation| operation.split_whitespace().next())
                .is_some_and(|operation| {
                    operation.eq_ignore_ascii_case("pause")
                        || operation.eq_ignore_ascii_case("paused")
                });
        let unknown = !has_counts
            && tokens[state_i].eq_ignore_ascii_case("running")
            && tokens.get(state_i + 1).is_none();
        Ok(RunStatus {
            name,
            stage,
            stage_name,
            num_stages,
            cycle: tokens[cycle_i].parse().unwrap_or(-1),
            num_cycles,
            step: tokens[step_i].parse().unwrap_or(-1),
            point,
            state: if paused {
                "Paused".to_string()
            } else if unknown {
                "Unknown".to_string()
            } else {
                tokens[state_i].clone()
            },
        })
    }

    pub fn with_counts(&self, num_stages: i64, num_cycles: i64) -> Self {
        let mut status = self.clone();
        status.num_stages = num_stages;
        status.num_cycles = num_cycles;
        if status.stage_name.eq_ignore_ascii_case("POSTRUN") {
            status.stage = num_stages + 1;
        }
        status
    }
}

impl TryFrom<OkResponse> for RunStatus {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        Self::parse(&value.to_bytes())
    }
}

#[derive(Debug, Clone)]
pub struct RunStatusQuery;

impl CommandBuilder for RunStatusQuery {
    type Response = RunStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = RunStatus::COMMAND;
}

/// Name and execution settings associated with the protocol currently held by
/// the instrument.  The protocol body itself is queried separately because it
/// is returned as a multiline quoted value.
#[derive(Debug, Clone, PartialEq)]
pub struct RunningProtocolMetadata {
    pub name: String,
    pub sample_volume: f64,
    pub run_mode: String,
}

impl TryFrom<OkResponse> for RunningProtocolMetadata {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        if value.args.len() != 3 || !value.options.is_empty() {
            return Err(OkParseError::UnexpectedValues(
                value,
                "running protocol metadata should contain name, sample volume, and run mode"
                    .to_string(),
            ));
        }
        let name = value.args[0].to_string();
        let sample_volume = value.args[1].to_string().parse::<f64>().map_err(|error| {
            OkParseError::UnexpectedValues(
                value.clone(),
                format!("sample volume should be numeric: {error}"),
            )
        })?;
        let run_mode = value.args[2].to_string();
        Ok(Self {
            name,
            sample_volume,
            run_mode,
        })
    }
}

#[derive(Debug, Clone)]
pub struct RunningProtocolMetadataQuery;

impl CommandBuilder for RunningProtocolMetadataQuery {
    type Response = RunningProtocolMetadata;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"RET ${Protocol} ${SampleVolume} ${RunMode}";
}

/// The `PROT` command that would load the running protocol again, built from
/// the `RET ${Protocol} ${SampleVolume} ${RunMode}` fields and the body
/// returned by `PROT? ${Protocol}`.
pub fn running_protocol_command(
    name: &str,
    sample_volume: impl std::fmt::Display,
    run_mode: &str,
    body: &str,
) -> String {
    format!(
        "PROT -volume={sample_volume} -runmode={run_mode} {} <multiline.protocol>\n{body}\n</multiline.protocol>",
        crate::parser::quote_string_as_string(name),
    )
}

/// The exact multiline body returned by ``PROT? ${Protocol}``.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningProtocolBody(pub String);

impl TryFrom<OkResponse> for RunningProtocolBody {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        if value.args.len() != 1 || !value.options.is_empty() {
            return Err(OkParseError::UnexpectedValues(
                value,
                "running protocol body should be one quoted value".to_string(),
            ));
        }
        let body = match value.args[0].clone() {
            Value::XmlString { value: body, .. } => {
                String::from_utf8(body.to_vec()).map_err(|error| {
                    OkParseError::UnexpectedValues(
                        value.clone(),
                        format!("running protocol body is not UTF-8: {error}"),
                    )
                })?
            }
            Value::String(body) | Value::QuotedString(body) => body,
            _ => {
                return Err(OkParseError::UnexpectedValues(
                    value,
                    "running protocol body should be textual".to_string(),
                ))
            }
        };
        Ok(Self(body))
    }
}

#[derive(Debug, Clone)]
pub struct RunningProtocolBodyQuery;

impl CommandBuilder for RunningProtocolBodyQuery {
    type Response = RunningProtocolBody;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"PROT? ${Protocol}";
}

/// One entry of the instrument's error log.
///
/// The instrument publishes errors and warnings on its `Error` topic, as
/// messages like
/// `-severity=Fatal -subsystem=Optics -id=0x8106 -text='...' -data=0x00,0x00,0x00,0x02`.
/// Its default log keeps the ones published since the InstrumentServer
/// started, and writes them to `LOGS:error.log`.  The instrument reports the
/// `Error` state while its error count ([`ErrorCountQuery`]) is above zero.
/// The firmware's handlers that publish `Fatal` entries also raise the count,
/// but a failed self-test can raise it without publishing an entry.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "python", pyclass(frozen, get_all, module = "qslib._qslib"))]
pub struct ErrorLogEntry {
    /// Unix time of the entry, if the line had one.
    pub timestamp: Option<f64>,
    pub severity: Option<String>,
    pub subsystem: Option<String>,
    pub id: Option<String>,
    pub text: Option<String>,
    pub data: Option<String>,
    /// The complete log line, or message, as the instrument gave it.
    pub line: String,
}

static ERROR_FIELD_REGEX: std::sync::LazyLock<regex::Regex> =
    std::sync::LazyLock::new(|| regex::Regex::new(r"(?:^|\s)-([A-Za-z]+)=").unwrap());

impl ErrorLogEntry {
    /// Parse the message part of an `Error` topic message (everything after
    /// the topic and timestamp).
    ///
    /// Each field's value runs to the start of the next `-key=` field, or for
    /// a quoted value, to the next field after a closing quote, so
    /// apostrophes and `-key=` inside the quoted text are kept.
    pub fn from_message(timestamp: Option<f64>, message: &str) -> Self {
        let mut entry = ErrorLogEntry {
            timestamp,
            severity: None,
            subsystem: None,
            id: None,
            text: None,
            data: None,
            line: message.trim().to_string(),
        };
        let starts: Vec<_> = ERROR_FIELD_REGEX.captures_iter(message).collect();
        let mut i = 0;
        while i < starts.len() {
            let captures = &starts[i];
            let value_start = captures.get(0).unwrap().end();
            let quote = message[value_start..]
                .chars()
                .next()
                .filter(|c| *c == '\'' || *c == '"');
            // A quoted value runs to the next field that follows its closing
            // quote, so `-key=` inside the quotes does not end it.
            let mut next = i + 1;
            while let (Some(q), Some(candidate)) = (quote, starts.get(next)) {
                let raw = message[value_start..candidate.get(0).unwrap().start()].trim_end();
                if raw.len() > 1 && raw.ends_with(q) {
                    break;
                }
                next += 1;
            }
            let end = starts
                .get(next)
                .map_or(message.len(), |next| next.get(0).unwrap().start());
            i = next;
            let raw = message[value_start..end].trim();
            let value = raw
                .strip_prefix('\'')
                .and_then(|v| v.strip_suffix('\''))
                .or_else(|| raw.strip_prefix('"').and_then(|v| v.strip_suffix('"')))
                .unwrap_or(raw)
                .to_string();
            match &captures[1] {
                "severity" => entry.severity = Some(value),
                "subsystem" => entry.subsystem = Some(value),
                "id" => entry.id = Some(value),
                "text" => entry.text = Some(value),
                "data" => entry.data = Some(value),
                _ => {}
            }
        }
        entry
    }

    /// Parse one line of the error log: topic, timestamp, then the message.
    pub fn parse_line(line: &str) -> Self {
        let line = line.trim();
        let mut parts = line.splitn(3, ' ');
        let _topic = parts.next();
        let timestamp = parts.next().and_then(|t| t.parse::<f64>().ok());
        let mut entry = match (timestamp, parts.next()) {
            (Some(timestamp), Some(message)) => Self::from_message(Some(timestamp), message),
            _ => Self::from_message(None, line),
        };
        entry.line = line.to_string();
        entry
    }

    /// Whether the entry is one that puts the instrument into the Error state.
    pub fn is_fatal(&self) -> bool {
        self.severity
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("fatal"))
    }
}

impl std::fmt::Display for ErrorLogEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Some(text) = &self.text else {
            return write!(f, "{}", self.line);
        };
        let mut label = Vec::new();
        for part in [&self.severity, &self.subsystem, &self.id]
            .into_iter()
            .flatten()
        {
            label.push(part.as_str());
        }
        if label.is_empty() {
            write!(f, "{text}")
        } else {
            write!(f, "{}: {text}", label.join(" "))
        }
    }
}

/// The entries of the instrument's error log since the InstrumentServer
/// started, oldest first.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ErrorLog(pub Vec<ErrorLogEntry>);

impl ErrorLog {
    /// The last `limit` entries (all of them if `limit` is `None`), oldest
    /// first.
    pub fn recent(mut self, limit: Option<usize>) -> Vec<ErrorLogEntry> {
        if let Some(limit) = limit {
            let skip = self.0.len().saturating_sub(limit);
            self.0.drain(..skip);
        }
        self.0
    }

    /// The last `limit` Fatal entries, oldest first: those that put the
    /// instrument into the Error state.
    pub fn recent_fatal(self, limit: usize) -> Vec<ErrorLogEntry> {
        Self(self.0.into_iter().filter(ErrorLogEntry::is_fatal).collect()).recent(Some(limit))
    }

    pub fn parse_text(text: &str) -> Self {
        Self(
            text.lines()
                .filter(|line| !line.trim().is_empty())
                .map(ErrorLogEntry::parse_line)
                .collect(),
        )
    }
}

/// The text of a reply that is at most one quoted value, such as a log.
fn quoted_reply_text(value: OkResponse, what: &str) -> Result<String, OkParseError> {
    if value.args.len() > 1 || !value.options.is_empty() {
        return Err(OkParseError::UnexpectedValues(
            value,
            format!("{what} should be one quoted value"),
        ));
    }
    match value.args.first() {
        None => Ok(String::new()),
        Some(Value::XmlString { value: body, .. }) => {
            Ok(String::from_utf8_lossy(body).into_owned())
        }
        Some(Value::String(body) | Value::QuotedString(body)) => Ok(body.clone()),
        Some(_) => Err(OkParseError::UnexpectedValues(
            value,
            format!("{what} should be textual"),
        )),
    }
}

impl TryFrom<OkResponse> for ErrorLog {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        Ok(Self::parse_text(&quoted_reply_text(value, "error log")?))
    }
}

/// A log kept by the instrument's operating system rather than by the
/// InstrumentServer. Both are ring buffers that later messages, or a
/// restart, overwrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemLog {
    /// The kernel log (`dmesg`).
    Kernel,
    /// The Android log (`logcat -d`).
    Logcat,
}

impl SystemLog {
    pub const ALL: [SystemLog; 2] = [SystemLog::Kernel, SystemLog::Logcat];

    pub fn name(self) -> &'static str {
        match self {
            Self::Kernel => "kernel",
            Self::Logcat => "logcat",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|log| log.name() == name)
    }

    fn shell_command(self) -> &'static str {
        match self {
            Self::Kernel => "dmesg 2>&1",
            Self::Logcat => "logcat -d -v threadtime 2>&1",
        }
    }
}

/// Read a [`SystemLog`] with `SYST:EXEC -verbose`, which needs Controller
/// access. The text includes any error message from the command.
#[derive(Debug, Clone)]
pub struct SystemLogQuery(pub SystemLog);

/// The text of a [`SystemLogQuery`] reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemLogText(pub String);

impl TryFrom<OkResponse> for SystemLogText {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        quoted_reply_text(value, "system log").map(Self)
    }
}

impl CommandBuilder for SystemLogQuery {
    type Response = SystemLogText;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"SYST:EXEC -verbose";

    fn args(&self) -> Option<Vec<Value>> {
        Some(vec![Value::QuotedString(
            self.0.shell_command().to_string(),
        )])
    }
}

/// Read the instrument's error log (`LOGG:READ? Error`).  This needs only
/// Observer access, and flushes pending entries first, so it can be more
/// recent than `LOGS:error.log`.
#[derive(Debug, Clone)]
pub struct ErrorLogQuery;

impl CommandBuilder for ErrorLogQuery {
    type Response = ErrorLog;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"LOGG:READ? Error";
}

/// The instrument's error count (`ERRor?`, the variable `ErrorCount`).  The
/// instrument is in the Error state while it is above zero.  The count is set
/// to zero when the InstrumentServer starts, and raised by fatal-error handlers
/// and by some failed self-tests; setting the variable to zero
/// (`VAR ErrorCount 0`) ends the Error state without a restart.
#[derive(Debug, Clone)]
pub struct ErrorCountQuery;

impl CommandBuilder for ErrorCountQuery {
    type Response = usize;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"ERRor?";
}

#[cfg(feature = "python")]
#[pymethods]
impl ErrorLogEntry {
    #[new]
    #[pyo3(signature = (line, timestamp=None, severity=None, subsystem=None, id=None, text=None, data=None))]
    fn py_new(
        line: String,
        timestamp: Option<f64>,
        severity: Option<String>,
        subsystem: Option<String>,
        id: Option<String>,
        text: Option<String>,
        data: Option<String>,
    ) -> Self {
        Self {
            timestamp,
            severity,
            subsystem,
            id,
            text,
            data,
            line,
        }
    }

    /// Parse the response to :py:meth:`command` into a list of entries.
    ///
    /// *LLM-written.*
    #[staticmethod]
    fn from_response_bytes(response: &[u8]) -> PyResult<Vec<Self>> {
        let parsed = OkResponse::try_from(response.to_vec())
            .map_err(OkParseError::from)
            .and_then(ErrorLog::try_from)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("{}", e)))?;
        Ok(parsed.0)
    }

    /// The SCPI command that reads the error log.
    #[staticmethod]
    fn command() -> &'static [u8] {
        ErrorLogQuery::COMMAND
    }

    #[getter(fatal)]
    fn py_fatal(&self) -> bool {
        self.is_fatal()
    }

    fn __str__(&self) -> String {
        self.to_string()
    }

    fn __repr__(&self) -> String {
        format!("ErrorLogEntry({:?})", self.line)
    }
}

impl std::fmt::Display for RunStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RunStatus(name={:?}, stage={}, stage_name={:?}, num_stages={}, cycle={}, num_cycles={}, step={}, point={}, state={:?})",
            self.name, self.stage, self.stage_name, self.num_stages, self.cycle, self.num_cycles, self.step, self.point, self.state
        )
    }
}

/// Estimated time remaining for the current run, in seconds.
///
/// Instruments return `-` when no estimate is available (for example while
/// idle), so the typed value deliberately preserves that distinction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemainingTime(pub Option<i64>);

#[derive(Debug, Clone)]
pub struct RemainingTimeQuery;

impl CommandBuilder for RemainingTimeQuery {
    type Response = RemainingTime;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = b"REMainingTime?";
}

impl TryFrom<OkResponse> for RemainingTime {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        match value.args.first() {
            Some(Value::Int(seconds)) => Ok(Self(Some(*seconds))),
            Some(Value::String(text) | Value::QuotedString(text)) if text.trim() == "-" => {
                Ok(Self(None))
            }
            Some(Value::String(text) | Value::QuotedString(text)) => text
                .trim()
                .parse::<i64>()
                .map(|seconds| Self(Some(seconds)))
                .map_err(|error| {
                    OkParseError::UnexpectedValues(
                        value,
                        format!("remaining time should be integer seconds or '-': {error}"),
                    )
                }),
            _ => Err(OkParseError::UnexpectedValues(
                value,
                "remaining time should be integer seconds or '-'".to_string(),
            )),
        }
    }
}

#[cfg(feature = "python")]
#[pymethods]
impl RunStatus {
    #[new]
    #[allow(clippy::too_many_arguments)]
    fn new(
        name: String,
        stage: i64,
        stage_name: String,
        num_stages: i64,
        cycle: i64,
        num_cycles: i64,
        step: i64,
        point: i64,
        state: String,
    ) -> Self {
        Self {
            name,
            stage,
            stage_name,
            num_stages,
            cycle,
            num_cycles,
            step,
            point,
            state,
        }
    }

    #[staticmethod]
    fn from_bytes(response: &[u8]) -> PyResult<Self> {
        Self::parse(response).map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("{}", e)))
    }

    #[staticmethod]
    fn from_bytes_no_counts(response: &[u8]) -> PyResult<Self> {
        Self::parse_no_counts(response)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("{}", e)))
    }

    fn _with_counts(&self, num_stages: i64, num_cycles: i64) -> Self {
        self.with_counts(num_stages, num_cycles)
    }

    fn __repr__(&self) -> String {
        self.to_string()
    }

    fn __str__(&self) -> String {
        self.to_string()
    }

    #[staticmethod]
    fn command() -> &'static [u8] {
        Self::COMMAND
    }

    #[staticmethod]
    fn command_no_counts() -> &'static [u8] {
        Self::COMMAND_NO_COUNTS
    }
}

/// Status of the machine hardware (temperatures, drawer, cover, etc.).
#[derive(Debug, Clone)]
#[cfg_attr(feature = "python", pyclass(frozen, module = "qslib._qslib"))]
pub struct MachineStatus {
    pub drawer: String,
    pub cover: String,
    pub lamp_status: String,
    pub sample_temperatures: Vec<f64>,
    pub block_temperatures: Vec<f64>,
    pub cover_temperature: f64,
    pub target_temperatures: HashMap<String, f64>,
    pub target_controlled: HashMap<String, bool>,
    pub led_temperature: f64,
}

impl MachineStatus {
    /// The SCPI command to fetch machine status via compound RET.
    // The blank-cover fallback is capitalised to match DRAWER?'s "Unknown";
    // a lowercase value here made the same status report `drawer: "Unknown"`
    // alongside `cover: "unknown"`.
    pub const COMMAND: &'static [u8] = b"RET $(DRAWER?) $[ \"$(ENG?)\" or \"Unknown\" ] $(LST?) $(TBC:SampleTemperatures?) $(TBC:BlockTemperatures?) $(TBC:CoverTemperatures?) $(TBC:SETT?) $(TBC:CONT?) $(LED:LEDTemperature?)";

    /// QS6 Pro variant, without `ENG?`, `LST?`, or server-side evaluation.  The cover
    /// query is the one Python's `Machine.cover_position` sends to a 6 Pro.
    pub const COMMAND_NOEVAL: &'static [u8] = b"RET $(DRAWER?) $(IsCoverEngaged?) $(TBC:SampleTemperatures?) $(TBC:BlockTemperatures?) $(TBC:CoverTemperatures?) $(TBC:SETT?) $(TBC:CONT?) $(LED:LEDTemperature?)";

    /// Parse a compound RET response into a MachineStatus.
    pub fn parse(response: &[u8]) -> Result<Self, OkParseError> {
        Self::parse_inner(response, true)
    }

    pub fn parse_noeval(response: &[u8]) -> Result<Self, OkParseError> {
        Self::parse_inner(response, false)
    }

    fn parse_inner(response: &[u8], has_lamp: bool) -> Result<Self, OkParseError> {
        let empty = || OkResponse {
            args: vec![],
            options: ArgMap::new(),
        };
        let s = std::str::from_utf8(response).map_err(|e| {
            OkParseError::UnexpectedValues(empty(), format!("invalid UTF-8: {}", e))
        })?;
        let tokens = shell_words::split(s).map_err(|e| {
            OkParseError::UnexpectedValues(empty(), format!("shell split error: {}", e))
        })?;

        let (lamp_status, base, expected) = if has_lamp {
            (tokens.get(2).cloned().unwrap_or_default(), 3, 9)
        } else {
            ("unknown".to_string(), 2, 8)
        };
        if tokens.len() < expected {
            return Err(OkParseError::UnexpectedValues(
                empty(),
                format!(
                    "expected at least {} tokens, got {}",
                    expected,
                    tokens.len()
                ),
            ));
        }

        let cover = if has_lamp {
            tokens[1].clone()
        } else {
            match tokens[1].as_str() {
                "1" => "Down".to_string(),
                "0" => "Up".to_string(),
                _ => "Unknown".to_string(),
            }
        };

        let parse_floats = |s: &str| -> Vec<f64> {
            s.split_whitespace()
                .filter_map(|v| v.parse().ok())
                .collect()
        };

        let kv_re = regex::Regex::new(r"-(\w+)=([\d.eE+-]+)").unwrap();
        let target_temperatures: HashMap<String, f64> = kv_re
            .captures_iter(&tokens[base + 3])
            .filter_map(|c| {
                let key = c[1].to_string();
                let val: f64 = c[2].parse().ok()?;
                Some((key, val))
            })
            .collect();

        let bool_re = regex::Regex::new(r"-(\w+)=(True|False)").unwrap();
        let target_controlled: HashMap<String, bool> = bool_re
            .captures_iter(&tokens[base + 4])
            .map(|c| {
                let key = c[1].to_string();
                let val = &c[2] == "True";
                (key, val)
            })
            .collect();

        Ok(MachineStatus {
            drawer: tokens[0].clone(),
            cover,
            lamp_status,
            sample_temperatures: parse_floats(&tokens[base]),
            block_temperatures: parse_floats(&tokens[base + 1]),
            cover_temperature: tokens[base + 2].parse().unwrap_or(0.0),
            target_temperatures,
            target_controlled,
            led_temperature: tokens[base + 5].parse().unwrap_or(0.0),
        })
    }
}

impl TryFrom<OkResponse> for MachineStatus {
    type Error = OkParseError;

    fn try_from(value: OkResponse) -> Result<Self, Self::Error> {
        Self::parse(&value.to_bytes())
    }
}

#[derive(Debug, Clone)]
pub struct MachineStatusQuery;

impl CommandBuilder for MachineStatusQuery {
    type Response = MachineStatus;
    type Error = ErrorResponse;
    const COMMAND: &'static [u8] = MachineStatus::COMMAND;
}

impl std::fmt::Display for MachineStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "MachineStatus(drawer={:?}, cover={:?}, lamp_status={:?}, cover_temp={:.1}°C, led_temp={:.1}°C)",
            self.drawer, self.cover, self.lamp_status, self.cover_temperature, self.led_temperature
        )
    }
}

#[cfg(feature = "python")]
#[pymethods]
impl MachineStatus {
    #[new]
    #[allow(clippy::too_many_arguments)]
    fn new(
        drawer: String,
        cover: String,
        lamp_status: String,
        sample_temperatures: Vec<f64>,
        block_temperatures: Vec<f64>,
        cover_temperature: f64,
        target_temperatures: HashMap<String, f64>,
        target_controlled: HashMap<String, bool>,
        led_temperature: f64,
    ) -> Self {
        Self {
            drawer,
            cover,
            lamp_status,
            sample_temperatures,
            block_temperatures,
            cover_temperature,
            target_temperatures,
            target_controlled,
            led_temperature,
        }
    }

    #[staticmethod]
    fn from_bytes(response: &[u8]) -> PyResult<Self> {
        Self::parse(response).map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("{}", e)))
    }

    #[staticmethod]
    fn from_bytes_noeval(response: &[u8]) -> PyResult<Self> {
        Self::parse_noeval(response)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(format!("{}", e)))
    }

    #[getter]
    fn get_drawer(&self) -> &str {
        &self.drawer
    }
    #[getter]
    fn get_cover(&self) -> &str {
        &self.cover
    }
    #[getter]
    fn get_lamp_status(&self) -> &str {
        &self.lamp_status
    }
    #[getter]
    fn get_sample_temperatures(&self) -> Vec<f64> {
        self.sample_temperatures.clone()
    }
    #[getter]
    fn get_block_temperatures(&self) -> Vec<f64> {
        self.block_temperatures.clone()
    }
    #[getter]
    fn get_cover_temperature(&self) -> f64 {
        self.cover_temperature
    }
    #[getter]
    fn get_target_temperatures(&self) -> HashMap<String, f64> {
        self.target_temperatures.clone()
    }
    #[getter]
    fn get_target_controlled(&self) -> HashMap<String, bool> {
        self.target_controlled.clone()
    }
    #[getter]
    fn get_led_temperature(&self) -> f64 {
        self.led_temperature
    }

    fn __repr__(&self) -> String {
        self.to_string()
    }

    fn __str__(&self) -> String {
        self.to_string()
    }

    #[staticmethod]
    fn command() -> &'static [u8] {
        Self::COMMAND
    }

    #[staticmethod]
    fn command_noeval() -> &'static [u8] {
        Self::COMMAND_NOEVAL
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::{OkResponse, Value};

    #[test]
    fn test_error_log_parse() {
        let response = OkResponse::try_from(
            "<quote>\nError 1795562520.496 -severity=Warning -subsystem=TBC -id=0x8012 -text='Board1: test warning.' -data=0x00,0x00,0x00,0x01\nError 1791905217.121 -severity=Fatal -subsystem=Optics -id=0x8106 -text='Can't move: the motor driver encountered a fault condition.' -data=0x00,0x00,0x00,0x02\n</quote>",
        )
        .unwrap();
        let log = ErrorLog::try_from(response).unwrap();
        assert_eq!(log.0.len(), 2);
        assert_eq!(log.clone().recent(Some(1)), vec![log.0[1].clone()]);
        assert_eq!(log.clone().recent(None).len(), 2);
        assert_eq!(log.clone().recent_fatal(10), vec![log.0[1].clone()]);
        assert!(!log.0[0].is_fatal());
        let fatal = &log.0[1];
        assert!(fatal.is_fatal());
        assert_eq!(fatal.timestamp, Some(1791905217.121));
        assert_eq!(fatal.subsystem.as_deref(), Some("Optics"));
        assert_eq!(fatal.id.as_deref(), Some("0x8106"));
        assert_eq!(
            fatal.text.as_deref(),
            Some("Can't move: the motor driver encountered a fault condition.")
        );
        assert_eq!(fatal.data.as_deref(), Some("0x00,0x00,0x00,0x02"));
        assert_eq!(
            fatal.to_string(),
            "Fatal Optics 0x8106: Can't move: the motor driver encountered a fault condition."
        );
    }

    #[test]
    fn test_system_log_query() {
        assert_eq!(
            SystemLogQuery(SystemLog::Logcat).to_bytes(),
            b"SYST:EXEC -verbose \"logcat -d -v threadtime 2>&1\""
        );
        assert_eq!(SystemLog::from_name("kernel"), Some(SystemLog::Kernel));
        assert_eq!(SystemLog::from_name("other"), None);
        let reply =
            OkResponse::try_from("<quote.reply>line one\nline 'two'\n</quote.reply>").unwrap();
        assert_eq!(
            SystemLogText::try_from(reply).unwrap().0,
            "line one\nline 'two'\n"
        );
        let empty = OkResponse::try_from("").unwrap();
        assert_eq!(SystemLogText::try_from(empty).unwrap().0, "");
    }

    #[test]
    fn test_error_log_empty_and_unstructured() {
        let empty = ErrorLog::try_from(OkResponse::try_from("<quote>\n</quote>").unwrap()).unwrap();
        assert!(empty.0.is_empty());
        let entry = ErrorLogEntry::parse_line(
            "Error 1.5 -severity=Fatal -id=0x1 -text='bad value -x=3 for zone' -data=0x00",
        );
        assert_eq!(entry.text.as_deref(), Some("bad value -x=3 for zone"));
        assert_eq!(entry.data.as_deref(), Some("0x00"));
        let entry = ErrorLogEntry::from_message(None, "-text='unterminated -id=0x2");
        assert_eq!(entry.text.as_deref(), Some("'unterminated -id=0x2"));
        assert_eq!(entry.id, None);
        let entry = ErrorLogEntry::parse_line("Error something unexpected");
        assert_eq!(entry.timestamp, None);
        assert_eq!(entry.text, None);
        assert_eq!(entry.to_string(), "Error something unexpected");
    }

    #[test]
    fn test_access_level_set_with_flags() {
        let cmd = AccessLevelSet::new(AccessLevel::Controller)
            .with_exclusive(true)
            .with_stealth(false);
        let bytes = cmd.to_bytes();
        let s = String::from_utf8_lossy(&bytes);
        assert!(s.contains("ACC"));
        assert!(s.contains("-exclusive=true"));
        assert!(s.contains("-stealth=false"));
        assert!(s.contains("Controller"));
    }

    #[test]
    fn test_access_level_set_defaults() {
        let cmd = AccessLevelSet::new(AccessLevel::Observer);
        let bytes = cmd.to_bytes();
        let s = String::from_utf8_lossy(&bytes);
        assert!(s.contains("-exclusive=false"));
        assert!(s.contains("-stealth=false"));
        assert!(s.contains("Observer"));
    }

    #[test]
    fn test_sample_temperatures_response() {
        let ok_response = OkResponse {
            args: vec![
                Value::Float(21.1804),
                Value::Float(21.1467),
                Value::Float(21.1609),
                Value::Float(21.1917),
                Value::Float(21.1596),
                Value::Float(21.1843),
            ],
            options: ArgMap::new(),
        };

        let temps = Vec::<f64>::try_from(ok_response).unwrap();
        assert_eq!(
            temps,
            vec![21.1804, 21.1467, 21.1609, 21.1917, 21.1596, 21.1843]
        );
    }

    #[test]
    fn test_sample_temperatures_invalid_response() {
        let ok_response = OkResponse {
            args: vec![Value::Float(21.1804), Value::String("invalid".to_string())],
            options: ArgMap::new(),
        };

        let result = Vec::<f64>::try_from(ok_response);
        assert!(result.is_err());
    }

    #[test]
    fn test_set_temperatures_valid() {
        let ok_response = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("Zone1", Value::Float(25.0))
                .with("Zone2", Value::Float(26.0))
                .with("Zone3", Value::Float(27.0))
                .with("Fan1", Value::Float(44.0))
                .with("Cover", Value::Float(30.0)),
        };

        let set_temps = SetTemperatures::try_from(ok_response).unwrap();
        assert_eq!(set_temps.zones, vec![25.0, 26.0, 27.0]);
        assert_eq!(set_temps.fans, vec![44.0]);
        assert_eq!(set_temps.cover, 30.0);
    }

    #[test]
    fn test_set_temperatures_out_of_order_zones() {
        let mut options = ArgMap::new();
        options.insert("Zone2", Value::Float(26.0));
        options.insert("Zone1", Value::Float(25.0));
        options.insert("Cover", Value::Float(30.0));

        let ok_response = OkResponse {
            args: vec![],
            options,
        };

        let result = SetTemperatures::try_from(ok_response);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Zone 2 is out of range"));
    }

    #[test]
    fn test_set_temperatures_out_of_order_fans() {
        let ok_response = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("Fan2", Value::Float(45.0))
                .with("Cover", Value::Float(30.0)),
        };

        let result = SetTemperatures::try_from(ok_response);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Fan 2 is out of range"));
    }

    #[test]
    fn test_set_temperatures_empty() {
        let ok_response = OkResponse {
            args: vec![],
            options: ArgMap::new(),
        };

        let set_temps = SetTemperatures::try_from(ok_response).unwrap();
        assert!(set_temps.zones.is_empty());
        assert!(set_temps.fans.is_empty());
        assert_eq!(set_temps.cover, 0.0);
    }

    #[test]
    fn test_subscribe_single_topic() {
        let cmd = Subscribe::topic("Temperature");
        let bytes = cmd.to_bytes();
        let s = String::from_utf8_lossy(&bytes);
        assert_eq!(s.trim(), "SUBS+ Temperature");
    }

    #[test]
    fn test_subscribe_multiple_topics() {
        let cmd = Subscribe::topics(&["Temperature", "RunProgress"]);
        let bytes = cmd.to_bytes();
        let s = String::from_utf8_lossy(&bytes);
        assert!(s.contains("SUBS+"));
        assert!(s.contains("Temperature"));
        assert!(s.contains("RunProgress"));
    }

    #[test]
    fn test_subscribe_with_timestamp() {
        let cmd = Subscribe::topic("Temperature").with_timestamp(true);
        let bytes = cmd.to_bytes();
        let s = String::from_utf8_lossy(&bytes);
        assert!(s.contains("SUBS+"));
        assert!(s.contains("-timestamp=true"));
        assert!(s.contains("Temperature"));
    }

    // --- TryFrom response parsing tests ---

    // PowerStatus
    #[test]
    fn test_power_status_on() {
        let resp = OkResponse {
            args: vec![Value::String("ON".to_string())],
            options: ArgMap::new(),
        };
        let status = PowerStatus::try_from(resp).unwrap();
        assert_eq!(status, PowerStatus::On);
    }

    #[test]
    fn test_power_status_off() {
        let resp = OkResponse {
            args: vec![Value::String("OFF".to_string())],
            options: ArgMap::new(),
        };
        let status = PowerStatus::try_from(resp).unwrap();
        assert_eq!(status, PowerStatus::Off);
    }

    #[test]
    fn test_power_status_bool_true() {
        let resp = OkResponse {
            args: vec![Value::Bool(true)],
            options: ArgMap::new(),
        };
        let status = PowerStatus::try_from(resp).unwrap();
        assert_eq!(status, PowerStatus::On);
    }

    #[test]
    fn test_power_status_invalid() {
        let resp = OkResponse {
            args: vec![Value::String("MAYBE".to_string())],
            options: ArgMap::new(),
        };
        assert!(PowerStatus::try_from(resp).is_err());
    }

    // AccessLevel
    #[test]
    fn test_access_level_from_response() {
        let resp = OkResponse {
            args: vec![Value::String("Controller".to_string())],
            options: ArgMap::new(),
        };
        let level = AccessLevel::try_from(resp).unwrap();
        assert!(matches!(level, AccessLevel::Controller));
    }

    #[test]
    fn test_access_level_from_keyed_response() {
        let resp =
            OkResponse::try_from("-level=Observer -limit=Controller -exclusive=false").unwrap();
        assert_eq!(AccessLevel::try_from(resp).unwrap(), AccessLevel::Observer);
    }

    #[test]
    fn test_access_level_invalid_response() {
        let resp = OkResponse {
            args: vec![Value::String("Superuser".to_string())],
            options: ArgMap::new(),
        };
        assert!(AccessLevel::try_from(resp).is_err());
    }

    // DrawerStatus
    #[test]
    fn test_drawer_status_closed() {
        let resp = OkResponse {
            args: vec![Value::String("Closed".to_string())],
            options: ArgMap::new(),
        };
        let status = DrawerStatus::try_from(resp).unwrap();
        assert!(matches!(status, DrawerStatus::Closed));
    }

    #[test]
    fn test_drawer_status_invalid() {
        let resp = OkResponse {
            args: vec![Value::String("Stuck".to_string())],
            options: ArgMap::new(),
        };
        assert!(DrawerStatus::try_from(resp).is_err());
    }

    // CoverPosition
    #[test]
    fn test_cover_position_up() {
        let resp = OkResponse {
            args: vec![Value::String("Up".to_string())],
            options: ArgMap::new(),
        };
        let pos = CoverPosition::try_from(resp).unwrap();
        assert!(matches!(pos, CoverPosition::Up));
    }

    #[test]
    fn test_cover_position_down() {
        let resp = OkResponse {
            args: vec![Value::String("Down".to_string())],
            options: ArgMap::new(),
        };
        let pos = CoverPosition::try_from(resp).unwrap();
        assert!(matches!(pos, CoverPosition::Down));
    }

    #[test]
    fn test_cover_position_unknown() {
        let resp = OkResponse {
            args: vec![Value::String("Moving".to_string())],
            options: ArgMap::new(),
        };
        let pos = CoverPosition::try_from(resp).unwrap();
        assert!(matches!(pos, CoverPosition::Unknown));
    }

    // CoverHeatStatus
    #[test]
    fn test_cover_heat_status_on() {
        let resp = OkResponse {
            args: vec![Value::String("ON".to_string()), Value::Float(105.0)],
            options: ArgMap::new(),
        };
        let status = CoverHeatStatus::try_from(resp).unwrap();
        assert!(status.on);
        assert_eq!(status.temperature, 105.0);
    }

    #[test]
    fn test_cover_heat_status_off() {
        let resp = OkResponse {
            args: vec![Value::String("OFF".to_string()), Value::Float(25.0)],
            options: ArgMap::new(),
        };
        let status = CoverHeatStatus::try_from(resp).unwrap();
        assert!(!status.on);
        assert_eq!(status.temperature, 25.0);
    }

    #[test]
    fn test_cover_heat_status_missing_temp() {
        let resp = OkResponse {
            args: vec![Value::String("ON".to_string())],
            options: ArgMap::new(),
        };
        assert!(CoverHeatStatus::try_from(resp).is_err());
    }

    // TemperatureControlStatus
    #[test]
    fn test_temperature_control_status_with_zones() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("Zone1", Value::Bool(true))
                .with("Zone2", Value::Bool(false))
                .with("Fan1", Value::Bool(true))
                .with("Cover", Value::Bool(false)),
        };
        let status = TemperatureControlStatus::try_from(resp).unwrap();
        assert_eq!(status.zones, vec![true, false]);
        assert_eq!(status.fans, vec![true]);
        assert!(!status.cover);
    }

    #[test]
    fn test_temperature_control_status_empty() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new(),
        };
        let status = TemperatureControlStatus::try_from(resp).unwrap();
        assert!(status.zones.is_empty());
        assert!(status.fans.is_empty());
        assert!(!status.cover);
    }

    // PossibleRunProgress
    #[test]
    fn test_run_progress_not_running() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("RunMode", Value::String("-".to_string()))
                .with("Step", Value::String("-".to_string()))
                .with("RunTitle", Value::String("-".to_string()))
                .with("Cycle", Value::String("-".to_string()))
                .with("Stage", Value::String("-".to_string())),
        };
        let progress = PossibleRunProgress::try_from(resp).unwrap();
        assert!(matches!(progress, PossibleRunProgress::NotRunning(_)));
    }

    #[test]
    fn test_run_progress_running() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("RunMode", Value::String("Standard".to_string()))
                .with("Step", Value::String("1".to_string()))
                .with("RunTitle", Value::String("MyRun".to_string()))
                .with("Cycle", Value::String("5".to_string()))
                .with("Stage", Value::String("2".to_string())),
        };
        let progress = PossibleRunProgress::try_from(resp).unwrap();
        match progress {
            PossibleRunProgress::Running(rp) => {
                assert_eq!(rp.run_mode, "Standard");
                assert_eq!(rp.run_title, "MyRun");
                assert_eq!(rp.cycle, "5");
                assert_eq!(rp.stage, "2");
                assert_eq!(rp.step, "1");
            }
            _ => panic!("Expected Running"),
        }
    }

    #[test]
    fn test_run_progress_running_before_first_stage() {
        let resp = OkResponse::try_from(
            "-RunTitle=mc88-direct -Stage=- -Cycle=- -Step=- -RunMode=standard",
        )
        .unwrap();
        match PossibleRunProgress::try_from(resp).unwrap() {
            PossibleRunProgress::Running(rp) => {
                assert_eq!(rp.run_title, "mc88-direct");
                assert_eq!(rp.stage, "-");
                assert!(rp.reports_no_stage());
            }
            _ => panic!("Expected Running"),
        }
    }

    #[test]
    fn test_run_progress_no_title_is_not_running() {
        let resp = OkResponse::try_from("-RunTitle=- -Stage=- -Cycle=- -Step=- -RunMode=standard")
            .unwrap();
        assert!(matches!(
            PossibleRunProgress::try_from(resp).unwrap(),
            PossibleRunProgress::NotRunning(_)
        ));
    }

    #[test]
    fn test_stop_requested_reads_run_control() {
        for (reply, expected) in [("Stopped", true), ("-", false), ("Aborted", false)] {
            let resp = OkResponse::try_from(reply).unwrap();
            assert_eq!(
                StopRequested::try_from(resp).unwrap(),
                StopRequested(expected)
            );
        }
    }

    #[test]
    fn test_run_progress_running_before_first_step() {
        let resp = OkResponse::try_from(
            "-RunTitle=mc88-direct -Stage=PRERUN -Cycle=1 -Step=- -RunMode=standard",
        )
        .unwrap();
        match PossibleRunProgress::try_from(resp).unwrap() {
            PossibleRunProgress::Running(rp) => {
                assert_eq!(rp.stage, "PRERUN");
                assert_eq!(rp.cycle, "1");
                assert_eq!(rp.step, "-");
                assert!(!rp.reports_no_stage());
            }
            _ => panic!("Expected Running"),
        }
    }

    #[test]
    fn test_run_progress_unexpected_option() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("RunMode", Value::String("Standard".to_string()))
                .with("Step", Value::String("1".to_string()))
                .with("RunTitle", Value::String("MyRun".to_string()))
                .with("Cycle", Value::String("5".to_string()))
                .with("Stage", Value::String("2".to_string()))
                .with("Extra", Value::String("bad".to_string())),
        };
        assert!(PossibleRunProgress::try_from(resp).is_err());
    }

    // --- CommandBuilder::to_bytes tests ---

    #[test]
    fn test_power_query_to_bytes() {
        let bytes = PowerQuery.to_bytes();
        assert_eq!(&bytes, b"POW?");
    }

    #[test]
    fn test_power_set_on_to_bytes() {
        let bytes = PowerSet::on().to_bytes();
        assert_eq!(&bytes, b"POW ON");
    }

    #[test]
    fn test_power_set_off_to_bytes() {
        let bytes = PowerSet::off().to_bytes();
        assert_eq!(&bytes, b"POW OFF");
    }

    #[test]
    fn test_access_level_query_to_bytes() {
        let bytes = AccessLevelQuery.to_bytes();
        assert_eq!(&bytes, b"ACC?");
    }

    #[test]
    fn test_random_key_query_to_bytes() {
        let bytes = RandomKeyQuery.to_bytes();
        assert_eq!(&bytes, b"RAND?");
    }

    #[test]
    fn test_status_led_off_to_bytes() {
        assert_eq!(StatusLedOff.to_bytes(), b"LED:LightOFF");
    }

    #[test]
    fn test_restart_system_to_bytes() {
        assert_eq!(
            RestartSystem.to_bytes(),
            b"SYST:EXEC \"setprop ctl.restart zygote && setprop ctl.restart instrument\""
        );
    }

    #[test]
    fn test_restart_machine_to_bytes() {
        assert_eq!(RestartMachine.to_bytes(), b"SYST:EXEC \"sync; reboot\"");
    }

    #[test]
    fn test_unsubscribe_to_bytes() {
        let bytes = Unsubscribe::topic("Temperature").to_bytes();
        assert_eq!(&bytes, b"UNS Temperature");
    }

    #[test]
    fn test_drawer_status_query_to_bytes() {
        let bytes = DrawerStatusQuery.to_bytes();
        assert_eq!(&bytes, b"drawer?");
    }

    #[test]
    fn test_abort_run_to_bytes() {
        let bytes = AbortRun("myrun".to_string()).to_bytes();
        assert_eq!(&bytes, b"AbortRun myrun");
    }

    #[test]
    fn test_control_zones_query_to_bytes() {
        let bytes = ControlZonesQuery.to_bytes();
        assert_eq!(&bytes, b"TBC:ControlZones?");
    }

    // --- Unit conversion tests ---

    #[test]
    fn test_power_status_from_bool() {
        assert_eq!(PowerStatus::from(true), PowerStatus::On);
        assert_eq!(PowerStatus::from(false), PowerStatus::Off);
    }

    #[test]
    fn test_power_status_into_bool() {
        assert!(bool::from(PowerStatus::On));
        assert!(!bool::from(PowerStatus::Off));
    }

    #[test]
    fn test_access_level_from_string() {
        assert!(matches!(
            AccessLevel::try_from("guest".to_string()),
            Ok(AccessLevel::Guest)
        ));
        assert!(matches!(
            AccessLevel::try_from("OBSERVER".to_string()),
            Ok(AccessLevel::Observer)
        ));
        assert!(matches!(
            AccessLevel::try_from("Controller".to_string()),
            Ok(AccessLevel::Controller)
        ));
        assert!(matches!(
            AccessLevel::try_from("administrator".to_string()),
            Ok(AccessLevel::Administrator)
        ));
        assert!(matches!(
            AccessLevel::try_from("full".to_string()),
            Ok(AccessLevel::Full)
        ));
        assert!(AccessLevel::try_from("invalid".to_string()).is_err());
    }

    #[test]
    fn test_access_level_into_string() {
        assert_eq!(String::from(AccessLevel::Guest), "Guest");
        assert_eq!(String::from(AccessLevel::Controller), "Controller");
    }

    #[test]
    fn test_unit_try_from_ok_response_empty() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new(),
        };
        assert!(<()>::try_from(resp).is_ok());
    }

    #[test]
    fn test_unit_try_from_ok_response_nonempty() {
        let resp = OkResponse {
            args: vec![Value::String("unexpected".to_string())],
            options: ArgMap::new(),
        };
        assert!(<()>::try_from(resp).is_err());
    }

    // --- QuickStatus Display and to_html ---

    fn make_quick_status(
        running: bool,
        cover_on: bool,
        num_zones: usize,
        num_fans: usize,
    ) -> QuickStatus {
        let runprogress = if running {
            PossibleRunProgress::Running(RunProgress {
                run_mode: "Standard".to_string(),
                step: "1".to_string(),
                run_title: "TestRun".to_string(),
                cycle: "3".to_string(),
                stage: "2".to_string(),
            })
        } else {
            PossibleRunProgress::NotRunning(RunProgress {
                run_mode: "-".to_string(),
                step: "-".to_string(),
                run_title: "-".to_string(),
                cycle: "-".to_string(),
                stage: "-".to_string(),
            })
        };
        QuickStatus {
            power: PowerStatus::On,
            drawer: DrawerStatus::Closed,
            cover: CoverHeatStatus {
                on: cover_on,
                temperature: 105.0,
            },
            temperature_control: TemperatureControlStatus {
                zones: vec![true; num_zones],
                fans: vec![false; num_fans],
                cover: cover_on,
            },
            sample_temperatures: vec![25.0; num_zones],
            block_temperatures: vec![24.5; num_zones],
            set_temperatures: SetTemperatures {
                zones: vec![25.0; num_zones],
                fans: vec![44.0; num_fans],
                cover: 105.0,
            },
            runprogress,
        }
    }

    #[test]
    fn test_quick_status_display_not_running() {
        let qs = make_quick_status(false, false, 6, 1);
        let s = format!("{}", qs);
        assert!(s.contains("Power: On"));
        assert!(s.contains("Drawer: Closed"));
        assert!(s.contains("Cover:"));
    }

    #[test]
    fn test_quick_status_display_running() {
        let qs = make_quick_status(true, true, 6, 1);
        let s = format!("{}", qs);
        assert!(s.contains("Power: On"));
        assert!(s.contains("Drawer: Closed"));
    }

    #[test]
    fn test_quick_status_to_html_not_running_cover_off() {
        let qs = make_quick_status(false, false, 6, 1);
        let html = qs.to_html();
        assert!(html.contains("Not Running"));
        // {:?} wraps the &str in quotes, so check for the span content
        assert!(html.contains("color: blue"));
        assert!(html.contains("off"));
        // Zones should be bold (enabled)
        assert!(html.contains("<b>25.0°C</b>"));
        // Fans should be italic (disabled)
        assert!(html.contains("<i>44.0°C</i>"));
    }

    #[test]
    fn test_quick_status_to_html_running_cover_on() {
        let mut qs = make_quick_status(true, true, 6, 1);
        // Set a title with special HTML characters
        if let PossibleRunProgress::Running(ref mut rp) = qs.runprogress {
            rp.run_title = "Test&<Run>".to_string();
        }
        let html = qs.to_html();
        assert!(html.contains("color: red"));
        // HTML entity escaping
        assert!(html.contains("Test&amp;&lt;Run&gt;"));
        assert!(html.contains("Running"));
        assert!(html.contains("Stage 2"));
        assert!(html.contains("Cycle 3"));
        assert!(html.contains("Step 1"));
    }

    #[test]
    fn test_quick_status_to_html_running_without_stage() {
        let mut qs = make_quick_status(true, true, 6, 1);
        if let PossibleRunProgress::Running(ref mut rp) = qs.runprogress {
            rp.stage = "-".to_string();
            rp.cycle = "-".to_string();
            rp.step = "-".to_string();
        }
        let html = qs.to_html();
        assert!(html.contains("Running TestRun: no stage reported"));
        assert!(!html.contains("Stage"));
    }

    #[test]
    fn test_quick_status_to_html_single_zone_fan() {
        let qs = make_quick_status(false, true, 1, 1);
        let html = qs.to_html();
        assert!(html.contains("Zone1:"));
        assert!(html.contains("Fan1:"));
        // Cover should be bold (on)
        assert!(html.contains("<b>105.0°C</b>"));
    }

    #[test]
    fn test_quick_status_try_from_too_few_args() {
        let resp = OkResponse {
            args: vec![
                Value::String("ON".to_string()),
                Value::String("Closed".to_string()),
            ],
            options: ArgMap::new(),
        };
        let result = QuickStatus::try_from(resp);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("expected 8"));
    }

    // --- CoverPosition edge cases ---

    #[test]
    fn test_cover_position_from_bool_true() {
        let resp = OkResponse {
            args: vec![Value::Bool(true)],
            options: ArgMap::new(),
        };
        let pos = CoverPosition::try_from(resp).unwrap();
        assert!(matches!(pos, CoverPosition::Up));
    }

    #[test]
    fn test_cover_position_from_bool_false() {
        let resp = OkResponse {
            args: vec![Value::Bool(false)],
            options: ArgMap::new(),
        };
        let pos = CoverPosition::try_from(resp).unwrap();
        assert!(matches!(pos, CoverPosition::Down));
    }

    #[test]
    fn test_cover_position_from_unknown_string() {
        let resp = OkResponse {
            args: vec![Value::String("Wiggling".to_string())],
            options: ArgMap::new(),
        };
        let pos = CoverPosition::try_from(resp).unwrap();
        assert!(matches!(pos, CoverPosition::Unknown));
    }

    #[test]
    fn test_cover_position_from_empty_args() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new(),
        };
        let pos = CoverPosition::try_from(resp).unwrap();
        assert!(matches!(pos, CoverPosition::Unknown));
    }

    // --- CoverHeatStatus edge cases ---

    #[test]
    fn test_cover_heat_from_bool_on() {
        let resp = OkResponse {
            args: vec![Value::Bool(true), Value::Float(105.0)],
            options: ArgMap::new(),
        };
        let status = CoverHeatStatus::try_from(resp).unwrap();
        assert!(status.on);
        assert_eq!(status.temperature, 105.0);
    }

    #[test]
    fn test_cover_heat_from_string_off() {
        let resp = OkResponse {
            args: vec![Value::String("Off".to_string()), Value::Float(25.0)],
            options: ArgMap::new(),
        };
        let status = CoverHeatStatus::try_from(resp).unwrap();
        assert!(!status.on);
        assert_eq!(status.temperature, 25.0);
    }

    #[test]
    fn test_cover_heat_invalid_position_string() {
        let resp = OkResponse {
            args: vec![Value::String("maybe".to_string()), Value::Float(25.0)],
            options: ArgMap::new(),
        };
        assert!(CoverHeatStatus::try_from(resp).is_err());
    }

    #[test]
    fn test_cover_heat_invalid_type() {
        let resp = OkResponse {
            args: vec![Value::Int(42), Value::Float(25.0)],
            options: ArgMap::new(),
        };
        assert!(CoverHeatStatus::try_from(resp).is_err());
    }

    // --- DrawerStatus from Bool ---

    #[test]
    fn test_drawer_status_from_bool_true() {
        let resp = OkResponse {
            args: vec![Value::Bool(true)],
            options: ArgMap::new(),
        };
        let status = DrawerStatus::try_from(resp).unwrap();
        assert!(matches!(status, DrawerStatus::Open));
    }

    #[test]
    fn test_drawer_status_from_bool_false() {
        let resp = OkResponse {
            args: vec![Value::Bool(false)],
            options: ArgMap::new(),
        };
        let status = DrawerStatus::try_from(resp).unwrap();
        assert!(matches!(status, DrawerStatus::Closed));
    }

    // --- PowerStatus from Bool false ---

    #[test]
    fn test_power_status_bool_false() {
        let resp = OkResponse {
            args: vec![Value::Bool(false)],
            options: ArgMap::new(),
        };
        let status = PowerStatus::try_from(resp).unwrap();
        assert_eq!(status, PowerStatus::Off);
    }

    #[test]
    fn test_power_status_from_float_error() {
        let resp = OkResponse {
            args: vec![Value::Float(1.0)],
            options: ArgMap::new(),
        };
        assert!(PowerStatus::try_from(resp).is_err());
    }

    // --- PossibleRunProgress edge cases ---

    #[test]
    fn test_run_progress_missing_run_mode() {
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("Step", Value::String("-".to_string()))
                .with("RunTitle", Value::String("-".to_string()))
                .with("Cycle", Value::String("-".to_string()))
                .with("Stage", Value::String("-".to_string())),
        };
        assert!(PossibleRunProgress::try_from(resp).is_err());
    }

    #[test]
    fn test_run_progress_not_running_with_nonempty() {
        // Not running (RunMode="-") but step is not "-" — should warn but still Ok
        let resp = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("RunMode", Value::String("-".to_string()))
                .with("Step", Value::String("1".to_string()))
                .with("RunTitle", Value::String("-".to_string()))
                .with("Cycle", Value::String("-".to_string()))
                .with("Stage", Value::String("-".to_string())),
        };
        let result = PossibleRunProgress::try_from(resp).unwrap();
        assert!(matches!(result, PossibleRunProgress::NotRunning(_)));
    }

    #[test]
    fn test_run_progress_running_with_args_error() {
        let resp = OkResponse {
            args: vec![Value::String("extra".to_string())],
            options: ArgMap::new()
                .with("RunMode", Value::String("Standard".to_string()))
                .with("Step", Value::String("1".to_string()))
                .with("RunTitle", Value::String("MyRun".to_string()))
                .with("Cycle", Value::String("5".to_string()))
                .with("Stage", Value::String("2".to_string())),
        };
        assert!(PossibleRunProgress::try_from(resp).is_err());
    }

    // --- CommandBuilder to_bytes for remaining commands ---

    #[test]
    fn test_stop_run_to_bytes() {
        let bytes = StopRun("myrun".to_string()).to_bytes();
        assert_eq!(&bytes, b"StopRun myrun");
    }

    #[test]
    fn test_set_temperatures_invalid_zone_key() {
        let ok_response = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("ZoneABC", Value::Float(25.0))
                .with("Cover", Value::Float(30.0)),
        };
        let result = SetTemperatures::try_from(ok_response);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid zone number"));
    }

    #[test]
    fn test_set_temperatures_invalid_fan_key() {
        let ok_response = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("FanXYZ", Value::Float(44.0))
                .with("Cover", Value::Float(30.0)),
        };
        let result = SetTemperatures::try_from(ok_response);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid fan number"));
    }

    #[test]
    fn test_temperature_control_invalid_zone_key() {
        let ok_response = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("ZoneABC", Value::Bool(true))
                .with("Cover", Value::Bool(false)),
        };
        let result = TemperatureControlStatus::try_from(ok_response);
        assert!(result.is_err());
    }

    #[test]
    fn test_temperature_control_out_of_order_zones() {
        let mut options = ArgMap::new();
        options.insert("Zone2", Value::Bool(true));
        options.insert("Zone1", Value::Bool(false));
        options.insert("Cover", Value::Bool(false));

        let ok_response = OkResponse {
            args: vec![],
            options,
        };

        let result = TemperatureControlStatus::try_from(ok_response);
        assert!(result.is_err());
    }

    #[test]
    fn test_temperature_control_out_of_order_fans() {
        let ok_response = OkResponse {
            args: vec![],
            options: ArgMap::new()
                .with("Fan2", Value::Bool(true))
                .with("Cover", Value::Bool(false)),
        };
        let result = TemperatureControlStatus::try_from(ok_response);
        assert!(result.is_err());
    }

    #[test]
    fn test_quick_status_query_to_bytes() {
        let bytes = QuickStatusQuery.to_bytes();
        assert!(bytes.starts_with(b"RET $(POW?)"));
    }

    // ---- RunStatus tests ----

    #[test]
    fn test_run_status_parse_basic() {
        let response = b"TestRun 2 5 3 10 1 42 Running";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.name, "TestRun");
        assert_eq!(status.stage, 2);
        assert_eq!(status.stage_name, "2");
        assert_eq!(status.num_stages, 5);
        assert_eq!(status.cycle, 3);
        assert_eq!(status.num_cycles, 10);
        assert_eq!(status.step, 1);
        assert_eq!(status.point, 42);
        assert_eq!(status.state, "Running");
    }

    #[test]
    fn test_run_status_parse_pause_operation() {
        for operation in ["Pause", "Paused", "paused -time=30 -remaining=29"] {
            let response = format!("TestRun 2 5 3 10 1 42 Running \"{operation}\"");
            let status = RunStatus::parse(response.as_bytes()).unwrap();
            assert_eq!(status.state, "Paused");
            assert_eq!(status.point, 42);
        }
        let status = RunStatus::parse_no_counts(b"TestRun 2 3 1 42 Running Pause").unwrap();
        assert_eq!(status.state, "Paused");
    }

    #[test]
    fn test_run_status_no_counts_without_operation() {
        assert!(!RunStatus::COMMAND_NO_COUNTS
            .windows(b"OPeration".len())
            .any(|window| window == b"OPeration"));
        let status = RunStatus::parse_no_counts(b"TestRun 2 3 1 42 Running").unwrap();
        assert_eq!(status.state, "Unknown");
        assert_eq!(status.point, 42);
        let status = RunStatus::parse_no_counts(b"- -1 -1 -1 -1 Idle").unwrap();
        assert_eq!(status.state, "Idle");
    }

    #[test]
    fn test_run_status_operation_preserves_other_states() {
        for (response, expected) in [
            ("- -1 -1 -1 -1 -1 -1 Idle Pause", "Idle"),
            ("TestRun 2 5 3 10 1 42 Error Pause", "Error"),
            ("TestRun 2 5 3 10 1 42 Running Hold", "Running"),
            ("TestRun 2 5 3 10 1 42 Running PausePending", "Running"),
        ] {
            let status = RunStatus::parse(response.as_bytes()).unwrap();
            assert_eq!(status.state, expected);
        }
    }

    #[test]
    fn test_run_status_parse_defaults() {
        let response = b"- -1 -1 -1 -1 -1 -1 Idle";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.name, "-");
        assert_eq!(status.stage, -1);
        assert_eq!(status.stage_name, "-1");
        assert_eq!(status.state, "Idle");
    }

    #[test]
    fn test_run_status_parse_prerun_stage() {
        let response = b"MyRun PRERUN 5 1 10 1 0 Running";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.stage, 0);
        assert_eq!(status.stage_name, "PRERUN");
    }

    #[test]
    fn test_run_status_parse_postrun_stage() {
        let response = b"MyRun POSTRun 5 1 10 1 0 Complete";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.stage, 6);
        assert_eq!(status.num_stages, 5);
        assert_eq!(status.stage_name, "POSTRun");
    }

    #[test]
    fn test_run_status_parse_xml_tag_name() {
        let response = b"\"<run.name>Test Run</run.name>\" 1 3 1 10 1 5 Running";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.name, "Test Run");
    }

    #[test]
    fn test_run_status_parse_quoted_name() {
        let response = b"\"My Experiment\" 1 3 1 10 1 5 Running";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.name, "My Experiment");
    }

    #[test]
    fn test_run_status_parse_too_few_tokens() {
        let response = b"TestRun 2 5";
        assert!(RunStatus::parse(response).is_err());
    }

    #[test]
    fn test_run_status_parse_missing_counts() {
        let response = b"TestRun 2 3 1 42 Running";
        let status = RunStatus::parse_no_counts(response).unwrap();
        assert_eq!(status.name, "TestRun");
        assert_eq!(status.stage, 2);
        assert_eq!(status.num_stages, -1);
        assert_eq!(status.cycle, 3);
        assert_eq!(status.num_cycles, -1);
        assert_eq!(status.step, 1);
        assert_eq!(status.point, 42);
        assert_eq!(status.state, "Unknown");
    }

    #[test]
    fn test_run_status_parse_postrun_without_stage_count() {
        let response = b"MyRun POSTRUN 40 1 0 Complete";
        let status = RunStatus::parse_no_counts(response).unwrap();
        assert_eq!(status.stage_name, "POSTRUN");
        assert_eq!(status.num_stages, -1);
        assert_eq!(status.stage, -1);
        assert_eq!(status.state, "Complete");
    }

    #[test]
    fn test_run_status_with_counts() {
        let status = RunStatus::parse_no_counts(b"MyRun POSTRUN 40 1 0 Complete").unwrap();
        let status = status.with_counts(5, -1);
        assert_eq!(status.stage, 6);
        assert_eq!(status.num_stages, 5);
        assert_eq!(status.num_cycles, -1);
    }

    #[test]
    fn test_run_status_parse_idle_marked_counts() {
        // What a QS5 sends when no run is in progress: both protocol variables
        // are missing, so each count field is the marker on its own.
        let response = b"- -1 = -1 = -1 -1 Idle";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.name, "-");
        assert_eq!(status.stage_name, "-1");
        assert_eq!(status.stage, -1);
        assert_eq!(status.num_stages, -1);
        assert_eq!(status.cycle, -1);
        assert_eq!(status.num_cycles, -1);
        assert_eq!(status.step, -1);
        assert_eq!(status.point, -1);
        assert_eq!(status.state, "Idle");
    }

    #[test]
    fn test_run_status_parse_idle_discards_stale_point() {
        // The machine keeps the last point of the previous run rather than
        // clearing it when the run ends.
        let response = b"- -1 = -1 = -1 7 Idle";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.point, -1);
    }

    #[test]
    fn test_run_status_parse_running_keeps_point() {
        let response = b"MyRun 2 =3 7 =40 1 5 Running";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.point, 5);
    }

    #[test]
    fn test_run_status_parse_marked_counts() {
        let response = b"TestRun 2 =5 3 =10 1 42 Running";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.stage, 2);
        assert_eq!(status.num_stages, 5);
        assert_eq!(status.cycle, 3);
        assert_eq!(status.num_cycles, 10);
        assert_eq!(status.state, "Running");
    }

    #[test]
    fn test_run_status_parse_prerun_without_stage_count() {
        // In PRERUN the stage count variable does not exist, but the number of
        // stages does.
        let response = b"TestRun PRERUN =5 -1 = -1 -1 Running";
        let status = RunStatus::parse(response).unwrap();
        assert_eq!(status.stage, 0);
        assert_eq!(status.num_stages, 5);
        assert_eq!(status.num_cycles, -1);
        assert_eq!(status.state, "Running");
    }

    #[test]
    fn test_run_status_command() {
        assert!(RunStatus::COMMAND.starts_with(b"RET "));
        assert!(!RunStatus::COMMAND.windows(2).any(|window| window == b"$["));
        assert_eq!(
            RunStatus::COMMAND
                .windows(b"PROTODEF:VAR?".len())
                .filter(|window| *window == b"PROTODEF:VAR?")
                .count(),
            2
        );
        // Both lookups must be marked, or a missing variable collapses the reply.
        assert_eq!(
            RunStatus::COMMAND
                .windows(b"\"=$(PROTODEF:VAR?".len())
                .filter(|window| *window == b"\"=$(PROTODEF:VAR?")
                .count(),
            2
        );
    }

    #[test]
    fn remaining_time_parses_seconds_and_unavailable() {
        let seconds = RemainingTime::try_from(OkResponse {
            args: vec![Value::Int(3723)],
            options: ArgMap::new(),
        })
        .unwrap();
        assert_eq!(seconds, RemainingTime(Some(3723)));

        let unavailable = RemainingTime::try_from(OkResponse {
            args: vec![Value::String("-".to_string())],
            options: ArgMap::new(),
        })
        .unwrap();
        assert_eq!(unavailable, RemainingTime(None));
    }

    #[test]
    fn remaining_time_rejects_malformed_values() {
        let response = OkResponse {
            args: vec![Value::String("soon".to_string())],
            options: ArgMap::new(),
        };
        assert!(RemainingTime::try_from(response).is_err());
    }

    #[test]
    fn experiment_compile_renders_a_typed_block_command() {
        assert_eq!(
            ExperimentCompile {
                name: "Run name".to_string(),
            }
            .to_bytes(),
            br#"EXP:RUN -asynchronous <block> zip "Run name.eds" "Run name" </block>"#
        );
    }

    #[test]
    fn file_move_and_collected_commands_quote_run_names() {
        assert_eq!(
            FileMove {
                source: "experiments:Run name.eds".to_string(),
                destination: "public_run_complete:Run name.eds".to_string(),
            }
            .to_bytes(),
            br#"FILE:MOVE "experiments:Run name.eds" "public_run_complete:Run name.eds""#
        );
        assert_eq!(
            ExperimentCollected {
                name: "Run name".to_string(),
            }
            .to_bytes(),
            br#"EXP:ATTR= "Run name" collected true"#
        );
    }

    // ---- MachineStatus tests ----

    #[test]
    fn test_machine_status_parse_basic() {
        let response = br#"Closed On off "25.0 25.1 25.2 25.3 25.4 25.5" "24.9 25.0 25.1 25.2 25.3 25.4" 30.5 "-Zone1=25.0 -Zone2=25.0 -Fan1=44.0 -Cover=30.0" "-Zone1=True -Zone2=True -Fan1=True -Cover=True" 35.2"#;
        let status = MachineStatus::parse(response).unwrap();
        assert_eq!(status.drawer, "Closed");
        assert_eq!(status.cover, "On");
        assert_eq!(status.lamp_status, "off");
        assert_eq!(status.sample_temperatures.len(), 6);
        assert!((status.sample_temperatures[0] - 25.0).abs() < 0.01);
        assert_eq!(status.block_temperatures.len(), 6);
        assert!((status.cover_temperature - 30.5).abs() < 0.01);
        assert_eq!(status.target_temperatures.len(), 4);
        assert!((status.target_temperatures["Zone1"] - 25.0).abs() < 0.01);
        assert!((status.target_temperatures["Fan1"] - 44.0).abs() < 0.01);
        assert_eq!(status.target_controlled.len(), 4);
        assert!(status.target_controlled["Zone1"]);
        assert!(status.target_controlled["Cover"]);
        assert!((status.led_temperature - 35.2).abs() < 0.01);
    }

    #[test]
    fn test_machine_status_parse_too_few_tokens() {
        let response = b"Closed On off";
        assert!(MachineStatus::parse(response).is_err());
    }

    #[test]
    fn test_machine_status_parse_noeval() {
        let response = br#"Closed 1 "25.0 25.1 25.2 25.3 25.4 25.5" "24.9 25.0 25.1 25.2 25.3 25.4" 30.5 "-Zone1=25.0 -Cover=30.0" "-Zone1=False -Cover=True" 35.2"#;
        let status = MachineStatus::parse_noeval(response).unwrap();
        assert_eq!(status.drawer, "Closed");
        assert_eq!(status.cover, "Down");
        assert_eq!(status.lamp_status, "unknown");
        assert_eq!(status.sample_temperatures.len(), 6);
        assert_eq!(status.block_temperatures.len(), 6);
        assert!((status.cover_temperature - 30.5).abs() < 0.01);
        assert!((status.target_temperatures["Zone1"] - 25.0).abs() < 0.01);
        assert!(!status.target_controlled["Zone1"]);
        assert!(status.target_controlled["Cover"]);
        assert!((status.led_temperature - 35.2).abs() < 0.01);
    }

    #[test]
    fn test_machine_status_command() {
        assert!(MachineStatus::COMMAND.starts_with(b"RET "));
    }

    #[test]
    fn test_machine_status_noeval_command_asks_is_cover_engaged() {
        let command = std::str::from_utf8(MachineStatus::COMMAND_NOEVAL).unwrap();
        assert!(command.starts_with("RET $(DRAWER?) $(IsCoverEngaged?) "));
        assert!(!command.contains("ENG?"));
    }
}
