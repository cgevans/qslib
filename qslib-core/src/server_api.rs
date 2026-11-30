//! JSON data types of the qslib-server HTTP API, shared by the server and
//! its clients.

use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::commands::{
    AccessState, BlockStatus, ErrorLogEntry, MachineStatus, PowerStatus, RunStatus, StatusLedState,
};

/// Process and managed-connection health, from `GET /health`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthDto {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub executable_sha256: String,
    #[serde(default)]
    pub uptime_s: u64,
    #[serde(default)]
    pub ready: bool,
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub current_access: Option<AccessDto>,
    #[serde(default)]
    pub last_successful_command: Option<DateTime<Utc>>,
    #[serde(default)]
    pub reconnect_count: u64,
    #[serde(default)]
    pub queue_depth: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccessDto {
    pub level: String,
    pub exclusive: bool,
    pub stealth: bool,
}

impl From<AccessState> for AccessDto {
    fn from(value: AccessState) -> Self {
        Self {
            level: String::from(value.level).to_ascii_lowercase(),
            exclusive: value.exclusive,
            stealth: value.stealth,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndicatorDto {
    pub color: Option<String>,
    pub mode: String,
}

impl From<StatusLedState> for IndicatorDto {
    fn from(value: StatusLedState) -> Self {
        Self {
            color: value.color.map(|color| color.name().to_ascii_lowercase()),
            mode: value.mode.name().to_ascii_lowercase(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockDto {
    pub enabled: bool,
    #[serde(deserialize_with = "nan_if_null")]
    pub target_c: f64,
}

impl From<BlockStatus> for BlockDto {
    fn from(value: BlockStatus) -> Self {
        Self {
            enabled: value.enabled,
            target_c: value.target_c,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunStatusDto {
    pub name: String,
    pub stage: i64,
    pub stage_name: String,
    pub num_stages: i64,
    pub cycle: i64,
    pub num_cycles: i64,
    pub step: i64,
    pub point: i64,
    pub state: String,
    #[serde(default)]
    pub remaining_time_s: Option<i64>,
}

impl RunStatusDto {
    pub fn from_parts(value: RunStatus, remaining_time_s: Option<i64>) -> Self {
        Self {
            name: value.name,
            stage: value.stage,
            stage_name: value.stage_name,
            num_stages: value.num_stages,
            cycle: value.cycle,
            num_cycles: value.num_cycles,
            step: value.step,
            point: value.point,
            state: value.state,
            remaining_time_s,
        }
    }
}

impl From<RunStatus> for RunStatusDto {
    fn from(value: RunStatus) -> Self {
        Self::from_parts(value, None)
    }
}

/// Active protocol; `scpi` is the authoritative definition.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunningProtocolDto {
    pub name: String,
    pub sample_volume: f64,
    pub run_mode: String,
    pub scpi: String,
}

/// One of the instrument's operating system logs, as returned by
/// `GET /api/v1/instrument/system-logs/{name}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemLogDto {
    pub name: String,
    pub text: String,
}

/// The instrument's error log, as returned by `GET /api/v1/instrument/errors`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorLogDto {
    /// The most recent entries since the InstrumentServer started, oldest
    /// first.
    pub errors: Vec<ErrorLogEntryDto>,
}

/// An entry of the instrument's error log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorLogEntryDto {
    pub timestamp: Option<f64>,
    pub severity: Option<String>,
    pub subsystem: Option<String>,
    pub id: Option<String>,
    pub text: Option<String>,
    pub data: Option<String>,
    pub line: String,
}

impl From<ErrorLogEntry> for ErrorLogEntryDto {
    fn from(value: ErrorLogEntry) -> Self {
        Self {
            timestamp: value.timestamp,
            severity: value.severity,
            subsystem: value.subsystem,
            id: value.id,
            text: value.text,
            data: value.data,
            line: value.line,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentStatusDto {
    pub observed_at: DateTime<Utc>,
    pub power_enabled: bool,
    pub block: BlockDto,
    pub zone_count: usize,
    pub drawer: String,
    pub cover: String,
    pub lamp_status: String,
    /// Temperatures of the sample zones, in zone order.
    #[serde(deserialize_with = "nan_if_null_list")]
    pub sample_temperatures_c: Vec<f64>,
    /// Readings of the block sensors, in sensor order.
    #[serde(deserialize_with = "nan_if_null_list")]
    pub block_temperatures_c: Vec<f64>,
    #[serde(deserialize_with = "nan_if_null")]
    pub cover_temperature_c: f64,
    #[serde(deserialize_with = "nan_if_null_map")]
    pub target_temperatures_c: HashMap<String, f64>,
    pub target_controlled: HashMap<String, bool>,
    #[serde(deserialize_with = "nan_if_null")]
    pub led_temperature_c: f64,
    pub indicator: IndicatorDto,
    pub run: RunStatusDto,
    /// The instrument's error count (`ERRor?`), above zero in the Error
    /// state, or `None` if the instrument refused the query.
    #[serde(default)]
    pub error_count: Option<usize>,
    /// While the instrument is in the Error state, the most recent Fatal
    /// entries of its error log, oldest first; otherwise empty.
    #[serde(default)]
    pub fatal_errors: Vec<ErrorLogEntryDto>,
}

impl InstrumentStatusDto {
    pub fn from_parts(
        machine: MachineStatus,
        power: PowerStatus,
        block: BlockStatus,
        zone_count: usize,
        indicator: StatusLedState,
        run: RunStatus,
        remaining_time_s: Option<i64>,
    ) -> Self {
        Self {
            observed_at: Utc::now(),
            power_enabled: matches!(power, PowerStatus::On),
            block: block.into(),
            zone_count,
            drawer: machine.drawer,
            cover: machine.cover,
            lamp_status: machine.lamp_status,
            sample_temperatures_c: machine.sample_temperatures,
            block_temperatures_c: machine.block_temperatures,
            cover_temperature_c: machine.cover_temperature,
            target_temperatures_c: machine.target_temperatures,
            target_controlled: machine.target_controlled,
            led_temperature_c: machine.led_temperature,
            indicator: indicator.into(),
            run: RunStatusDto::from_parts(run, remaining_time_s),
            error_count: None,
            fatal_errors: Vec::new(),
        }
    }
}

// serde_json writes a NaN temperature, which the instrument can report, as
// null. These read null back as NaN, so that list positions, which identify
// zones and sensors, are kept.
fn nan_if_null<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    Ok(Option::<f64>::deserialize(deserializer)?.unwrap_or(f64::NAN))
}

fn nan_if_null_list<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<f64>, D::Error> {
    Ok(Vec::<Option<f64>>::deserialize(deserializer)?
        .into_iter()
        .map(|value| value.unwrap_or(f64::NAN))
        .collect())
}

fn nan_if_null_map<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<HashMap<String, f64>, D::Error> {
    Ok(HashMap::<String, Option<f64>>::deserialize(deserializer)?
        .into_iter()
        .map(|(key, value)| (key, value.unwrap_or(f64::NAN)))
        .collect())
}

/// One absolute instrument filesystem root and the named context serving it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileContextRoot {
    pub root: String,
    pub context: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilitiesDto {
    pub api_version: String,
    #[serde(default)]
    pub resources: Vec<String>,
    #[serde(default)]
    pub file_contexts: Vec<String>,
    /// Ordered longest-prefix-first so absolute instrument paths resolve to
    /// the most specific context.
    #[serde(default)]
    pub file_context_roots: Vec<FileContextRoot>,
    pub max_access: String,
    pub sse: bool,
    #[serde(default)]
    pub sse_cursor_format: String,
    #[serde(default)]
    pub sse_event_context: bool,
    #[serde(default)]
    pub sse_initial_snapshot: bool,
    pub raw_scpi: bool,
    pub scpi_tunnel: bool,
    pub file_writes: bool,
    pub controls: bool,
}

impl CapabilitiesDto {
    pub fn supports(&self, resource: &str) -> bool {
        self.resources.iter().any(|candidate| candidate == resource)
    }
}

/// A directory listing entry, with its path relative to the listed directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListEntryDto {
    pub path: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub size: u64,
    pub mtime: f64,
    pub atime: f64,
    pub ctime: f64,
    pub attributes: BTreeMap<String, Value>,
}

/// Body of `POST` to the `start-run` template.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StartRunRequest {
    pub experiment: String,
    pub package_etag: String,
    pub overwrite: String,
    #[serde(default)]
    pub require_exclusive: bool,
    #[serde(default = "default_true")]
    pub require_drawer_check: bool,
}

fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nan_temperatures_are_sent_as_null_and_read_back_in_place() {
        let status = InstrumentStatusDto {
            observed_at: Utc::now(),
            power_enabled: true,
            block: BlockDto {
                enabled: true,
                target_c: f64::NAN,
            },
            zone_count: 3,
            drawer: "Closed".to_string(),
            cover: "Down".to_string(),
            lamp_status: "Off".to_string(),
            sample_temperatures_c: vec![25.0, f64::NAN, 26.0],
            block_temperatures_c: vec![f64::NAN, 25.5],
            cover_temperature_c: f64::NAN,
            target_temperatures_c: [("Zone1".to_string(), f64::NAN)].into_iter().collect(),
            target_controlled: HashMap::new(),
            led_temperature_c: f64::NAN,
            indicator: IndicatorDto {
                color: None,
                mode: "off".to_string(),
            },
            run: RunStatusDto {
                name: "-".to_string(),
                stage: -1,
                stage_name: "-".to_string(),
                num_stages: -1,
                cycle: -1,
                num_cycles: -1,
                step: -1,
                point: -1,
                state: "Idle".to_string(),
                remaining_time_s: None,
            },
            error_count: None,
            fatal_errors: Vec::new(),
        };
        let json = serde_json::to_value(&status).unwrap();
        assert_eq!(
            json["sample_temperatures_c"],
            serde_json::json!([25.0, null, 26.0])
        );
        assert_eq!(json["cover_temperature_c"], Value::Null);

        let read: InstrumentStatusDto = serde_json::from_value(json).unwrap();
        assert_eq!(read.sample_temperatures_c.len(), 3);
        assert_eq!(read.sample_temperatures_c[0], 25.0);
        assert!(read.sample_temperatures_c[1].is_nan());
        assert_eq!(read.sample_temperatures_c[2], 26.0);
        assert!(read.block_temperatures_c[0].is_nan());
        assert_eq!(read.block_temperatures_c[1], 25.5);
        assert!(read.cover_temperature_c.is_nan());
        assert!(read.led_temperature_c.is_nan());
        assert!(read.block.target_c.is_nan());
        assert!(read.target_temperatures_c["Zone1"].is_nan());
    }
}
