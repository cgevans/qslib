//! Conversion of instrument log messages to InfluxDB points.

use crate::direct::{docollect, refresh_state};
use crate::line_protocol::parse_data_point;
use crate::state::MachineState;
use anyhow::Result;
use influxdb2::models::DataPoint;
use log::{debug, error};
use qslib::com::QSConnection;
use qslib::commands::ErrorLogEntry;
use qslib::data::PlateData;
use qslib::parser::{LogMessage, OkResponse};
use qslib::plate_setup::PlateSetup;
use std::sync::Arc;

pub(crate) fn ledstatus_to_lineprotocol(
    msg: &LogMessage,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<DataPoint>> {
    debug_assert!(msg.topic == "LEDStatus");
    // LEDStatus uses whitespace-separated key:value fields, not SCPI options.

    let mut fields = Vec::with_capacity(4);
    let args = msg.message.split_ascii_whitespace();
    for arg in args {
        let (key, value) = arg
            .split_once(':')
            .ok_or(anyhow::anyhow!("Invalid format"))?;
        let val = value.parse::<f64>()?;
        fields.push((key.to_lowercase(), val));
    }
    Ok(vec![
        fields
            .into_iter()
            .fold(
                DataPoint::builder("lamp").tag("machine", machine_name),
                |builder, (key, value)| builder.field(key, value),
            )
            .timestamp(
                timestamp
                    .timestamp_nanos_opt()
                    .ok_or(anyhow::anyhow!("Timestamp out of range"))? as i64,
            )
            .build()?,
    ])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CollectionPosition {
    pub(crate) stage: i64,
    pub(crate) cycle: i64,
    pub(crate) step: i64,
    pub(crate) point: i64,
}

pub(crate) fn parse_run_message(msg: &LogMessage) -> Result<(&str, OkResponse)> {
    let mut parts = msg.message.splitn(2, ' ');
    let action = parts
        .next()
        .filter(|action| !action.is_empty())
        .ok_or_else(|| anyhow::anyhow!("Missing action"))?;
    let remaining = parts.next().unwrap_or("");
    let content = OkResponse::parse(&mut remaining.as_bytes())
        .map_err(|error| anyhow::anyhow!("Invalid message: {error}"))?;
    Ok((action, content))
}

pub(crate) fn collection_position(content: &OkResponse) -> Result<CollectionPosition> {
    Ok(CollectionPosition {
        stage: integer_option(content, "stage", "Collected")?,
        cycle: integer_option(content, "cycle", "Collected")?,
        step: integer_option(content, "step", "Collected")?,
        point: integer_option(content, "point", "Collected")?,
    })
}

fn integer_option(content: &OkResponse, name: &str, action: &str) -> Result<i64> {
    content
        .options
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("Missing {name} in {action} message"))?
        .to_string()
        .parse::<i64>()
        .map_err(|error| anyhow::anyhow!("Invalid {name} value: {error}"))
}

fn string_option(content: &OkResponse, name: &str, action: &str) -> Result<String> {
    Ok(content
        .options
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("Missing {name} in {action} message"))?
        .to_string())
}

/// Points for the filter data of one collection, followed once by the plate
/// setup.
pub(crate) fn collection_points(
    plates: &[PlateData],
    run: Option<&str>,
    plate_setup: Option<&PlateSetup>,
    setpoints: &[f64],
    timestamp: chrono::DateTime<chrono::Utc>,
    machine_name: &str,
) -> Result<Vec<DataPoint>> {
    let samples = plate_setup.map(|plate| plate.well_samples_as_array());
    let mut lines = Vec::new();
    for plate in plates {
        lines.extend(
            plate
                .to_lineprotocol(run, samples.as_deref(), Some(setpoints), None)
                .map_err(|error| anyhow::anyhow!("Error converting to line protocol: {error}"))?,
        );
    }
    if let Some(plate_setup) = plate_setup {
        let ts = timestamp
            .timestamp_nanos_opt()
            .ok_or_else(|| anyhow::anyhow!("Timestamp out of range"))?;
        lines.extend(plate_setup.to_lineprotocol(ts, run, None));
    }
    lines
        .iter()
        .map(|line| {
            parse_data_point(line, machine_name)
                .map_err(|error| anyhow::anyhow!("Error parsing line protocol {line:?}: {error}"))
        })
        .collect()
}

pub(crate) async fn run_to_lineprotocol(
    msg: &LogMessage,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
    con: Option<Arc<QSConnection>>,
    state: &mut MachineState,
) -> Result<Vec<DataPoint>> {
    let mut points = Vec::new();
    let (action, content) = parse_run_message(msg)?;

    // Without a direct query, retain the run identity carried by the event.
    if con.is_none() {
        if action == "Starting" {
            state.run_name = content.args.first().map(ToString::to_string);
        } else if let Some(run) = content.options.get("run") {
            state.run_name = Some(run.to_string());
        }
    }

    let ts = timestamp
        .timestamp_nanos_opt()
        .ok_or(anyhow::anyhow!("Timestamp out of range"))? as i64;
    let mut point = DataPoint::builder("run_action")
        .tag("machine", machine_name)
        .tag("type", action.to_lowercase())
        .timestamp(ts);
    let run_name = match con.as_ref() {
        Some(con) => con
            .get_current_run_name()
            .await
            .map_err(|e| anyhow::anyhow!("Error getting current run name: {}", e))?,
        None => state.run_name.clone(),
    };
    if let Some(run_name) = run_name {
        point = point.field("run_name", run_name);
    }

    match action {
        "Stage" => {
            let stage_name = content
                .args
                .first()
                .ok_or(anyhow::anyhow!("Missing Stage value"))?
                .to_string();
            // Event context supplies POSTRun's last numeric stage.
            let postrun_position = state.stage;
            let stage = stage_position_from_event(&stage_name, postrun_position);

            point = point.field("stage_name", stage_name.clone());
            let mut status_point = DataPoint::builder("run_status")
                .tag("machine", machine_name)
                .tag("type", action.to_lowercase())
                .field("stage_name", stage_name)
                .timestamp(ts);
            if let Some(stage) = stage {
                state.stage = Some(stage);
                point = point.field("stage", stage);
                status_point = status_point.field("stage", stage);
            }

            points.push(point.build()?);
            points.push(status_point.build()?);
        }
        "Cycle" | "Step" => {
            let value = content
                .args
                .first()
                .ok_or_else(|| anyhow::anyhow!("Missing {action} value"))?
                .clone()
                .try_into_i64()
                .map_err(|e| anyhow::anyhow!("Invalid {action} value in {:?}: {e}", msg.message))?;

            match action {
                "Cycle" => state.cycle = Some(value),
                "Step" => state.step = Some(value),
                _ => unreachable!(),
            }

            point = point.field(action.to_lowercase(), value);

            points.push(point.build()?);

            points.push(
                DataPoint::builder("run_status")
                    .tag("machine", machine_name)
                    .tag("type", action.to_lowercase())
                    .field(action.to_lowercase(), value)
                    .timestamp(ts)
                    .build()?,
            );
        }
        "Holding" => {
            let time = content
                .options
                .get("time")
                .ok_or(anyhow::anyhow!("Missing time"))?
                .clone()
                .try_into_f64()
                .map_err(|e| anyhow::anyhow!("Missing time: {}", e))?;
            point = point.field("holdtime", time);
            points.push(point.build()?);
        }
        "Ramping" => {
            let rates = parse_numbers(&string_option(&content, "rates", action)?)?;
            let zones = string_option(&content, "zones", action)?;
            let zones: Vec<&str> = zones.split(',').collect();
            let targets = parse_numbers(&string_option(&content, "targets", action)?)?;

            if rates.len() != zones.len() || rates.len() != targets.len() {
                return Err(anyhow::anyhow!(
                    "Mismatched lengths: rates={}, zones={}, targets={}",
                    rates.len(),
                    zones.len(),
                    targets.len()
                ));
            }

            for ((zone, rate), target) in zones.iter().zip(&rates).zip(&targets) {
                point = point.field(format!("rate_{}", zone), *rate);
                point = point.field(format!("target_{}", zone), *target);
            }
            state.zone_targets = targets;
            points.push(point.build()?);
        }
        "Collected" => {
            let position = collection_position(&content)?;
            point = point
                .field("stage", position.stage)
                .field("cycle", position.cycle)
                .field("step", position.step)
                .field("point", position.point);
            points.push(point.build()?);
            if let Some(con) = con.as_ref() {
                match docollect(position, con, timestamp, machine_name, state).await {
                    Ok(filter_points) => points.extend(filter_points),
                    Err(error) => error!(
                        "Could not collect filter data on {machine_name} for {position:?}: {error}"
                    ),
                }
            }
        }
        "Acquiring" => {
            point = point
                .field("stage", integer_option(&content, "stage", action)?)
                .field("cycle", integer_option(&content, "cycle", action)?)
                .field("point", integer_option(&content, "point", action)?);

            if let Some(temperatures) = content.options.get("Temperature") {
                for (i, temp) in parse_numbers(&temperatures.to_string())?.iter().enumerate() {
                    point = point.field(format!("temperature_zone_{}", i), *temp);
                }
            }

            points.push(point.build()?);
        }
        "Error" | "Ended" | "Aborted" | "Stopped" | "Starting" => {
            let remaining = content.to_string();
            if !remaining.is_empty() {
                point = point.field("message", remaining);
            }
            points.push(point.build()?);
        }
        _ => {
            let message = format!("{} {}", action, content);
            point = point.tag("type", "Other").field("message", message);
            points.push(point.build()?);
        }
    }
    if let Some(con) = con.as_ref() {
        let refresh_points = refresh_state(con, state, machine_name, timestamp).await;
        points.extend(refresh_points);
    }

    if con.is_none() && matches!(action, "Ended" | "Aborted" | "Stopped") {
        state.clear_run();
    }

    debug!("Points: {:?}", points);
    Ok(points)
}

/// The `instrument_error` point for a message on the instrument's `Error`
/// topic. It needs nothing from the instrument, so that no failed query can
/// lose the error.
pub(crate) fn error_to_lineprotocol(
    entry: &ErrorLogEntry,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
    state: &MachineState,
) -> Result<Vec<DataPoint>> {
    let mut point = DataPoint::builder("instrument_error").tag("machine", machine_name);
    for (tag, value) in [
        ("severity", &entry.severity),
        ("subsystem", &entry.subsystem),
    ] {
        if let Some(value) = value.as_ref().filter(|value| !value.is_empty()) {
            point = point.tag(tag, value.clone());
        }
    }
    for (field, value) in [
        ("id", &entry.id),
        ("text", &entry.text),
        ("data", &entry.data),
    ] {
        if let Some(value) = value.as_ref().filter(|value| !value.is_empty()) {
            point = point.field(field, one_line(value));
        }
    }
    if let Some(run_name) = &state.run_name {
        point = point.field("run_name", run_name.clone());
    }
    let ts = timestamp
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow::anyhow!("Timestamp out of range"))?;
    Ok(vec![
        point
            .field("line", one_line(&entry.line))
            .timestamp(ts)
            .build()?,
    ])
}

/// Line protocol cannot carry a newline in a field, so newlines in a
/// message of several lines are written as `\n`.
fn one_line(text: &str) -> String {
    text.trim_end_matches('\n').replace('\n', "\\n")
}

pub(crate) fn stage_position_from_event(
    stage_name: &str,
    postrun_position: Option<i64>,
) -> Option<i64> {
    if stage_name.eq_ignore_ascii_case("PRERUN") {
        return Some(0);
    }
    if stage_name.eq_ignore_ascii_case("POSTRun") {
        return postrun_position;
    }
    if let Ok(stage) = stage_name.parse() {
        return Some(stage);
    }
    let (prefix, suffix) = stage_name.split_at_checked(5)?;
    prefix
        .eq_ignore_ascii_case("Stage")
        .then(|| suffix.parse().ok())
        .flatten()
}

pub(crate) fn temperature_to_lineprotocol(
    msg: &LogMessage,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
    state: &MachineState,
) -> Result<Vec<DataPoint>> {
    let mut points = Vec::new();
    let ts = timestamp
        .timestamp_nanos_opt()
        .ok_or(anyhow::anyhow!("Timestamp out of range"))? as i64;

    let mut sample = None;
    let mut block = None;
    let mut cover = None;
    let mut heatsink = None;
    for argument in msg.message.split_ascii_whitespace() {
        let Some((key, value)) = argument.trim_start_matches('-').split_once('=') else {
            continue;
        };
        match key.to_ascii_lowercase().as_str() {
            "sample" => sample = Some(parse_numbers(value)?),
            "block" => block = Some(parse_numbers(value)?),
            "cover" => cover = Some(parse_number(value)?),
            "heatsink" => heatsink = Some(parse_number(value)?),
            _ => {}
        }
    }

    match (sample, block) {
        (Some(sample), Some(block)) => {
            if sample.is_empty() || sample.len() != block.len() {
                anyhow::bail!("sample and block temperature counts differ");
            }
            for (zone, (sample, block)) in sample.iter().zip(&block).enumerate() {
                let mut builder = DataPoint::builder("temperature")
                    .tag("machine", machine_name)
                    .tag("loc", "zones")
                    .tag("zone", zone.to_string())
                    .field("sample", *sample)
                    .field("block", *block);
                if let Some(target) = state.zone_targets.get(zone) {
                    builder = builder.field("target", *target);
                }
                points.push(builder.timestamp(ts).build()?);
            }
        }
        (None, None) => {}
        _ => anyhow::bail!("temperature message has only one of sample and block"),
    }

    if let Some(heatsink) = heatsink {
        points.push(
            DataPoint::builder("temperature")
                .tag("machine", machine_name)
                .tag("loc", "heatsink")
                .field("heatsink", heatsink)
                .timestamp(ts)
                .build()?,
        );
    }
    if let Some(cover) = cover {
        points.push(
            DataPoint::builder("temperature")
                .tag("machine", machine_name)
                .tag("loc", "cover")
                .field("cover", cover)
                .timestamp(ts)
                .build()?,
        );
    }

    Ok(points)
}

/// Comma-separated finite numbers.
pub(crate) fn parse_numbers(value: &str) -> Result<Vec<f64>> {
    value.split(',').map(parse_number).collect()
}

pub(crate) fn parse_number(value: &str) -> Result<f64> {
    let number = value
        .parse::<f64>()
        .map_err(|error| anyhow::anyhow!("invalid number {value:?}: {error}"))?;
    if !number.is_finite() {
        anyhow::bail!("{value:?} is not a finite number");
    }
    Ok(number)
}

pub(crate) fn time_to_lineprotocol(
    msg: &LogMessage,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) -> Result<Vec<DataPoint>> {
    let ts = timestamp
        .timestamp_nanos_opt()
        .ok_or(anyhow::anyhow!("Timestamp out of range"))? as i64;
    let mut point = DataPoint::builder("run_time").tag("machine", machine_name);

    for pair in msg.message.split_ascii_whitespace() {
        if let Some((key, value)) = pair.trim_start_matches('-').split_once('=') {
            match key.to_lowercase().as_str() {
                "elapsed" | "remaining" | "active" => {
                    point = point.field(key.to_lowercase(), value.parse::<f64>()?);
                }
                _ => {}
            }
        }
    }

    Ok(vec![point.timestamp(ts).build()?])
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use influxdb2::models::WriteDataPoint;

    fn log_message(topic: &str, message: &str) -> LogMessage {
        LogMessage {
            topic: topic.to_string(),
            timestamp: None,
            message: message.to_string(),
        }
    }

    #[test]
    fn test_ledparse_valid_message() {
        let msg = log_message(
            "LEDStatus",
            "Temperature:56.1791 Current:9.18727 Voltage:3.41406 JuncTemp:72.8079",
        );
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);

        let points = ledstatus_to_lineprotocol(&msg, "qpcr-example", timestamp).unwrap();
        assert_eq!(points.len(), 1);

        let mut buf = Vec::new();
        points[0].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(line.contains("lamp,machine=qpcr-example"));
        assert!(line.contains("current=9.18727"));
        assert!(line.contains("junctemp=72.8079"));
        assert!(line.contains("temperature=56.1791"));
        assert!(line.contains("voltage=3.41406"));
    }

    #[test]
    fn test_ledparse_invalid_format() {
        let msg = log_message("LEDStatus", "Invalid message format");
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);

        assert!(ledstatus_to_lineprotocol(&msg, "qpcr-example", timestamp).is_err());
    }

    #[test]
    fn test_ledparse_invalid_number() {
        let msg = log_message("LEDStatus", "Temperature:not_a_number");
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);

        assert!(ledstatus_to_lineprotocol(&msg, "qpcr-example", timestamp).is_err());
    }

    #[test]
    fn test_run_stage_message() {
        let msg = log_message("Run", "Stage 2");
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);

        let mut state = MachineState::default_idle();
        let points = futures::executor::block_on(run_to_lineprotocol(
            &msg,
            "qpcr-example",
            timestamp,
            None,
            &mut state,
        ))
        .unwrap();
        assert_eq!(points.len(), 2);
        assert_eq!(state.stage, Some(2));

        let mut buf = Vec::new();
        points[0].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(line.contains("run_action,"));
        assert!(line.contains("type=stage"));
        assert!(line.contains("stage=2"));

        let mut buf = Vec::new();
        points[1].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(line.contains("run_status,"));
        assert!(line.contains("type=stage"));
        assert!(line.contains("stage=2"));
    }

    #[test]
    fn test_run_named_stage_messages() {
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);
        let cases = [
            ("Stage PRERUN", None, Some(0), "PRERUN"),
            ("Stage Stage1", None, Some(1), "Stage1"),
            // POSTRun has no reliable numeric position without a server snapshot.
            ("Stage POSTRun", None, None, "POSTRun"),
        ];

        for (message, initial_stage, expected_stage, expected_name) in cases {
            let msg = log_message("Run", message);
            let mut state = MachineState::default_idle();
            state.stage = initial_stage;

            let points = futures::executor::block_on(run_to_lineprotocol(
                &msg,
                "qpcr-example",
                timestamp,
                None,
                &mut state,
            ))
            .unwrap();

            assert_eq!(points.len(), 2, "{message}");
            assert_eq!(state.stage, expected_stage, "{message}");
            for point in points {
                let mut buf = Vec::new();
                point.write_data_point_to(&mut buf).unwrap();
                let line = String::from_utf8(buf).unwrap();
                assert!(line.contains(&format!("stage_name=\"{expected_name}\"")));
                if let Some(expected_stage) = expected_stage {
                    assert!(line.contains(&format!("stage={expected_stage}")));
                } else {
                    assert!(!line.contains("stage="));
                }
            }
        }
    }

    #[test]
    fn test_stage_position_from_event() {
        assert_eq!(stage_position_from_event("PRERUN", None), Some(0));
        assert_eq!(stage_position_from_event("Stage12", None), Some(12));
        assert_eq!(stage_position_from_event("stage3", None), Some(3));
        assert_eq!(stage_position_from_event("4", None), Some(4));
        assert_eq!(stage_position_from_event("POSTRun", Some(6)), Some(6));
        assert_eq!(stage_position_from_event("POSTRun", None), None);
        assert_eq!(stage_position_from_event("unexpected", None), None);
    }

    #[test]
    fn test_instrument_error_message() {
        let message = "-severity=Fatal -subsystem=Optics -id=0x8106 -text='The motor driver encountered a fault condition. Optics subsystem error. Call field service..' -data=0x00,0x00,0x00,0x02";
        let entry = ErrorLogEntry::from_message(Some(1791905217.121), message);
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);
        let mut state = MachineState::default_idle();
        state.run_name = Some("example run".to_string());

        let points = error_to_lineprotocol(&entry, "qpcr-example", timestamp, &state).unwrap();
        assert_eq!(points.len(), 1);
        let mut buf = Vec::new();
        points[0].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(
            line.starts_with(
                "instrument_error,machine=qpcr-example,severity=Fatal,subsystem=Optics "
            )
        );
        assert!(line.contains("id=\"0x8106\""));
        assert!(line.contains(
            "text=\"The motor driver encountered a fault condition. Optics subsystem error. Call field service..\""
        ));
        assert!(line.contains("data=\"0x00,0x00,0x00,0x02\""));
        assert!(line.contains("run_name=\"example run\""));
        assert!(line.contains("line=\"-severity=Fatal"));
    }

    #[test]
    fn test_instrument_error_without_fields() {
        let entry = ErrorLogEntry::from_message(None, "Scheduler error: Timer not updated in 5s");
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);
        let state = MachineState::default_idle();
        let points = error_to_lineprotocol(&entry, "qpcr-example", timestamp, &state).unwrap();
        let mut buf = Vec::new();
        points[0].write_data_point_to(&mut buf).unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap().trim_end(),
            "instrument_error,machine=qpcr-example line=\"Scheduler error: Timer not updated in 5s\" 1000000000"
        );
        assert!(!entry.is_fatal());
        assert_eq!(
            entry.to_string(),
            "Scheduler error: Timer not updated in 5s"
        );
    }

    #[test]
    fn test_instrument_error_of_several_lines() {
        let entry = ErrorLogEntry::from_message(None, "Exception occured\n  In a, line 1:\n");
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);
        let state = MachineState::default_idle();
        let points = error_to_lineprotocol(&entry, "qpcr-example", timestamp, &state).unwrap();
        let mut buf = Vec::new();
        points[0].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert_eq!(line.trim_end().lines().count(), 1);
        assert!(line.contains(r#"line="Exception occured\n  In a, line 1:""#));
    }

    #[test]
    fn test_run_error_message() {
        let msg = log_message("Run", "Error Something went wrong");
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);

        let mut state = MachineState::default_idle();
        let points = futures::executor::block_on(run_to_lineprotocol(
            &msg,
            "qpcr-example",
            timestamp,
            None,
            &mut state,
        ))
        .unwrap();
        assert_eq!(points.len(), 1);

        let mut buf = Vec::new();
        points[0].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(line.contains("run_action,"));
        assert!(line.contains("type=error"));
        assert!(line.contains("message=\"Something went wrong\""));
    }

    #[test]
    fn test_temperature_message() {
        let msg = log_message(
            "Temperature",
            "-sample=22.3,22.3,22.3,22.3,22.3,22.3 -heatsink=23.4 -cover=18.2 -block=22.3,22.3,22.3,22.3,22.3,22.3",
        );
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);
        let state = MachineState::default_idle();

        let points = temperature_to_lineprotocol(&msg, "qpcr-example", timestamp, &state).unwrap();

        assert_eq!(points.len(), 8);

        let mut buf = Vec::new();
        points[0].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(line.contains("temperature,"));
        assert!(line.contains("loc=zones"));
        assert!(line.contains("zone=0"));
        assert!(line.contains("sample=22.3"));
        assert!(line.contains("block=22.3"));
        assert!(line.contains("target=25"));

        let mut buf = Vec::new();
        points[6].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(line.contains("temperature,"));
        assert!(line.contains("loc=heatsink"));
        assert!(line.contains("heatsink=23.4"));

        let mut buf = Vec::new();
        points[7].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();
        assert!(line.contains("temperature,"));
        assert!(line.contains("loc=cover"));
        assert!(line.contains("cover=18.2"));
    }

    #[test]
    fn malformed_temperature_zones_are_rejected() {
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);
        let state = MachineState::default_idle();
        for message in [
            "-block=22.1,22.2 -sample=22.1",
            "-sample=22.1,not-a-number -block=22.1,22.2",
            "-sample=22.1,22.2",
            "-sample=NaN -block=22.1",
        ] {
            let msg = log_message("Temperature", message);
            assert!(
                temperature_to_lineprotocol(&msg, "qpcr-example", timestamp, &state).is_err(),
                "{message}"
            );
        }
    }

    #[test]
    fn test_time_message() {
        let msg = log_message("Time", "-elapsed=120.5 -Remaining=600.0 -active=3552");
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);

        let point = time_to_lineprotocol(&msg, "qpcr-example", timestamp).unwrap();

        let mut buf = Vec::new();
        assert_eq!(point.len(), 1);
        point[0].write_data_point_to(&mut buf).unwrap();
        let line = String::from_utf8(buf).unwrap();

        assert!(line.contains("run_time"));
        assert!(line.contains("elapsed=120.5"));
        assert!(line.contains("remaining=600"));
        assert!(line.contains("active=3552"));
    }

    #[test]
    fn test_ramping_updates_zone_targets() {
        let msg = log_message(
            "Run",
            "Ramping -rates=1.6,1.6,1.6,1.6,1.6,1.6 -zones=1,2,3,4,5,6 -targets=95.0,95.0,95.0,95.0,95.0,95.0",
        );
        let timestamp = chrono::Utc.timestamp_nanos(1_000_000_000);

        let mut state = MachineState::default_idle();
        assert_eq!(state.zone_targets, vec![25.0; 6]);

        let points = futures::executor::block_on(run_to_lineprotocol(
            &msg,
            "qpcr-example",
            timestamp,
            None,
            &mut state,
        ))
        .unwrap();

        assert_eq!(state.zone_targets, vec![95.0; 6]);
        assert_eq!(points.len(), 1);
    }
}
