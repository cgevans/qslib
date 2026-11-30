use crate::line_protocol::parse_data_point;
use influxdb2::models::DataPoint;
use log::warn;
use qslib::commands::PossibleRunProgress;
use qslib::plate_setup::PlateSetup;

pub(crate) struct MachineState {
    pub(crate) zone_targets: Vec<f64>,
    pub(crate) run_name: Option<String>,
    pub(crate) stage: Option<i64>,
    pub(crate) cycle: Option<i64>,
    pub(crate) step: Option<i64>,
    /// The instrument state (`ISTAT?`), such as Idle, Running or Error.
    pub(crate) instrument_state: Option<String>,
    pub(crate) plate_setup: Option<PlateSetup>,
    /// Cache key for `plate_setup`.
    pub(crate) plate_setup_run: Option<String>,
}

impl MachineState {
    pub(crate) fn new(num_zones: usize) -> Self {
        Self {
            zone_targets: vec![25.0; num_zones],
            run_name: None,
            stage: None,
            cycle: None,
            step: None,
            instrument_state: None,
            plate_setup: None,
            plate_setup_run: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn default_idle() -> Self {
        Self::new(6)
    }

    pub(crate) fn update_from_quick_status(&mut self, qs: &qslib::commands::QuickStatus) {
        self.zone_targets = qs.set_temperatures.zones.clone();
        match &qs.runprogress {
            PossibleRunProgress::Running(rp) => {
                self.stage = rp.stage.parse::<i64>().ok();
                self.cycle = rp.cycle.parse::<i64>().ok();
                self.step = rp.step.parse::<i64>().ok();
            }
            PossibleRunProgress::NotRunning(_) => {
                self.stage = None;
                self.cycle = None;
                self.step = None;
            }
        }
    }

    pub(crate) fn has_plate_setup_for(&self, run: Option<&str>) -> bool {
        self.plate_setup.is_some() && self.plate_setup_run.as_deref() == run
    }

    pub(crate) fn clear_plate_setup(&mut self) {
        self.plate_setup = None;
        self.plate_setup_run = None;
    }

    pub(crate) fn clear_run(&mut self) {
        self.run_name = None;
        self.stage = None;
        self.cycle = None;
        self.step = None;
        self.clear_plate_setup();
    }
}

/// The `run_state` point and the plate setup, describing the current state.
pub(crate) fn state_snapshot_points(
    state: &MachineState,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) -> Vec<DataPoint> {
    let mut points = Vec::new();
    let Some(ts) = timestamp.timestamp_nanos_opt() else {
        warn!("Timestamp out of range while building state snapshot");
        return points;
    };
    let mut run_state = DataPoint::builder("run_state").tag("machine", machine_name);
    run_state = run_state.field("name", state.run_name.clone().unwrap_or_default());
    if let Some(stage) = state.stage {
        run_state = run_state.field("stage", stage);
    }
    if let Some(cycle) = state.cycle {
        run_state = run_state.field("cycle", cycle);
    }
    if let Some(step) = state.step {
        run_state = run_state.field("step", step);
    }
    if let Some(instrument_state) = &state.instrument_state {
        run_state = run_state.field("instrument_state", instrument_state.clone());
    }
    match run_state.timestamp(ts).build() {
        Ok(point) => points.push(point),
        Err(error) => warn!("Error building run_state point: {error}"),
    }
    points.extend(plate_setup_snapshot_points(state, machine_name, timestamp));
    points
}

pub(crate) fn plate_setup_snapshot_points(
    state: &MachineState,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) -> Vec<DataPoint> {
    let mut points = Vec::new();
    let Some(ts) = timestamp.timestamp_nanos_opt() else {
        warn!("Timestamp out of range while building plate setup snapshot");
        return points;
    };
    if let Some(plate) = &state.plate_setup {
        for line in plate.to_lineprotocol(ts, state.run_name.as_deref(), None) {
            match parse_data_point(&line, machine_name) {
                Ok(point) => points.push(point),
                Err(error) => warn!("Error parsing plate setup line protocol: {error}"),
            }
        }
    }
    points
}
