# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

from contextlib import nullcontext

import pytest

from qslib import Machine, Protocol, Stage, Step
from qslib.protocol import Exposure, Hold
from qslib.scpi_commands import SCPICommand
from qslib._timing_calibration import (
    CalibrationPoint,
    EmpiricalCalibration,
    iter_transition_observations,
    validate_calibration_leave_one_run_out,
)
from qslib.timing import (
    CalibrationExtrapolationError,
    CalibrationUnavailableError,
    MissingExposureError,
    OpticsTiming,
    ProfileMismatchError,
    TimingProfile,
    UnsupportedTimingCommandError,
)


@pytest.mark.parametrize(
    ("volume", "up", "down"),
    [
        (1, 3.66073, 2.86959),
        (35, 3.00385, 2.30315),
        (100, 1.9411, 1.7994),
    ],
)
def test_block_18_fast_rates_follow_verified_polynomial(volume, up, down):
    profile = TimingProfile.for_block(18, volume, "Fast")
    assert profile.up_rate == pytest.approx(up)
    assert profile.down_rate == pytest.approx(down)


@pytest.mark.parametrize(("mode", "up", "down"), [("Direct", 100.0, 100.0), ("Standard", 1.6, 1.6)])
def test_block_18_constant_rate_modes(mode, up, down):
    for volume in (1, 35, 100):
        profile = TimingProfile.for_block(18, volume, mode)
        assert (profile.up_rate, profile.down_rate) == (up, down)


def test_vendor_formula_tolerance_direction_and_ramp_percentage():
    protocol = Protocol(
        [Stage([Step(0, 60, ramp_rate=50), Step(0, 30)])],
        volume=35,
        runmode="fast",
    )
    profile = TimingProfile.for_block(18, 35, "Fast")
    timeline = protocol.estimate_timeline(profile)
    assert timeline.steps.iloc[0].ramp_duration == pytest.approx(34 / (3.00385 * 0.5))
    assert timeline.steps.iloc[1].ramp_duration == pytest.approx(29 / 2.30315)

    within_tolerance = Protocol([Stage(Step(0, 25.75))], volume=35, runmode="fast")
    assert within_tolerance.estimate_timeline(profile).total_duration == 0.0


def test_vendor_formula_gradient_ramp_is_set_by_the_zone_furthest_away():
    # TBC:SETTing ramps the zone with the longest ramp at its rate and
    # slows the other zones to arrive with it.
    profile = TimingProfile.for_block(18, 35, "Standard")
    gradient = Protocol(
        [Stage([Step(0, 55), Step(0, [44, 45, 46, 47, 48, 49]), Step(0, 55)])], volume=35, runmode="standard"
    )
    ramps = gradient.estimate_timeline(profile, initial_temperature=55).steps.ramp_duration
    assert list(ramps) == pytest.approx([0, 10 / 1.6, 10 / 1.6])

    fast = TimingProfile.for_block(18, 35, "Fast")
    # Zone 1 falls 6 °C and zone 6 rises 6 °C; cooling is slower.
    both_ways = Protocol([Stage(Step(0, [44, 50, 50, 50, 50, 56]))], volume=35, runmode="fast")
    assert both_ways.estimate_timeline(fast, initial_temperature=50).total_duration == pytest.approx(5 / 2.30315)


@pytest.mark.parametrize("volume", [1, 35, 100])
@pytest.mark.parametrize("mode", ["direct", "fast", "standard"])
def test_vendor_formula_across_verified_modes_and_volume_range(volume, mode):
    profile = TimingProfile.for_block(18, volume, mode)
    protocol = Protocol([Stage(Step(0, 60))], volume=volume, runmode=mode)
    assert protocol.estimate_timeline(profile).total_duration == pytest.approx(34 / profile.up_rate)


def test_profile_run_settings_must_match_exactly():
    profile = TimingProfile.for_block(18, 35, "standard")
    with pytest.raises(ProfileMismatchError, match="volume"):
        Protocol([], volume=50, runmode="standard").estimate_timeline(profile)
    with pytest.raises(ProfileMismatchError, match="run mode"):
        Protocol([], volume=35, runmode="fast").estimate_timeline(profile)


def test_verified_m4_x4_optics_duration_and_intervals():
    profile = TimingProfile.for_block(18, 35, "standard")
    assert profile.optics.collection_duration(["x4-m4"]) == pytest.approx(2.89)

    protocol = Protocol(
        [Stage(Step(1, 25, collect=True, filters=["x4-m4"]))],
        volume=35,
        runmode="standard",
    )
    timeline = protocol.estimate_timeline(profile)
    row = timeline.steps.iloc[0]
    assert row.programmed_hold_duration == 1
    assert row.effective_hold_duration == pytest.approx(2.89)
    assert row.collection_start == pytest.approx(row.hold_start)
    assert row.collection_end == pytest.approx(row.hold_end)
    assert len(timeline.acquisitions) == 2
    assert timeline.acquisitions.exposure_ms.tolist() == [40.0, 550.0]


@pytest.mark.parametrize(
    ("emission", "sequence", "duration"),
    [
        (1, [30.0, 100.0, 500.0], 3.78),
        (2, [30.0, 300.0], 2.63),
        (3, [40.0, 350.0], 2.69),
        (4, [40.0, 550.0], 2.89),
        (5, [40.0, 660.0], 3.00),
        (6, [15.0, 660.0], 2.975),
    ],
)
def test_all_verified_exposure_families(emission, sequence, duration):
    optics = TimingProfile.for_block(18, 35, "standard").optics
    filter_set = f"x2-m{emission}"
    assert optics.exposure_sequence(filter_set) == tuple(sequence)
    assert optics.collection_duration([filter_set]) == pytest.approx(duration)


def test_collection_is_aligned_to_end_of_long_hold_and_supports_multiple_filters():
    protocol = Protocol(
        [Stage(Step(20, 25, collect=True, filters=["x4-m4", "x1-m1"]))],
        volume=35,
        runmode="standard",
    )
    timeline = protocol.estimate_timeline(TimingProfile.for_block(18, 35, "standard"))
    row = timeline.steps.iloc[0]
    assert row.effective_hold_duration == 20
    assert row.collection_end == row.hold_end
    assert row.collection_start > row.hold_start
    assert len(timeline.acquisitions) == 5


@pytest.mark.parametrize("hold", [2, 20])
def test_repeated_collecting_step_holds_then_waits_then_collects(hold):
    profile = TimingProfile.for_block(18, 35, "standard")
    repeated = Protocol(
        [Stage(Step(hold, 25, collect=True, filters=["x4-m4"], repeat=3))], volume=35, runmode="standard"
    )
    separate = Protocol(
        [Stage([Step(hold, 25, collect=True, filters=["x4-m4"]) for _ in range(3)])], volume=35, runmode="standard"
    )
    collection = profile.optics.collection_duration(["x4-m4"])
    wait = max(0.0, hold - 4 - collection)
    rows = repeated.estimate_timeline(profile).steps
    assert rows.effective_hold_duration.tolist() == pytest.approx([hold + wait + collection] * 3)
    assert (rows.collection_start - rows.hold_start).tolist() == pytest.approx([hold + wait] * 3)
    assert separate.estimate_timeline(profile).steps.effective_hold_duration.tolist() == pytest.approx(
        [max(hold, collection)] * 3
    )


def test_repeated_step_without_collection_is_only_its_hold():
    profile = TimingProfile.for_block(18, 35, "standard")
    protocol = Protocol([Stage(Step(20, 25, repeat=3))], volume=35, runmode="standard")
    assert protocol.estimate_timeline(profile).steps.effective_hold_duration.tolist() == [20] * 3


def test_prerun_exposure_override_changes_collection_duration():
    protocol = Protocol(
        [Stage(Step(0, 25, collect=True, filters=["x4-m4"]))],
        volume=35,
        runmode="standard",
        prerun=[Exposure([("x4-m4", [100])])],
    )
    timeline = protocol.estimate_timeline(TimingProfile.for_block(18, 35, "standard"))
    assert timeline.total_duration == pytest.approx(0.6 + 0.1 + 0.85)
    assert timeline.acquisitions.exposure_ms.tolist() == [100.0]


def test_missing_exposure_and_custom_commands_are_explicit_errors():
    profile = TimingProfile(18, 35, "standard", 6, 1.6, 1.6, OpticsTiming(0.6, 0.85, {}))
    protocol = Protocol(
        [Stage(Step(1, 25, collect=True, filters=["x4-m4"]))],
        volume=35,
        runmode="standard",
    )
    with pytest.raises(MissingExposureError):
        protocol.estimate_timeline(profile)

    custom = Protocol([Stage([Step(1, 25)])], volume=35, runmode="standard", prerun=[Hold(1)])
    with pytest.raises(UnsupportedTimingCommandError):
        custom.estimate_timeline(TimingProfile.for_block(18, 35, "standard"))


def _calibrated_profile(points, *, initial_serial="20433159"):
    calibration = EmpiricalCalibration(
        block_id=18,
        block_serial=initial_serial,
        volume=35,
        run_mode="standard",
        zone_count=6,
        points=points,
    )
    base = TimingProfile.for_block(18, 35, "standard")
    return TimingProfile(
        block_id=18,
        block_serial=initial_serial,
        volume=35,
        run_mode="standard",
        zone_count=6,
        up_rate=base.up_rate,
        down_rate=base.down_rate,
        optics=base.optics,
        calibration=calibration,
    )


def test_calibration_exact_node_and_no_implicit_vendor_fallback():
    profile = _calibrated_profile([CalibrationPoint(25, 60, 2.5, observations=5, independent_runs=3)])
    protocol = Protocol([Stage(Step(0, 60))], volume=35, runmode="standard")
    timeline = protocol.estimate_timeline(profile, ramp_model="calibrated")
    assert timeline.total_duration == pytest.approx(34 / 1.6 + 2.5)
    assert timeline.steps.iloc[0].model_source == "calibrated:exact"

    with pytest.raises(CalibrationUnavailableError):
        protocol.estimate_timeline(TimingProfile.for_block(18, 35, "standard"), ramp_model="calibrated")


def test_calibration_inverse_square_interpolation_and_convex_hull_rejection():
    points = [
        CalibrationPoint(20, 50, 1),
        CalibrationPoint(20, 70, 3),
        CalibrationPoint(40, 50, 5),
        CalibrationPoint(40, 70, 7),
    ]
    profile = _calibrated_profile(points)
    protocol = Protocol([Stage(Step(0, 60))], volume=35, runmode="standard")
    timeline = protocol.estimate_timeline(profile, ramp_model="calibrated", initial_temperature=30)
    assert timeline.total_duration == pytest.approx(29 / 1.6 + 4)
    assert timeline.steps.iloc[0].model_source == "calibrated:interpolated"

    with pytest.raises(CalibrationExtrapolationError):
        protocol.estimate_timeline(profile, ramp_model="calibrated", initial_temperature=10)


def test_calibrated_model_rejects_gradient_and_non_100_percent_rate():
    profile = _calibrated_profile([CalibrationPoint(25, 60, 1)])
    gradient = Protocol([Stage(Step(0, [60, 61, 62, 63, 64, 65]))], volume=35, runmode="standard")
    with pytest.raises(CalibrationUnavailableError, match="uniform-zone"):
        gradient.estimate_timeline(profile, ramp_model="calibrated")

    reduced_rate = Protocol([Stage(Step(0, 60, ramp_rate=50))], volume=35, runmode="standard")
    with pytest.raises(CalibrationUnavailableError, match="100%"):
        reduced_rate.estimate_timeline(profile, ramp_model="calibrated")


def test_protocol_dataframe_index_cycle_step_ordering():
    protocol = Protocol([Stage([Step(1, 50), Step(1, 60)], repeat=2)])
    assert protocol.dataframe.index.names == ["stage", "cycle", "step", "point"]
    assert protocol.dataframe.index.tolist() == [(1, 1, 1, 1), (1, 1, 2, 1), (1, 2, 1, 1), (1, 2, 2, 1)]


def test_step_ramp_rate_python_rust_scpi_roundtrip_and_equality():
    protocol = Protocol([Stage(Step(1, 60, ramp_rate=37.5))], volume=35, runmode="standard")
    encoded = protocol.to_scpi_string()
    assert "RAMP -rate=37.5" in encoded
    decoded = Protocol.from_scpi_string(encoded)
    assert decoded.stages[0].steps[0].ramp_rate == 37.5
    assert decoded.stages[0].steps[0] == Step(1, 60, ramp_rate=37.5)
    assert decoded.stages[0].steps[0] != Step(1, 60)


def test_machine_get_timing_profile_queries_live_values(monkeypatch):
    machine = Machine("instrument")
    protocol = Protocol(
        [Stage(Step(1, 60, collect=True, filters=["x4-m4"]))],
        volume=35,
        runmode="fast",
    )
    commands: list[str] = []
    monkeypatch.setattr(machine, "ensured_connection", lambda *_args, **_kwargs: nullcontext(machine))

    responses = {
        "TBC:BlockID?": "18",
        "TBC:SerialNumber?": "20433159",
        "TBC:ControlZones?": "6",
        "EFFECTIVERATE? 35.0 fast": "3.00385 2.30315",
        "CONF? opticsexposure-bid18 default fileaccesstime": "0.91",
        "OPTICS:EXPOSURE? -state=HoldAndCollect m4,x4,quant": "41,551",
    }

    def run_command(command):
        text = command.to_string().strip() if isinstance(command, SCPICommand) else command
        commands.append(text)
        return responses[text]

    monkeypatch.setattr(machine, "run_command", run_command)
    profile = machine.get_timing_profile(protocol)
    assert profile.block_id == 18
    assert profile.block_serial == "20433159"
    assert profile.zone_count == 6
    assert profile.up_rate == 3.00385
    assert profile.down_rate == 2.30315
    assert profile.optics.file_access_time == 0.91
    assert profile.optics.exposure_sequence("x4-m4") == (41.0, 551.0)
    assert commands == list(responses)


def test_observation_aggregation_records_median_mad_and_independent_runs():
    observations = __import__("pandas").DataFrame(
        {
            "start_temperature": [25, 25, 25],
            "target_temperature": [60, 60, 60],
            "duration": [22, 24, 100],
            "vendor_duration": [20, 20, 20],
            "run_id": ["a", "b", "b"],
        }
    )
    calibration = EmpiricalCalibration.from_observations(
        observations,
        block_id=18,
        block_serial="20433159",
        volume=35,
        run_mode="standard",
        zone_count=6,
    )
    point = calibration.points[0]
    assert point.median_correction == 4
    assert point.mad == 2
    assert point.observations == 3
    assert point.independent_runs == 2


def test_message_log_transition_parser_streams_endpoint_observations():
    lines = [
        f'Info {zone / 1000:.3f} TBC:SETTing ramping "Zone{zone}" from 25.0 to 60.0 '
        "(rate=1.600, timeout=60.0, msgid=0x1)\n"
        for zone in range(1, 7)
    ]
    lines += [
        "Run 0.100 Ramping -zones=Zone1,Zone2,Zone3,Zone4,Zone5,Zone6 "
        "-targets=60,60,60,60,60,60 -rates=1.6,1.6,1.6,1.6,1.6,1.6\n",
        "Info 23.001 TBC:HOLD starting 10.000000s hold\n",
    ]
    observations = list(
        iter_transition_observations(
            iter(lines),
            profile=TimingProfile.for_block(18, 35, "standard"),
            run_id="run-1",
        )
    )
    assert len(observations) == 1
    assert observations[0]["duration"] == pytest.approx(23.0)
    assert observations[0]["vendor_duration"] == pytest.approx(34 / 1.6)
    assert observations[0]["uniform_zones"] is True


def test_leave_one_run_out_improvement_gate():
    pandas = __import__("pandas")
    observations = pandas.DataFrame(
        {
            "start_temperature": [25, 25, 25],
            "target_temperature": [60, 60, 60],
            "duration": [23.25, 23.25, 23.25],
            "vendor_duration": [21.25, 21.25, 21.25],
            "run_id": ["a", "b", "c"],
        }
    )
    base = TimingProfile.for_block(18, 35, "standard")
    profile = TimingProfile(
        18,
        35,
        "standard",
        6,
        base.up_rate,
        base.down_rate,
        base.optics,
        block_serial="20433159",
    )
    validation = validate_calibration_leave_one_run_out(observations, profile=profile)
    assert validation.vendor_median_absolute_error == 2
    assert validation.calibrated_median_absolute_error == 0
    assert validation.improvement == 1
    assert validation.predictions == 3
    assert validation.qualifies_for_bundling is True
