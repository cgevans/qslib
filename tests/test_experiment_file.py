# SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2


import datetime
import io
from pathlib import Path
import zipfile
import numpy as np
import pytest

from qslib import Experiment
import qslib
from qslib.experiment import DataNotAvailableError
from qslib.processors import (
    NormToMaxPerWell,
    NormToMeanPerWell,
    SmoothEMWMean,
    SmoothWindowMean,
    SubtractByMeanPerWell,
)

_TESTS_DIR = Path(__file__).parent


@pytest.fixture(scope="module")
def exp() -> Experiment:
    exp = Experiment.from_file(_TESTS_DIR / "test.eds")
    # We need better sample arrangements:
    exp.sample_wells["Sample 1"] = ["A7", "A8"]
    exp.sample_wells["Sample 2"] = ["A9", "A10"]
    exp.sample_wells["othersample"] = ["B7"]
    return exp


@pytest.fixture(scope="module")
def exp_reloaded(exp: Experiment, tmp_path_factory: pytest.TempPathFactory) -> Experiment:
    tmp_path = tmp_path_factory.mktemp("exp")
    exp.save_file(tmp_path / "test_loaded.eds")
    return Experiment.from_file(tmp_path / "test_loaded.eds")


@pytest.mark.parametrize("use_stream", [False, True], ids=["path", "stream"])
def test_save_file_uses_deflate(exp: Experiment, tmp_path: Path, use_stream: bool) -> None:
    output = io.BytesIO() if use_stream else tmp_path / "compressed.eds"

    exp.save_file(output, update_files=False)

    with zipfile.ZipFile(output) as archive:
        members = [member for member in archive.infolist() if not member.is_dir()]
        assert members
        assert {member.compress_type for member in members} == {zipfile.ZIP_DEFLATED}

        messages = archive.getinfo("apldbio/sds/messages.log")
        assert messages.compress_size < messages.file_size


def test_filter_data_polars_preserves_time_order(exp: Experiment) -> None:
    assert exp.filter_data_polars["timestamp"].is_sorted()


def test_props(exp: Experiment, exp_reloaded: Experiment) -> None:
    assert exp.name == "2020-02-20_170706"

    assert exp.info() == str(exp) == exp.summary()


def test_reload(exp: Experiment, exp_reloaded: Experiment) -> None:
    assert (exp.welldata == exp_reloaded.welldata).all().all()
    assert exp.name == exp_reloaded.name
    assert exp.protocol == exp_reloaded.protocol
    assert exp.plate_setup == exp_reloaded.plate_setup


def test_welldata_time_columns_are_unix_seconds(exp: Experiment) -> None:
    # Regression: in 0.15.0, _filter_data_v1_pandas converted the polars
    # Datetime[ms] timestamp via .astype("int64") / 1e9, assuming ns precision,
    # which produced timestamps 1e6× too small and huge negative seconds/hours.
    wd = exp.welldata
    assert exp.activestarttime is not None
    start_ts = exp.activestarttime.timestamp()
    ts = wd[("time", "timestamp")]
    secs = wd[("time", "seconds")]
    hours = wd[("time", "hours")]
    # Unix timestamps for these files are post-2010 and pre-2040.
    assert (ts > 1.26e9).all() and (ts < 2.20e9).all()
    # `seconds` is offset from activestarttime, always non-negative and bounded
    # by a year (no single run is longer than that).
    assert (secs >= 0).all() and (secs < 365 * 24 * 3600).all()
    assert np.allclose(secs, ts - start_ts)
    assert np.allclose(hours, secs / 3600.0)


def test_temperatures_polars_long_schema(exp: Experiment) -> None:
    # The default temperatures_polars schema in 0.15+ is long format.
    import polars as pl

    t = exp.temperatures_polars
    assert set(t.columns) >= {"timestamp", "temperature", "zone", "kind", "time"}
    assert t.schema["time"] == pl.Datetime(time_unit="ms", time_zone="UTC")
    # Long format: each (zone, kind) combination contributes its own rows.
    assert set(t["kind"].unique().to_list()) >= {"sample", "block", "heatsink", "cover"}


def test_temperatures_polars_wide_legacy_schema(exp: Experiment) -> None:
    # Opt-in 0.14-style wide schema for callers that depend on it.
    import polars as pl

    t = exp.temperatures_polars_wide
    cols = t.columns
    assert "timestamp" in cols
    sample_cols = [c for c in cols if c.startswith("sample_")]
    block_cols = [c for c in cols if c.startswith("block_")]
    assert len(sample_cols) >= 1
    assert len(sample_cols) == len(block_cols)
    assert "heatsink" in cols
    assert "cover" in cols
    assert t.schema["timestamp"] == pl.Datetime(time_unit="ms", time_zone="UTC")


def test_plot_ntmpw_smoothmw(exp: Experiment) -> None:
    axf, axt = exp.plot_over_time(process=[SmoothWindowMean(4), NormToMeanPerWell(2)], annotate_stage_lines=False)
    assert axf.get_ylabel() == "fluorescence (window mean 4, norm. to mean)"


def test_plot_emw_maxperwell(exp: Experiment) -> None:
    axf, axt = exp.plot_over_time(
        process=[SmoothEMWMean(alpha=0.1), NormToMaxPerWell(2)],
        annotate_stage_lines=False,
    )
    assert axf.get_ylabel() == "fluorescence (EMW-smoothed, norm. to max)"


@pytest.mark.parametrize("wells", [["A3", "A1", "A2"], ["A2", "A3", "A1"]])
def test_plot_over_time_line_order(exp: Experiment, wells) -> None:
    """Lines are plotted, and so colored, in the order the wells were given."""
    import polars as pl

    ax = exp.plot_over_time(
        samples=wells,
        filters="x1-m1",
        temperatures=False,
        stage_lines=False,
        annotate_stage_lines=False,
        annotate_events=False,
    )

    data = exp.filter_data_polars.filter(pl.col("filter_set") == "x1-m1").sort("timestamp")
    expected = [data.filter(pl.col("well") == well)["fluorescence"][0] for well in wells]

    assert [line.get_ydata()[0] for line in ax[0].get_lines()] == expected


def test_plot_over_time_sample_order(exp: Experiment) -> None:
    """Lines follow the order of the samples, with wells in plate order within each."""
    import polars as pl

    ax = exp.plot_over_time(
        samples=["Sample 2", "Sample 1"],
        filters="x1-m1",
        temperatures=False,
        stage_lines=False,
        annotate_stage_lines=False,
        annotate_events=False,
    )

    data = exp.filter_data_polars.filter(pl.col("filter_set") == "x1-m1").sort("timestamp")
    # Sample 2 is A9 and A10, Sample 1 is A7 and A8.
    expected = [data.filter(pl.col("well") == well)["fluorescence"][0] for well in ["A9", "A10", "A7", "A8"]]

    assert [line.get_ydata()[0] for line in ax[0].get_lines()] == expected


@pytest.mark.parametrize(
    "samples,order",
    [
        # Sample 1 is A7 and A8, so A8 is named twice over: it keeps the earlier place.
        (["A8", "Sample 1"], ["A8", "A7"]),
        (["Sample 1", "A8"], ["A7", "A8"]),
        # Sample 2 is A9 and A10, named here only by its wells.
        (["A10", "Sample 1", "A9"], ["A10", "A7", "A8", "A9"]),
    ],
)
def test_plot_over_time_mixed_order(exp: Experiment, samples, order) -> None:
    """Samples and wells together are plotted in the order given, each by its first mention."""
    import polars as pl

    ax = exp.plot_over_time(
        samples=samples,
        filters="x1-m1",
        temperatures=False,
        stage_lines=False,
        annotate_stage_lines=False,
        annotate_events=False,
    )

    data = exp.filter_data_polars.filter(pl.col("filter_set") == "x1-m1").sort("timestamp")
    expected = [data.filter(pl.col("well") == well)["fluorescence"][0] for well in order]

    assert [line.get_ydata()[0] for line in ax[0].get_lines()] == expected


def test_plot_over_time_filter_order(exp: Experiment) -> None:
    """With several filter sets, lines follow the order the filters were given."""
    import polars as pl

    filters = ["x3-m3", "x1-m1"]
    ax = exp.plot_over_time(
        samples=["A1"],
        filters=filters,
        temperatures=False,
        stage_lines=False,
        annotate_stage_lines=False,
        annotate_events=False,
    )

    data = exp.filter_data_polars.filter(pl.col("well") == "A1").sort("timestamp")
    expected = [data.filter(pl.col("filter_set") == f)["fluorescence"][0] for f in filters]

    assert [line.get_ydata()[0] for line in ax[0].get_lines()] == expected


def test_plot_subtrbymean(exp: Experiment) -> None:
    axf, axt = exp.plot_over_time(process=SubtractByMeanPerWell(2), annotate_stage_lines=False)
    assert axf.get_ylabel() == "fluorescence (subtr. by mean)"


def test_stage_selection_limits_stage_lines() -> None:
    import matplotlib.pyplot as plt
    import polars as pl

    exp = Experiment.from_file(_TESTS_DIR / "test.eds")
    assert exp.activestarttime is not None
    starts = [exp.activestarttime + datetime.timedelta(minutes=m) for m in (-1, 0, 10, 20, 30, 40)]
    exp.stages = pl.DataFrame(
        {
            "stage": ["PRERUN", "1", "2", "3", "4", "POSTRun"],
            "start_time": starts,
            "end_time": starts[1:] + [starts[-1] + datetime.timedelta(minutes=1)],
        }
    )

    def line_positions(stages) -> list[float]:
        _, ax = plt.subplots()
        ax.set_xlim(-5, 100)
        exp._annotate_stages(ax, True, False, 105, stages=stages, x_units="m")
        positions = sorted(float(line.get_xdata()[0]) for line in ax.get_lines())
        plt.close(ax.figure)
        return positions

    assert line_positions([2, 4]) == [10.0, 30.0]
    assert line_positions(3) == [20.0]
    assert line_positions(slice(2, 4)) == [10.0, 20.0]
    assert line_positions(slice(None)) == [-1.0, 0.0, 10.0, 20.0, 30.0, 40.0]
    assert line_positions(False) == [-1.0, 0.0, 10.0, 20.0, 30.0, 40.0]


def test_plot_over_time_plots_only_selected_stages(monkeypatch: pytest.MonkeyPatch) -> None:
    import matplotlib.pyplot as plt
    import polars as pl

    exp = Experiment.from_file(_TESTS_DIR / "test.eds")
    hour = datetime.timedelta(hours=1)
    # The test file only has data from stage 2, so add copies as stages 1 and 3.
    stage2 = exp.filter_data_polars
    assert stage2["stage"].unique().to_list() == [2]
    data = pl.concat(
        [
            stage2.with_columns(stage=pl.lit(1, dtype=stage2["stage"].dtype), timestamp=pl.col("timestamp") - hour),
            stage2,
            stage2.with_columns(stage=pl.lit(3, dtype=stage2["stage"].dtype), timestamp=pl.col("timestamp") + hour),
        ]
    )
    monkeypatch.setattr(Experiment, "filter_data_polars", property(lambda self: data))

    def plotted_times(stages) -> np.ndarray:
        (ax,) = exp.plot_over_time(
            "Sample .*", stages=stages, temperatures=False, stage_lines=False, annotate_events=False, legend=False
        )
        times = np.concatenate([line.get_xdata() for line in ax.get_lines()])
        plt.close(ax.figure)
        return np.sort(times)

    all_times = plotted_times(slice(None))
    stage2_times = plotted_times(2)
    assert 0 < len(stage2_times) == len(all_times) / 3
    assert np.array_equal(stage2_times, all_times[len(stage2_times) : 2 * len(stage2_times)])
    assert len(plotted_times([1, 3])) == 2 * len(stage2_times)
    assert stage2_times.min() > plotted_times(1).max()


def test_plot_over_time_processes_before_selecting_stages(monkeypatch: pytest.MonkeyPatch) -> None:
    import matplotlib.pyplot as plt
    import polars as pl

    from qslib.processors import NormToMeanPerWell

    exp = Experiment.from_file(_TESTS_DIR / "test.eds")
    hour = datetime.timedelta(hours=1)
    # Stage 1 is a copy of stage 2 at half the fluorescence, used only as the baseline.
    stage2 = exp.filter_data_polars
    data = pl.concat(
        [
            stage2.with_columns(
                stage=pl.lit(1, dtype=stage2["stage"].dtype),
                timestamp=pl.col("timestamp") - hour,
                fluorescence=pl.col("fluorescence") / 2,
            ),
            stage2,
        ]
    )
    monkeypatch.setattr(Experiment, "filter_data_polars", property(lambda self: data))

    (ax,) = exp.plot_over_time(
        "Sample .*",
        stages=2,
        process=NormToMeanPerWell(stage=1),
        temperatures=False,
        stage_lines=False,
        annotate_events=False,
        legend=False,
    )
    lines = [line.get_ydata() for line in ax.get_lines()]
    plt.close(ax.figure)
    assert sum(len(y) for y in lines) == len(stage2.filter(pl.col("sample").str.starts_with("Sample ")))
    # Each well is divided by its stage 1 mean, which is half its stage 2 mean.
    assert np.allclose([np.mean(y) for y in lines], 2.0)


def test_plots(exp: Experiment) -> None:
    axf, axt = exp.plot_over_time(legend=False, figure_kw={"constrained_layout": False}, annotate_stage_lines=True)

    assert len(axf.get_lines()) == 5 * len(exp.all_filters)  # + 2 # No +2, because stage lines are outside of plot
    assert np.allclose(axf.get_xlim(), (0.0287576, 0.089), atol=0.01)

    with pytest.raises(ValueError, match="Samples not found"):
        exp.plot_over_time("Sampl(e|a)")

    with pytest.raises(ValueError, match="Samples not found"):
        exp.plot_anneal_melt("Sampl(e|a)")

    import matplotlib.pyplot as plt

    _, ax = plt.subplots()
    axs = exp.plot_over_time(
        "Sample .*",
        "x1-m1",
        stages=2,
        temperatures=False,
        stage_lines=False,
        ax=ax,
        marker=".",
        legend=False,
    )

    axs2 = exp.plot_over_time(
        ["Sample 1", "Sample 2"],
        "x1-m1",
        stages=2,
        temperatures=False,
        stage_lines="fluorescence",
        annotate_stage_lines=("fluorescence", 0.1),
        marker=".",
        legend=True,
    )

    assert len(axs) == 1 == len(axs2)
    # assert len(axs[0].get_lines()) == 4 == len(axs2[0].get_lines()) - 3 # FIXME

    axs = exp.plot_over_time("Sample .*")

    exp.plot_anneal_melt(samples="Sample 1")

    exp.protocol.plot_protocol()
    exp.plot_protocol()


# rawquant has been removed
# def test_rawquant(exp: Experiment) -> None:
#     exp.rawdata.loc[:, :]


def test_all_filters(exp: Experiment) -> None:
    """Test that all_filters returns the expected filter sets."""
    expected_filters = {"x1-m1", "x1-m2", "x2-m2", "x2-m3", "x3-m3", "x3-m4", "x4-m4", "x4-m5", "x5-m5", "x5-m6"}

    actual_filters = {str(f) for f in exp.all_filters}

    assert actual_filters == expected_filters
    assert len(exp.all_filters) == 10


def test_filter_strings(exp: Experiment) -> None:
    """Test that filter_strings returns the expected filter strings."""
    expected_filter_strings = ["x1-m1", "x1-m2", "x2-m2", "x2-m3", "x3-m3", "x3-m4", "x4-m4", "x4-m5", "x5-m5", "x5-m6"]

    actual_filter_strings = exp.filter_strings

    # Convert to sets for comparison since order might vary
    assert set(actual_filter_strings) == set(expected_filter_strings)
    assert len(actual_filter_strings) == 10

    # Verify that filter_strings matches string conversion of all_filters
    assert set(actual_filter_strings) == {str(f) for f in exp.all_filters}


def test_save_file_with_dots(exp: Experiment, tmp_path_factory: pytest.TempPathFactory) -> None:  # test for issue #33
    tmp_path = tmp_path_factory.mktemp("exp")
    original_name = exp.name

    try:
        # Create a new experiment with dots in the name
        exp.name = "test.with.dots"
        exp.save_file(tmp_path)

        # Check that the file was saved with correct name
        saved_file = tmp_path / "test.with.dots.eds"
        assert saved_file.exists()

        # Load the file back to verify it's valid
        loaded_exp = Experiment.from_file(saved_file)
        assert loaded_exp.name == "test.with.dots"

        # Now try with dots and spaces in the name; the spaces should be converted to underscores
        exp.name = "test.with.dots and spaces"
        exp.save_file(tmp_path)

        # Check that the file was saved with correct name
        saved_file = tmp_path / "test.with.dots_and_spaces.eds"
        assert saved_file.exists()
    finally:
        exp.name = original_name


def test_mid_run_eds():
    exp = Experiment.from_file(_TESTS_DIR / "mid-run.eds")

    assert exp.runstate == "RUNNING"
    assert exp.activeendtime is None
    assert exp.activestarttime == datetime.datetime(
        2025, 11, 18, 1, 52, 11, 949000, tzinfo=datetime.timezone.utc
    )  # datetime.datetime(2025, 11, 18, 1, 52, 11, 949000, tzinfo=datetime.timezone.utc)

    # ps = qslib.PlateSetup({
    #     "s1": ["A1"],
    #     "s2": ["A2", "B4"],
    # })
    prot = qslib.Protocol([qslib.Stage.hold_at(25, "5min", "60s", collect=True)], filters=["x1-m1", "x3-m5", "x2-m2"])

    # assert exp.plate_setup == ps
    assert exp.protocol == prot

    exp.filter_data_polars

    # Test that analysis data is not available for mid-run experiments
    with pytest.raises(DataNotAvailableError):
        exp.multicomponent_data

    with pytest.raises(DataNotAvailableError):
        exp.analysis_result

    with pytest.raises(DataNotAvailableError):
        exp.amplification_data


def _stage_lines(ax) -> list:
    return [ln for ln in ax.lines if ln.get_linestyle() == ":" and ln.get_color() == "black"]


@pytest.fixture(scope="module")
def midrun_exp() -> Experiment:
    return Experiment.from_file(_TESTS_DIR / "mid-run.eds")


def test_mid_run_plots(midrun_exp: Experiment) -> None:
    """Plotting a run still in progress should work: its last stage has no end time."""
    midrun_exp.plot_over_time()
    midrun_exp.plot_anneal_melt()

    ax = midrun_exp.plot_temperatures(stage_lines=True, annotate_stage_lines=True)
    assert len(_stage_lines(ax)) == 2
    # The unfinished stage should still be annotated.
    assert [t.get_text() for t in ax.texts] == ["stage PRERUN", "stage 1"]


def test_mid_run_plots_with_events(midrun_exp: Experiment) -> None:
    midrun_exp.plot_over_time(annotate_events=True)
    midrun_exp.plot_temperatures(annotate_events=True)


@pytest.mark.parametrize("time_units", ["h", "m", "s"])
def test_stage_lines_follow_time_units(exp: Experiment, time_units) -> None:
    """Stage lines and annotations should be placed correctly whatever the units are."""
    ax = exp.plot_temperatures(stage_lines=True, annotate_stage_lines=True, time_units=time_units)
    assert len(_stage_lines(ax)) == 4
    assert [t.get_text() for t in ax.texts] == ["stage 1", "stage 2", "stage POSTRun"]


def test_stages_without_log() -> None:
    """An experiment with no message log still has a stages frame."""
    exp = Experiment("test-no-log")
    assert exp.stages.is_empty()
    assert exp.stages.columns == [
        "stage_index",
        "stage",
        "stage_name",
        "start_time",
        "end_time",
        "start_seconds",
        "end_seconds",
    ]


def test_plot_over_time_accepts_given_axes(exp: Experiment) -> None:
    """A sequence of axes can be passed in, as `temperatures="axes"` needs."""
    import matplotlib.pyplot as plt

    _, axs = plt.subplots(2, 1)
    assert len(exp.plot_over_time(ax=list(axs))) == 2
    assert len(exp.plot_over_time(ax=axs)) == 2
    assert len(exp.plot_over_time(ax=axs[0], temperatures=False)) == 1


def _exp_with_log(events: bytes) -> Experiment:
    """An experiment whose message log holds only the given Drawer/Cover events."""
    exp = Experiment("log-test")
    log = b'Run 100.0 Starting "log-test"\nRun 101.0 Stage PRERUN\n' + events + b"Run 200.0 Stage 1\n"
    (Path(exp._dir_eds) / "messages.log").write_bytes(log)
    exp._update_from_log()
    exp._clear_cache()
    return exp


def test_open_ranges_are_open_intervals() -> None:
    """The drawer is open between "Opening" and "Closed", as the cover is between
    "Raising" and "Lowered"."""
    import polars as pl

    exp = _exp_with_log(
        b"Debug 110.0 Drawer Opening\n"
        b"Debug 112.0 Drawer Open\n"
        b"Debug 120.0 Drawer Closing\n"
        b"Debug 125.0 Drawer Closed\n"
        b"Debug 130.0 Cover Raising\n"
        b"Debug 132.0 Cover Raised\n"
        b"Debug 140.0 Cover Lowering\n"
        b"Debug 145.0 Cover Lowered\n"
    )
    ranges = exp._open_ranges()

    drawer = ranges.filter(pl.col("type") == "Drawer")
    assert len(drawer) == 1
    assert (drawer["close_time"][0] - drawer["open_time"][0]).total_seconds() == 15

    cover = ranges.filter(pl.col("type") == "Cover")
    assert len(cover) == 1
    assert (cover["close_time"][0] - cover["open_time"][0]).total_seconds() == 15


def test_open_ranges_unclosed_ends() -> None:
    """A range with no start or no end in the log keeps a null on that side."""
    still_open = _exp_with_log(b"Debug 110.0 Drawer Opening\n")._open_ranges()
    assert len(still_open) == 1
    assert still_open["open_time"][0] is not None
    assert still_open["close_time"][0] is None

    open_at_start = _exp_with_log(b"Debug 125.0 Drawer Closed\n")._open_ranges()
    assert len(open_at_start) == 1
    assert open_at_start["open_time"][0] is None
    assert open_at_start["close_time"][0] is not None


def test_events_time_columns_are_numbers() -> None:
    """`seconds` and `hours` should be numbers in those units, not Durations."""
    import polars as pl

    exp = Experiment.from_file(_TESTS_DIR / "mid-run.eds")
    events = exp.events

    assert events.schema["seconds"] == pl.Float64
    assert events.schema["hours"] == pl.Float64

    raising = events.filter(pl.col("message") == "Raising").row(0, named=True)
    assert round(raising["seconds"], 3) == -191.447
    assert round(raising["hours"], 8) == round(-191.447 / 3600, 8)


def test_events_time_columns_without_active_start() -> None:
    """The columns exist even when there is no time to measure from."""
    import polars as pl

    exp = _exp_with_log(b"Debug 110.0 Drawer Opening\n")
    exp.activestarttime = None
    exp._clear_cache()

    events = exp.events
    assert events.schema["seconds"] == pl.Float64
    assert events["seconds"].null_count() == len(events)
