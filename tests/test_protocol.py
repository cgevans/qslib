# SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

import logging
import pathlib

import numpy as np
import pytest

from qslib import Experiment
from qslib.protocol import Q_, UR, Exposure, FilterSet, Protocol, Stage, Step, _durformat
from qslib.scpi_commands import SCPICommand  # noqa

PROTSTRING = """PROTOCOL -volume=30 -runmode=standard testproto <multiline.protocol>
\tSTAGE 1 STAGE_1 <multiline.stage>
\t\tSTEP 1 <multiline.step>
\t\t\tRAMP 80 80 80 80 80 80
\t\t\tHOLD 300
\t\t</multiline.step>
\t</multiline.stage>
\tSTAGE -repeat=27 2 STAGE_2 <multiline.stage>
\t\tSTEP 1 <multiline.step>
\t\t\tRAMP -increment=-1 80 80 80 80 80 80
\t\t\tHOLD 147600
\t\t</multiline.step>
\t</multiline.stage>
\tSTAGE -repeat=5 3 STAGE_3 <multiline.stage>
\t\tSTEP 1 <multiline.step>
\t\t\tRAMP 53 53 53 53 53 53
\t\t\tHACFILT m4,x1,quant m5,x3,quant # qslib:default_filters
\t\t\tHOLDANDCOLLECT -tiff=False -quant=True -pcr=False 120
\t\t</multiline.step>
\t</multiline.stage>
\tSTAGE -repeat=20 4 STAGE_4 <multiline.stage>
\t\tSTEP 1 <multiline.step>
\t\t\tRAMP 51.2 50.84 50.480000000000004 50.12 49.76 49.4
\t\t\tHACFILT m4,x1,quant m5,x3,quant # qslib:default_filters
\t\t\tHOLDANDCOLLECT -tiff=False -quant=True -pcr=False 64800000
\t\t</multiline.step>
\t</multiline.stage>
\tSTAGE -repeat=20 5 STAGE_5 <multiline.stage>
\t\tSTEP 1 <multiline.step>
\t\t\tRAMP 51.2 50.84 50.480000000000004 50.12 49.76 49.4
\t\t\tHACFILT m4,x1,quant m5,x3,quant
\t\t\tHOLDANDCOLLECT -tiff=False -quant=True -pcr=False 86400
\t\t</multiline.step>
\t</multiline.stage>
\tSTAGE -repeat=100 6 STAGE_6 <multiline.stage>
\t\tSTEP 1 <multiline.step>
\t\t\tRAMP 51.2 50.84 50.480000000000004 50.12 49.76 49.4
\t\t\tHACFILT m4,x1,quant m5,x3,quant
\t\t\tHOLDANDCOLLECT -tiff=False -quant=True -pcr=False 1200
\t\t</multiline.step>
\t</multiline.stage>
</multiline.protocol>
"""  # noqa


# def test_temperature_lists() -> None:
#     a = 52.3
#     a_l = [52.3] * 6
#     a_a = np.array(a_l)

#     d_a = np.linspace(40, 46, 6)
#     d_l = list(d_a)

#     assert (
#         tc._temperature_str(a)
#         == tc._temperature_str(a_l)
#         == tc._temperature_str(a_a)
#         == "52.30°C"
#     )
#     assert tc._temperature_str(d_a) == tc._temperature_str(d_l)


def test_proto() -> None:
    temperatures = list(np.linspace(51.2, 49.4, num=6))
    prot = Protocol(
        name="testproto",
        stages=[
            Stage(Step("5 minutes", 80)),
            Stage(Step(41 * 60 * 60, 80, temp_increment=-1), repeat=27),
            Stage(
                Step(
                    2 * 60,
                    53,
                    collect=True,
                ),
                repeat=5,
            ),
            Stage(Step(5 * 60 * 60 * 60 * 60, temperatures, collect=True), repeat=20),
            Stage(
                Step("24 hours", temperatures, collect=True, filters=["x1-m4", "x3-m5"]),
                repeat=20,
            ),
            Stage(
                Step(20 * 60, temperatures, collect=True, filters=["x1-m4", "x3-m5"]),
                repeat=100,
            ),
        ],
        filters=["x1-m4", "x3-m5"],
        volume=30,
    )

    prot_explicitfilter = Protocol(
        name="testproto",
        stages=[
            Stage(Step(5 * 60, 80)),
            Stage(Step(41 * 60 * 60, 80, temp_increment=-1), repeat=27),
            Stage(
                Step(
                    UR.Quantity(2, "minutes"),
                    "53 degC",
                    filters=["x1-m4", "x3-m5"],
                    collect=True,
                ),
                repeat=5,
            ),
            Stage(
                Step(
                    5 * 60 * 60 * 60 * 60,
                    UR.Quantity(temperatures, "degC"),
                    collect=True,
                    filters=["x1-m4", "x3-m5"],
                ),
                repeat=20,
            ),
            Stage(
                Step(
                    "24 hours",
                    [f"{x} degC" for x in temperatures],
                    collect=True,
                    filters=["x1-m4", FilterSet.fromstring("x3-m5")],
                ),
                repeat=20,
            ),
            Stage(
                Step(
                    20 * 60,
                    [UR.Quantity(x, "degC") for x in temperatures],
                    collect=True,
                    filters=["x1-m4", "x3-m5"],
                ),
                repeat=100,
            ),
        ],
        volume=30,
    )

    assert prot.to_scpicommand().to_string() == PROTSTRING
    assert prot.to_scpicommand() == prot_explicitfilter.to_scpicommand()

    assert str(prot) != str(prot_explicitfilter)

    prot_fromstring = Protocol.from_scpi_string(PROTSTRING)

    assert prot_explicitfilter.to_scpicommand() == prot_fromstring.to_scpicommand()


def test_exp_saveload_proto(tmp_path: pathlib.Path) -> None:
    temperatures = list(np.linspace(51.2, 49.4, num=6))
    prot = Protocol(
        name="testproto",
        stages=[
            Stage(Step(5 * 60, 80)),
            Stage(
                Step(
                    60,
                    80,
                    temp_increment=-1,
                    temp_incrementcycle=3,
                    time_incrementcycle=4,
                ),
                repeat=27,
            ),
            Stage(
                Step(
                    2 * 60,
                    53,
                    collect=True,
                ),
                repeat=5,
            ),
            Stage(Step(5 * 60, temperatures, collect=True), repeat=20),
            Stage(
                Step(10 * 60, temperatures, collect=True, filters=["x1-m4", "x3-m5"]),
                repeat=20,
            ),
            Stage(
                Step(20 * 60, temperatures, collect=True, filters=["x1-m4", "x3-m5"]),
                repeat=100,
            ),
        ],
        filters=["x1-m4", "x3-m5"],
        volume=30,
    )
    exp = Experiment(protocol=prot)
    exp.save_file(tmp_path / "test_proto.eds")
    exp2 = Experiment.from_file(tmp_path / "test_proto.eds")

    # Compare via Rust serialization for consistent formatting (int vs float)
    assert exp.protocol.to_scpi_string() == exp2.protocol.to_scpi_string()


def test_stepped_ramp_down():
    srstage = Stage.stepped_ramp(60.0, 40.0, total_time=60 * 21)

    df = srstage.dataframe()

    assert len(df) == 21
    assert df.iloc[-1, :]["temperature_1"] == 40.0
    assert df.iloc[0, :]["temperature_1"] == 60.0
    assert df.iloc[1, :]["temperature_1"] == 59.0

    assert srstage == Stage(Step(60, 60.0, temp_increment=-1.0), 21)


def test_stepped_ramp_up():
    srstage = Stage.stepped_ramp(40.0, 60.0, 60 * 41, n_steps=41)

    df = srstage.dataframe()

    assert len(df) == 41
    assert df.iloc[-1, :]["temperature_1"] == 60.0
    assert df.iloc[0, :]["temperature_1"] == 40.0
    assert df.iloc[1, :]["temperature_1"] == 40.5

    assert srstage == Stage(Step(60, 40.0, temp_increment=0.5), 41)


def test_exposure_roundtrip():
    e = Exposure([(FilterSet(1, 4), [500, 2000])])
    s = e.to_scpicommand().to_string()
    assert SCPICommand.from_string(s).specialize() == e


def test_stepped_ramp_multi_same_increment():
    p1 = Protocol(
        [
            Stage.stepped_ramp([50, 50, 50, 40, 40, 40], [40, 40, 40, 30, 30, 30], "11 min"),
            Stage.stepped_ramp(
                [40, 40, 40, 30, 30, 30],
                [30, 30, 30, 20, 20, 20.0],
                "10 min",
                start_increment=True,
            ),
            # Stage.stepped_ramp(None, [20,20,20,10,10,10], "9 min", start_increment=True), # FIXME: implement this
        ]
    )

    str(p1)

    p1.to_scpicommand()

    assert (p1.dataframe.loc[:, "temperature_1":"temperature_6"].diff()[1:] == -1).all().all()
    assert (p1.dataframe.start_time.diff()[1:] == 60.625).all()
    assert (p1.dataframe.end_time.diff()[1:] == 60.625).all()


def test_delta_unit_conversion():
    assert (
        Stage.stepped_ramp("50 °C", "20 °C", total_time="30 min", temperature_step="2 °C")
        == Stage.stepped_ramp("50 °C", "20 °C", total_time="30 min", temperature_step="2 delta_degC")
        == Stage.stepped_ramp("50 °C", "20 °C", total_time="30 min", temperature_step="3.6 degF")
    )


def test_hold():
    h = Stage.hold_at("60 °C", "1 hour", "10 minutes")
    assert h == Stage(Step("10 min", "60 °C"), 6)

    assert Stage.hold_at("50 °C", total_time="1 hour").steps[0].duration_at_cycle_point(0) == Q_("1 hour")


def test_protocol_equality():
    """Test that protocols are equal if they have the same stages, filters, and
    volume, even if the names are different"""
    prot = Protocol([Stage.hold_at(25, "3min", "30s", collect=True)], filters=["x1-m1", "x3-m5", "x2-m2"])
    prot2 = Protocol(
        [Stage.hold_at(25, "3min", "30s", collect=True)], filters=["x1-m1", "x3-m5", "x2-m2"], name="prot2"
    )
    assert prot == prot2

    prot2.volume = 40
    assert prot != prot2


def test_durformat_basic_units():
    """Test _durformat with basic time units"""
    # Seconds
    assert _durformat(Q_(1, "seconds")) == "1s"
    assert _durformat(Q_(30, "seconds")) == "30s"
    assert _durformat(Q_(59, "seconds")) == "59s"
    assert _durformat(Q_(120, "seconds")) == "120s"  # 2 minutes, stays as seconds

    # Minutes (> 2 minutes)
    assert _durformat(Q_(180, "seconds")) == "3m"  # 3 minutes
    assert _durformat(Q_(3600, "seconds")) == "60m"  # 1 hour
    assert _durformat(Q_(7200, "seconds")) == "120m"  # 2 hours, stays as minutes

    # Hours (> 2 hours, <= 3 days)
    assert _durformat(Q_(10800, "seconds")) == "3h"  # 3 hours
    assert _durformat(Q_(86400, "seconds")) == "24h"  # 1 day exactly
    assert _durformat(Q_(172800, "seconds")) == "48h"  # 2 days exactly
    assert _durformat(Q_(259200, "seconds")) == "72h"  # 3 days exactly


def test_durformat_exact_day_durations():
    """Test _durformat with exact day durations that were previously broken"""
    # These were returning empty strings before the fix
    assert _durformat(Q_(86400, "seconds")) == "24h"  # 1 day
    assert _durformat(Q_(172800, "seconds")) == "48h"  # 2 days
    assert _durformat(Q_(259200, "seconds")) == "72h"  # 3 days

    # Days > 3 days should show in days format
    assert _durformat(Q_(345600, "seconds")) == "4d"  # 4 days
    assert _durformat(Q_(432000, "seconds")) == "5d"  # 5 days
    assert _durformat(Q_(604800, "seconds")) == "7d"  # 1 week


def test_durformat_mixed_durations():
    """Test _durformat with mixed time components"""
    # Seconds + minutes
    assert _durformat(Q_(61, "seconds")) == "61s"  # 1m1s, but <= 2 minutes
    assert _durformat(Q_(181, "seconds")) == "3m1s"  # 3m1s

    # Minutes + hours
    assert _durformat(Q_(3661, "seconds")) == "61m1s"  # 1h1m1s, but <= 2 hours
    assert _durformat(Q_(10861, "seconds")) == "3h1m1s"  # 3h1m1s

    # Hours + days (> 3 days)
    assert _durformat(Q_(349200, "seconds")) == "4d1h"  # 4d1h
    assert _durformat(Q_(349260, "seconds")) == "4d1h1m"  # 4d1h1m
    assert _durformat(Q_(349261, "seconds")) == "4d1h1m1s"  # 4d1h1m1s


def test_durformat_boundary_conditions():
    """Test _durformat at boundary conditions"""
    # Exactly at boundaries
    assert _durformat(Q_(120, "seconds")) == "120s"  # Exactly 2 minutes
    assert _durformat(Q_(121, "seconds")) == "2m1s"  # Just over 2 minutes

    assert _durformat(Q_(7200, "seconds")) == "120m"  # Exactly 2 hours
    assert _durformat(Q_(7201, "seconds")) == "2h1s"  # Just over 2 hours

    assert _durformat(Q_(259200, "seconds")) == "72h"  # Exactly 3 days
    assert _durformat(Q_(259201, "seconds")) == "3d1s"  # Just over 3 days


def test_durformat_no_empty_strings():
    """Test that _durformat never returns empty strings"""
    # Test a range of values that could potentially cause issues
    test_values = [
        1,
        60,
        120,
        3600,
        7200,
        86400,
        172800,
        259200,
        345600,
        432000,
        86401,
        90000,
        349200,
        349261,  # Mixed values
    ]

    for seconds in test_values:
        result = _durformat(Q_(seconds, "seconds"))
        assert result != "", f"Empty string returned for {seconds} seconds"
        assert len(result.strip()) > 0, f"Whitespace-only string for {seconds} seconds"
        assert result.replace("d", "").replace("h", "").replace("m", "").replace("s", "").isdigit() or any(
            c.isdigit() for c in result
        ), f"No digits in result '{result}' for {seconds} seconds"


def test_durformat_stage_integration():
    """Test _durformat integration with Stage.info_str()"""
    # Test that stages with exact day durations show proper total duration
    step_1day = Step(temperature=95.0, time=86400, repeat=1)  # 1 day
    stage_1day = Stage([step_1day], repeat=1)
    info_1day = stage_1day.info_str(1)
    assert "total duration 24h" in info_1day
    assert "total duration )" not in info_1day  # No empty duration

    step_2day = Step(temperature=95.0, time=172800, repeat=1)  # 2 days
    stage_2day = Stage([step_2day], repeat=1)
    info_2day = stage_2day.info_str(1)
    assert "total duration 48h" in info_2day

    step_4day = Step(temperature=95.0, time=345600, repeat=1)  # 4 days
    stage_4day = Stage([step_4day], repeat=1)
    info_4day = stage_4day.info_str(1)
    assert "total duration 4d" in info_4day


def test_rust_serialization_roundtrip():
    """Test that the Rust serialization path produces a valid protocol string
    that can be parsed back into an equivalent protocol."""
    import numpy as np

    temperatures = list(np.linspace(51.2, 49.4, num=6))
    prot = Protocol(
        name="test_rust",
        stages=[
            Stage(Step(5 * 60, 80)),
            Stage(Step(60, 53, collect=True, filters=["x1-m4", "x3-m5"]), repeat=5),
            Stage(Step(20 * 60, temperatures, collect=True, filters=["x1-m4", "x3-m5"]), repeat=10),
        ],
        filters=["x1-m4", "x3-m5"],
        volume=30,
    )

    # Get Rust serialization
    rust_str = prot.to_scpi_string_rust()
    assert rust_str is not None, "Rust serialization should succeed"

    # Parse it back
    prot_back = Protocol.from_scpi_string(rust_str)

    # Verify key properties
    assert prot_back.name == "test_rust"
    assert prot_back.volume == 30.0
    assert len(prot_back.stages) == 3
    assert prot_back.stages[0].repeat == 1
    assert prot_back.stages[1].repeat == 5
    assert prot_back.stages[2].repeat == 10


def test_rust_serialization_default_filters():
    """Test that the Rust serialization correctly handles default filters."""
    prot = Protocol(
        name="test_df",
        stages=[
            Stage(Step(60, 50, collect=True), repeat=3),
        ],
        filters=["x1-m4"],
        volume=50,
    )

    rust_str = prot.to_scpi_string_rust()
    assert rust_str is not None
    assert "qslib:default_filters" in rust_str

    # Round-trip
    prot_back = Protocol.from_scpi_string(rust_str)
    assert len(prot_back.stages) == 1
    assert prot_back.stages[0].repeat == 3


def test_rust_protocol_from_scpi_string():
    """Test creating a Rust Protocol from an SCPI string."""
    from qslib._qslib import Protocol as RustProtocol

    rust_prot = RustProtocol.from_scpi_string(PROTSTRING)
    assert rust_prot.name == "testproto"
    assert rust_prot.volume == 30.0
    assert rust_prot.num_stages == 6

    # Serialize and re-parse
    s = rust_prot.to_scpi_string()
    rust_prot2 = RustProtocol.from_scpi_string(s)
    assert rust_prot2.name == "testproto"
    assert rust_prot2.num_stages == 6


def test_points_per_step_does_not_use_step_repeat():
    """A step-level repeat runs inside the instrument's REPeat wrapper, which makes the
    asynchronous hold finish before acquisition starts and nearly doubles the dwell."""
    stage = Stage.stepped_ramp(75, 55, total_time="12 h", n_steps=50, points_per_step=3, collect=True)
    scpi = Protocol([stage], filters=["x4-m4"]).to_scpi_string()

    assert "STEP -repeat=" not in scpi
    assert all(st.repeat == 1 for st in stage.steps)
    assert len(stage.steps) == 3
    assert stage.repeat == 50

    # One HOLDANDCOLLECT per point, each of the requested duration.
    assert scpi.count("HOLDANDCOLLECT") == 3
    assert scpi.count("HOLDANDCOLLECT -tiff=False -quant=True -pcr=False 288") == 3


def test_points_per_step_schedule():
    """Unrolling the points must not change the temperatures or the timing."""
    stage = Stage.stepped_ramp(75, 55, total_time="12 h", n_steps=50, points_per_step=3, collect=True)
    df = stage.dataframe()

    assert len(df) == 50 * 3
    assert df["end_time"].iloc[-1] == 12 * 3600
    assert (df["end_time"] - df["start_time"] == 288).all()

    # The temperature steps once per cycle, not once per point.
    per_cycle = df.groupby(level="cycle")["temperature_1"]
    assert (per_cycle.nunique() == 1).all()
    assert df["temperature_1"].iloc[0] == 75.0
    assert round(df["temperature_1"].iloc[-1], 2) == 55.0
    assert df["temperature_1"].nunique() == 50


def test_points_per_step_multistep():
    """The same holds for a ramp whose zones have different increments."""
    stage = Stage.stepped_ramp(
        [70, 71, 72, 73, 74, 75],
        [50, 52, 54, 56, 58, 60],
        total_time="6 h",
        n_steps=20,
        points_per_step=2,
        collect=True,
    )
    scpi = Protocol([stage], filters=["x4-m4"]).to_scpi_string()

    assert "STEP -repeat=" not in scpi
    assert all(st.repeat == 1 for st in stage.steps)
    assert len(stage.steps) == 20 * 2
    assert stage.repeat == 1

    df = stage.dataframe()
    assert len(df) == 20 * 2
    assert df["end_time"].iloc[-1] == 6 * 3600
    # Both points of a step are at the same temperature.
    assert df["temperature_1"].iloc[0] == df["temperature_1"].iloc[1] == 70.0
    assert round(df["temperature_6"].iloc[-1], 2) == 60.0


def test_validate_warns_about_collecting_step_repeat(caplog):
    """A hand-written collecting step with a repeat still hits the instrument bug."""
    prot = Protocol([Stage([Step(288, 75, collect=True, repeat=3)], repeat=50)], filters=["x4-m4"])
    with caplog.at_level("WARNING", logger="qslib.protocol"):
        prot.validate()
    assert "twice as long" in caplog.text

    caplog.clear()
    prot = Protocol([Stage([Step(288, 75, collect=True)], repeat=50)], filters=["x4-m4"])
    with caplog.at_level("WARNING", logger="qslib.protocol"):
        prot.validate()
    assert caplog.text == ""


def test_stage_label_with_whitespace_roundtrips():
    """A label containing whitespace must not displace the stage body.

    This is the string `Machine.define_protocol` sends, so it must both parse back
    and keep the label.
    """
    s = Stage.hold_for(80, "1 min", collect=True)
    s._instrument_label = "80 C for 12 min; four x4-m4 points"
    prot = Protocol([s], name="label test", filters=["x4-m4"])
    prot.validate(fix=False)

    scpi = prot.to_scpi_string()
    assert '"80 C for 12 min; four x4-m4 points"' in scpi
    assert '"label test"' in scpi

    back = Protocol.from_scpi_string(scpi)
    assert back.name == "label test"
    assert back.stages[0]._instrument_label == "80 C for 12 min; four x4-m4 points"
    assert back.stages[0].steps == prot.stages[0].steps


def test_conventional_stage_label_is_not_quoted():
    """Ordinary labels and names keep their previous, unquoted, serialization."""
    prot = Protocol([Stage.hold_for(80, "1 min", collect=True)], name="testproto", filters=["x4-m4"])
    prot.validate()
    scpi = prot.to_scpi_string()
    assert "STAGE 1 STAGE_1 <multiline.stage>" in scpi
    assert '"' not in scpi.splitlines()[0]


def test_scpi_string_paths_agree_on_quoting():
    """The Rust and SCPICommand serializations quote whitespace labels the same way.

    They do not agree for labels that look like numbers or booleans: the SCPICommand
    path leaves those bare.  Both are readable, since the parser accepts a bare name.
    """
    s = Stage.hold_for(80, "1 min", collect=True)
    s._instrument_label = "a label"
    prot = Protocol([s], name="quoting", filters=["x4-m4"])
    prot.validate()
    assert '"a label"' in prot.to_scpi_string()
    assert '"a label"' in prot.to_scpicommand().to_string()


@pytest.mark.parametrize("label", ["2", "on", "1.5", "with space", "hash#label", "back\\slash"])
def test_awkward_labels_survive_both_paths(label):
    """A label that needs quoting must come back from either serialization."""
    s = Stage.hold_for(80, "1 min", collect=True)
    s._instrument_label = label
    prot = Protocol([s], name="awkward", filters=["x4-m4"])

    assert Protocol.from_scpi_string(prot.to_scpi_string()).stages[0]._instrument_label == label
    # The SCPICommand path leaves bare tokens alone, so a numeric label comes back as
    # the same text but a boolean-looking one does not; both must at least parse.
    Protocol.from_scpi_string(prot.to_scpicommand().to_string())


@pytest.mark.parametrize("name", ["20200220", "a protocol name", "off"])
def test_awkward_protocol_names_parse_from_both_paths(name):
    prot = Protocol([Stage.hold_for(80, "1 min", collect=True)], name=name, filters=["x4-m4"])
    assert Protocol.from_scpi_string(prot.to_scpi_string()).name == name
    # The SCPICommand path leaves bare tokens alone, so the name is still readable but
    # a boolean-looking one comes back in its canonical spelling.
    Protocol.from_scpi_string(prot.to_scpicommand().to_string())


def test_validate_does_not_renumber_shared_stages():
    prot = Protocol(
        [
            Stage([Step(60, 80)], index=1),
            Stage([Step(60, 60)], index=2),
            Stage([Step(60, 40)], index=3),
        ],
        name="shared",
    )

    sub = Protocol(prot.stages[1:], name="sub")
    sub.validate()

    assert [st.index for st in sub.stages] == [1, 2]
    assert [st.index for st in prot.stages] == [1, 2, 3]
    with pytest.raises(ValueError):
        Protocol(prot.stages[1:], name="sub").validate(fix=False)


def test_validate_does_not_relabel_shared_stages_read_back():
    prot = Protocol.from_scpi_string(
        Protocol(
            [Stage.hold_for(80, "1 min"), Stage.hold_for(60, "1 min"), Stage.hold_for(40, "1 min")],
            name="shared",
        ).to_scpi_string()
    )
    assert [st._instrument_label for st in prot.stages] == ["STAGE_1", "STAGE_2", "STAGE_3"]

    sub = Protocol(prot.stages[1:], name="sub")
    sub.validate()

    assert [st._instrument_label for st in sub.stages] == ["STAGE_1", "STAGE_2"]
    assert [st._instrument_label for st in prot.stages] == ["STAGE_1", "STAGE_2", "STAGE_3"]
    assert "STAGE_2" not in prot.to_scpi_string().split("STAGE_3")[1]


def test_from_xml_leaves_pcr_off():
    prot = Protocol(
        [Stage([Step(60, 95)]), Stage([Step(30, 60, collect=True, pcr=False)], repeat=10)],
        name="xml_pcr",
        filters=["x1-m4"],
    )
    parsed = Protocol.from_xml(prot.to_xml()[0].getroot())
    assert [step.pcr for stage in parsed.stages for step in stage.steps] == [False, False]


def test_stage_labels_survive_an_eds_round_trip(tmp_path):
    """AB's own stage labels should be kept when an experiment is saved and reloaded."""
    exp = Experiment.from_file(pathlib.Path(__file__).parent / "test.eds")
    labels = [st._instrument_label for st in exp.protocol.stages]
    exp.save_file(tmp_path)
    reloaded = Experiment.from_file(tmp_path / f"{exp.name}.eds")
    assert [st._instrument_label for st in reloaded.protocol.stages] == labels


@pytest.mark.parametrize(
    ("step", "warns"),
    [
        (Step(60, 60, collect=True, repeat=3), True),
        (Step(60, 60, filters=["x1-m4"], repeat=3), True),
        (Step(60, 60, collect=False, filters=["x1-m4"], repeat=3), False),
        (Step(60, 60, repeat=3), False),
        (Step(60, 60, filters=["x1-m4"]), False),
    ],
)
def test_validate_warns_about_repeated_collecting_step(caplog, step, warns):
    with caplog.at_level(logging.WARNING, logger="qslib.protocol"):
        Protocol([Stage([step])], filters=["x1-m4"]).validate()
    assert ("collects data and has repeat=3" in caplog.text) == warns


def test_instrument_label_property():
    s = Stage.hold_for(80, "1 min")
    assert s.instrument_label is None
    s.instrument_label = "Anneal (slow)"
    assert s._instrument_label == "Anneal (slow)"
    prot = Protocol([s], name="labels")
    assert Protocol.from_scpi_string(prot.to_scpi_string()).stages[0].instrument_label == "Anneal (slow)"


@pytest.mark.parametrize(
    "label,warns",
    [("STAGE_1", False), ("a label", False), ("Anneal (slow) 1.5", False), ("semi;colon", True), ("Étape 1", True)],
)
def test_validate_warns_about_labels_the_server_refuses(caplog, label, warns):
    s = Stage.hold_for(80, "1 min")
    s.instrument_label = label
    with caplog.at_level("WARNING", logger="qslib.protocol"):
        Protocol([s], name="labels").validate()
    assert ("not accepted by qslib-server" in caplog.text) == warns


def test_info_str_shows_non_default_ramp_rate():
    assert "ramp rate" not in Step(30, 60).info_str(1)
    assert "37.5% ramp rate" in Step(30, 60, ramp_rate=37.5).info_str(1)
    assert "50% ramp rate" in Step(30, 60, ramp_rate=50).info_str(1)
    assert "37.5% ramp rate" in str(Protocol([Stage([Step(30, 60, ramp_rate=37.5)])]))


def test_command_registration_leaves_no_module_names():
    import qslib.protocol

    assert not hasattr(qslib.protocol, "c")
    assert not hasattr(qslib.protocol, "n")
