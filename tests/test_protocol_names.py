# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

import logging
import zipfile
from contextlib import nullcontext
from pathlib import Path

import pytest

from qslib import Experiment, Machine, Protocol, Stage, Step
from qslib.experiment import _parse_next_rp
from qslib.protocol import check_runnable_protocol_name

UNRUNNABLE = [
    "my protocol",
    "a(1)",
    "-dash",
    "semi;colon",
    'quo"te',
    "dollar$x",
    "tab\tname",
    "",
    "exact.v2",
    ".hidden",
    "0123",
    "00",
    "1e5",
    "1E-5",
    "Infinity",
    "inf",
    "NaN",
    "True",
    "false",
    "yes",
    "OFF",
    "a" * 129,
    "\u00e9" * 65,
]
RUNNABLE = [
    "exact",
    "my-protocol_1",
    "2step",
    "20200220",
    "_x",
    "123",
    "0",
    "1e5x",
    "none",
    "Infinity1",
    "\u00e9t\u00e9",
    "a" * 128,
    "\u00e9" * 64,
]


def _protocol(name: str) -> Protocol:
    return Protocol([Stage([Step(30, 25)])], name=name)


@pytest.mark.parametrize("name", RUNNABLE)
def test_runnable_names_are_accepted(name):
    check_runnable_protocol_name(name)


@pytest.mark.parametrize("name", UNRUNNABLE)
def test_unrunnable_names_are_rejected(name):
    with pytest.raises(ValueError, match="letters, digits, '_' and '-'"):
        check_runnable_protocol_name(name)


def test_unrunnable_names_can_be_constructed_and_loaded():
    protocol = _protocol("my protocol")
    assert Protocol.from_scpi_string(protocol.to_scpi_string()).name == "my protocol"


def test_validate_warns_about_unrunnable_name(caplog):
    with caplog.at_level(logging.WARNING, logger="qslib.protocol"):
        _protocol("my protocol").validate()
    assert "cannot be used to run a protocol" in caplog.text

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="qslib.protocol"):
        _protocol("my_protocol").validate()
    assert "cannot be used to run a protocol" not in caplog.text


def test_define_protocol_rejects_unrunnable_name(monkeypatch):
    machine = Machine("instrument")
    commands: list[str] = []
    monkeypatch.setattr(machine, "ensured_connection", lambda *_args, **_kwargs: nullcontext(machine))
    monkeypatch.setattr(machine, "run_command", commands.append)
    monkeypatch.setattr(machine, "_wait_for_run_cleanup", lambda: None)

    with pytest.raises(ValueError, match="cannot be used to run"):
        machine.define_protocol(_protocol("my protocol"))
    assert commands == []

    machine.define_protocol(_protocol("my_protocol"))
    assert len(commands) == 1 and commands[0].startswith("PROTOCOL ")


def test_run_rejects_unrunnable_name_before_contacting_machine(monkeypatch):
    machine = Machine("instrument")

    def fail(*_args, **_kwargs):
        raise AssertionError("machine must not be contacted")

    monkeypatch.setattr("qslib._machine_server.server_for", fail)
    monkeypatch.setattr(machine, "ensured_connection", fail)
    monkeypatch.setattr(machine, "run_command", fail)
    experiment = Experiment("direct_run", protocol=_protocol("my protocol"))

    with pytest.raises(ValueError, match="cannot be used to run"):
        experiment.run(machine)
    assert experiment.runstate == "INIT"


def test_parse_next_rp_from_instrument_log():
    with zipfile.ZipFile(Path(__file__).parent / "test.eds") as z:
        msglog = z.read(next(n for n in z.namelist() if n.endswith("messages.log")))
    name, opts = _parse_next_rp(msglog)
    assert name == "2020-02-20_170706"
    assert opts == {"covertemperature": "105.0", "samplevolume": "50.0"}


def test_parse_next_rp_takes_protocol_name_not_run_title():
    msglog = b"Info 1.0 something\nDebug 1582218407.703 S: NEXT RP -SampleVolume=25.0 -RunMode=Standard proto_a run_b\n"
    assert _parse_next_rp(msglog) == ("proto_a", {"samplevolume": "25.0", "runmode": "Standard"})


def test_parse_next_rp_quoted_name():
    msglog = b'Debug 1.0 S: NEXT RP -SampleVolume=25.0 "my protocol" run_b\n'
    assert _parse_next_rp(msglog) == ("my protocol", {"samplevolume": "25.0"})


def test_parse_next_rp_missing():
    assert _parse_next_rp(b"Info 1.0 nothing here\n") is None
