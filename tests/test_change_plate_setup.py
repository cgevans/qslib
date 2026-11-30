# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Tests for reading and writing a run's plate setup on a machine, without hardware."""

from __future__ import annotations

import base64
import re

import pytest

from _scripted_server import CapabilityLinks
from qslib import Experiment, Machine, PlateSetup
from qslib._qslib import CommandError, RunStatus
from qslib.scpi_commands import SCPICommand

RUN = "ps-run"
PATH = f"experiments:{RUN}/apldbio/sds/plate_setup.xml"
ABSPATH = f"/data/vendor/IS/experiments/{RUN}/apldbio/sds/plate_setup.xml"

EXISTING_384 = PlateSetup({"old": ["P24"]}, plate_type=384).to_xml_string()


def _with_name(xml: str, name: str) -> str:
    return xml.replace("<Plate><Name/>", f"<Plate><Name>{name}</Name>", 1)


class FakeScpi:
    """A direct SCPI connection with a small file store and one run directory."""

    def __init__(
        self,
        files: dict[str, bytes] | None = None,
        *,
        current: str = "-",
        fail_write: bool = False,
    ) -> None:
        self.files = dict(files or {})
        self.current = current
        self.fail_write = fail_write
        self.writes: list[str] = []

    def install(self, machine: Machine) -> Machine:
        machine.run_command_to_bytes = self.read  # type: ignore[method-assign]
        machine.run_command_bytes = self.command_bytes  # type: ignore[method-assign]
        machine.connection = self  # type: ignore[assignment]
        return machine

    def read(self, command: str | SCPICommand) -> bytes:
        text = command.to_string() if isinstance(command, SCPICommand) else command
        match = re.search(r"(experiments:\S+)", text)
        assert match is not None
        path = match.group(1)
        if path not in self.files:
            raise CommandError(
                {
                    "error": "IOError",
                    "args": {"message": "No such file or directory", "filename": path},
                    "message": f"--> No such file or directory: '{path}'",
                }
            )
        return b"<quote>\n" + base64.encodebytes(self.files[path]) + b"</quote>"

    def command_bytes(self, command: bytes) -> bytes:
        if command.startswith(b"FILE:WRITE "):
            path = command.split(b" ", 2)[1].decode()
            if self.fail_write:
                raise CommandError({"error": "IOError", "message": "write failed"})
            body = command.split(b"<quote.base64>\n", 1)[1].rsplit(b"\n</quote.base64>", 1)[0]
            self.files[path] = base64.decodebytes(body)
            self.writes.append(path)
            return b""
        assert command == RunStatus.command()
        if self.current == "-":
            return b"- -1 = -1 = -1 -1 Idle"
        return f"{self.current} 1 =1 1 =1 1 1 Running".encode()

    def connected(self) -> bool:
        return False

    def _current_run_name(self) -> str | None:
        return None if self.current == "-" else self.current


def _machine(fake: FakeScpi) -> Machine:
    return fake.install(Machine("instrument", automatic=False))


def test_get_plate_setup_reads_explicit_path_over_scpi():
    fake = FakeScpi({PATH: EXISTING_384.encode()}, current=RUN)
    machine = _machine(fake)
    for run in (RUN, None):
        ps = machine.get_plate_setup(run)
        assert ps.plate_type == 384
        assert ps.sample_wells["old"] == ["P24"]


def test_get_plate_setup_missing_file():
    machine = _machine(FakeScpi())
    with pytest.raises(FileNotFoundError):
        machine.get_plate_setup(RUN)


def test_set_plate_setup_without_existing_file_writes_complete_document():
    fake = FakeScpi()
    machine = _machine(fake)
    machine.set_plate_setup({"a": ["A1", "A2"]}, RUN)
    assert fake.writes == [PATH]
    written = PlateSetup.from_xml_string(fake.files[PATH])
    assert written.plate_type == 96
    assert sorted(written.sample_wells["a"]) == ["A1", "A2"]


def test_set_plate_setup_preserves_existing_document():
    existing = _with_name(EXISTING_384, "kept name")
    fake = FakeScpi({PATH: existing.encode()})
    machine = _machine(fake)
    machine.set_plate_setup({"new": ["P1"]}, RUN)
    written = fake.files[PATH].decode()
    assert "<Name>kept name</Name>" in written
    ps = PlateSetup.from_xml_string(written)
    assert ps.plate_type == 384
    assert dict(ps.sample_wells) == {"new": ["P1"]}
    assert written == PlateSetup(samples=ps.samples_by_name, plate_type=384).to_xml_string(existing)


def test_set_plate_setup_rejects_plate_type_mismatch():
    fake = FakeScpi({PATH: EXISTING_384.encode()})
    machine = _machine(fake)
    with pytest.raises(ValueError, match="96-well plate.*384-well plate"):
        machine.set_plate_setup(PlateSetup({"a": "A1"}), RUN)
    assert fake.writes == []
    machine.set_plate_setup(PlateSetup({"a": "A1"}), RUN, preserve_existing=False)
    assert PlateSetup.from_xml_string(fake.files[PATH]).plate_type == 96


def test_set_plate_setup_rejects_wells_outside_plate():
    fake = FakeScpi()
    machine = _machine(fake)
    with pytest.raises(ValueError, match="P24"):
        machine.set_plate_setup({"a": ["A1", "P24"]}, RUN)
    assert fake.writes == []


def _experiment() -> Experiment:
    exp = Experiment(RUN)
    exp.plate_setup = PlateSetup({"before": ["B1"]})
    exp._update_platesetup_xml()
    return exp


def test_change_plate_setup_running():
    fake = FakeScpi(current=RUN)
    exp = _experiment()
    exp.change_plate_setup({"after": ["C1"]}, _machine(fake))
    assert fake.writes == [PATH]
    assert dict(exp.plate_setup.sample_wells) == {"after": ["C1"]}
    assert exp._sdspath("plate_setup.xml").read_bytes() == fake.files[PATH]


def test_change_plate_setup_with_no_run_in_progress():
    fake = FakeScpi()
    exp = _experiment()
    exp.change_plate_setup(PlateSetup({"after": "C1"}), _machine(fake))
    assert fake.writes == [PATH]


def test_change_plate_setup_none_writes_current_plate_setup():
    existing = _with_name(EXISTING_384, "kept name")
    fake = FakeScpi({PATH: existing.encode()}, current=RUN)
    exp = Experiment(RUN)
    exp.plate_setup = PlateSetup({"local": ["P2"]}, plate_type=384)
    exp.change_plate_setup(None, _machine(fake))
    written = fake.files[PATH].decode()
    assert "<Name>kept name</Name>" in written
    assert dict(PlateSetup.from_xml_string(written).sample_wells) == {"local": ["P2"]}
    assert exp._sdspath("plate_setup.xml").read_text() == written


def test_read_error_other_than_missing_file_is_raised():
    fake = FakeScpi()
    machine = _machine(fake)

    def fail(_command):
        raise CommandError({"error": "IOError", "message": "Permission denied"})

    machine.run_command_to_bytes = fail  # type: ignore[method-assign]
    with pytest.raises(CommandError, match="Permission denied"):
        machine.set_plate_setup({"a": "A1"}, RUN)
    assert fake.writes == []


def test_change_plate_setup_leaves_local_copy_after_failed_write():
    fake = FakeScpi(current=RUN, fail_write=True)
    exp = _experiment()
    before = exp._sdspath("plate_setup.xml").read_bytes()
    with pytest.raises(CommandError):
        exp.change_plate_setup({"after": ["C1"]}, _machine(fake))
    assert dict(exp.plate_setup.sample_wells) == {"before": ["B1"]}
    assert exp._sdspath("plate_setup.xml").read_bytes() == before


def test_change_plate_setup_leaves_local_copy_after_mismatch():
    fake = FakeScpi({PATH: EXISTING_384.encode()}, current=RUN)
    exp = _experiment()
    before = exp._sdspath("plate_setup.xml").read_bytes()
    with pytest.raises(ValueError):
        exp.change_plate_setup(PlateSetup({"after": ["C1"]}), _machine(fake))
    assert dict(exp.plate_setup.sample_wells) == {"before": ["B1"]}
    assert exp._sdspath("plate_setup.xml").read_bytes() == before


def test_plate_setup_uses_server_file_route(monkeypatch):
    calls: list[tuple] = []
    files: dict[str, bytes] = {ABSPATH: EXISTING_384.encode()}

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["files", "runs"], "file_writes": True}

        def get_file(self, path, *, context):
            assert context == "experiments"
            path = "/data/vendor/IS/experiments/" + path
            calls.append(("read", path))
            if path not in files:
                raise FileNotFoundError(path)
            return files[path]

        def put_file(self, path, data, *, context):
            assert context == "experiments"
            path = "/data/vendor/IS/experiments/" + path
            calls.append(("write", path))
            files[path] = data

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("plate setup calls must not open SCPI")),
    )

    machine.set_plate_setup({"new": ["P1"]}, RUN)
    assert machine.get_plate_setup(RUN).sample_wells["new"] == ["P1"]
    assert calls == [("read", ABSPATH), ("write", ABSPATH), ("read", ABSPATH)]


def test_change_plate_setup_mapping_takes_existing_plate_type():
    fake = FakeScpi({PATH: EXISTING_384.encode()}, current=RUN)
    exp = _experiment()
    exp.change_plate_setup({"after": ["P1"]}, _machine(fake))
    assert exp.plate_setup.plate_type == 384
    assert dict(exp.plate_setup.sample_wells) == {"after": ["P1"]}
