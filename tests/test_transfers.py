# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Image selection on every loader, and verified sync over direct SCPI."""

from __future__ import annotations

import base64
import io
import json
import os
import shlex
import zipfile
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path

import pytest
from click.testing import CliRunner

import qslib._transfer
import qslib.cli
import qslib.experiment
from qslib import Experiment, Machine, Protocol, Stage, Step
from qslib._qslib import CommandError
from qslib.experiment import RunBeingCollectedError, SyncIncompleteError, _safe_extractall
from qslib.server import ServerError
from qslib._transfer import RECEIPT_NAME, file_unchanged, is_transfer_file, load_receipt

from _image_eds import IMAGE_EDS as EDS
from _image_eds import RUN


MTIME = 1_700_000_000.0


def _eds_members(include_images: bool = True) -> dict[str, bytes]:
    with zipfile.ZipFile(EDS) as archive:
        return {
            name: archive.read(name)
            for name in archive.namelist()
            if not name.endswith("/") and (include_images or "/images/" not in name)
        }


class _Response:
    def __init__(self, connection: _FakeInstrument, command: str):
        self.connection = connection
        self.command = command

    def get_response(self) -> str:
        return self.connection.answer_list(self.command)

    def get_response_bytes(self) -> bytes:
        return self.connection.answer_read(self.command)

    def get_response_bytes_with_timeout(self, _timeout) -> bytes:
        return self.get_response_bytes()


class _FakeInstrument:
    """Answers ``FILE:LIST? -verbose`` and ``FILE:READ?`` for one run folder."""

    def __init__(self, files: dict[str, bytes]):
        self.files = dict(files)
        self.mtimes = {name: MTIME for name in files}
        self.reads: list[str] = []
        self.read_errors: dict[str, CommandError] = {}
        self.running: str | None = None

    def _current_run_name(self) -> str | None:
        return self.running

    def connected(self) -> bool:
        return True

    def disconnect(self) -> None:
        pass

    def run_command(self, command: str) -> _Response:
        return _Response(self, command)

    def answer_list(self, command: str) -> str:
        words = shlex.split(command)
        if words[0] == "PROT?" or not words[0].endswith("LIST?"):
            raise CommandError({"error": "NoMatch", "args": {}, "message": "not answered"})
        assert words[:2] == ["FILE:LIST?", "-verbose"], command
        location = words[2].split(":", 1)[1].strip("/")
        prefix = location.removeprefix(RUN).strip("/")
        children: dict[str, str] = {}
        for name in self.files:
            if prefix and not name.startswith(prefix + "/"):
                continue
            rest = name[len(prefix) + 1 :] if prefix else name
            child = rest.split("/", 1)[0]
            children[child] = "folder" if "/" in rest else "file"
        lines = []
        for child, kind in sorted(children.items()):
            name = "/".join(filter(None, [prefix, child]))
            size = len(self.files[name]) if kind == "file" else 0
            mtime = self.mtimes.get(name, MTIME)
            lines.append(
                f'"experiments:{RUN}/{name}" -type={kind} -size={size} -mtime={mtime} -atime={mtime} -ctime={mtime}'
            )
        return "<quote.reply>\n" + "".join(line + "\n" for line in lines) + "</quote.reply>"

    def answer_read(self, command: str) -> bytes:
        words = shlex.split(command)
        assert words[0] == "FILE:READ?", command
        name = words[-1].split(":", 1)[1].removeprefix(RUN + "/")
        self.reads.append(name)
        if name in self.read_errors:
            raise self.read_errors[name]
        return b"<quote>\n" + base64.encodebytes(self.files[name]) + b"</quote>"


@pytest.fixture
def instrument():
    fake = _FakeInstrument(_eds_members())
    machine = Machine("instrument", automatic=False)
    machine._connection = fake
    return machine, fake


def _new_copy() -> Experiment:
    exp = Experiment(_create_xml=False)
    exp.name = RUN
    return exp


def _receipt(exp: Experiment) -> dict:
    return json.loads((exp._dir_base / RECEIPT_NAME).read_text())


def test_sync_copies_once_and_records_a_receipt(instrument, monkeypatch):
    machine, fake = instrument
    exp = _new_copy()
    seen: list[tuple[str, int, int | None]] = []
    batches: list[list[str]] = []
    read_files = machine.read_files

    def record_batch(paths, **kwargs):
        batches.append(paths)
        return read_files(paths, **kwargs)

    monkeypatch.setattr(machine, "read_files", record_batch)
    exp.sync_from_machine(machine, progress=lambda *args: seen.append(args))

    expected = set(_eds_members(include_images=False))
    assert len(batches) == 1
    assert set(batches[0]) == {f"experiments:{RUN}/{name}" for name in expected - {"apldbio/sds/messages.log"}}
    assert set(fake.reads) == expected
    for name in expected:
        local = exp._dir_base / name
        assert local.read_bytes() == fake.files[name]
        assert local.stat().st_mtime == MTIME
    receipt = _receipt(exp)
    assert receipt["host"] == "instrument" and receipt["run"] == RUN
    assert receipt["files"]["apldbio/sds/messages.log"] == {
        "size": len(fake.files["apldbio/sds/messages.log"]),
        "remote_mtime": MTIME,
    }
    total = sum(len(fake.files[name]) for name in expected)
    assert seen[-1][1:] == (total, total)

    fake.reads.clear()
    exp.sync_from_machine(machine)
    assert fake.reads == []


@pytest.mark.parametrize("include_images", [False, True])
def test_uncollected_scpi_zip_names_files_without_images(instrument, monkeypatch, include_images):
    machine, _fake = instrument

    def read_dir_as_zip(name, *, leaf, files):
        assert (name, leaf) == (RUN, "EXP")
        if include_images:
            assert files is None
        else:
            assert sorted(files) == sorted(_eds_members(include_images=False))
        return zipfile.ZipFile(EDS)

    def dir_file_names(name, leaf, *, include_images):
        members = _eds_members(include_images=include_images)
        return {f"{name}/{member}": member for member in members}

    monkeypatch.setattr(machine, "read_dir_as_zip", read_dir_as_zip)
    monkeypatch.setattr(machine, "_dir_file_names", dir_file_names)
    exp = Experiment.from_uncollected(machine, RUN, include_images=include_images)
    images = list((Path(exp._dir_eds) / "images").glob("*.tiff"))
    assert len(images) == (6 if include_images else 0)


def test_sync_recopies_a_short_local_file_with_a_newer_mtime(instrument):
    machine, fake = instrument
    exp = _new_copy()
    exp.sync_from_machine(machine)
    name = "apldbio/sds/plate_setup.xml"
    local = exp._dir_base / name
    local.write_bytes(fake.files[name][:10])

    fake.reads.clear()
    exp.sync_from_machine(machine)
    assert fake.reads == [name]
    assert local.read_bytes() == fake.files[name]

    # Without a receipt, size is still compared, not only mtime.
    (exp._dir_base / RECEIPT_NAME).unlink()
    local.write_bytes(fake.files[name][:10])
    fake.reads.clear()
    exp.sync_from_machine(machine)
    assert fake.reads == [name]
    assert local.read_bytes() == fake.files[name]


def test_sync_recopies_a_file_whose_remote_mtime_changed(instrument):
    machine, fake = instrument
    exp = _new_copy()
    exp.sync_from_machine(machine)
    name = "apldbio/sds/plate_setup.xml"
    fake.mtimes[name] = MTIME + 5
    fake.reads.clear()
    exp.sync_from_machine(machine)
    assert fake.reads == [name]
    assert _receipt(exp)["files"][name]["remote_mtime"] == MTIME + 5


def test_failed_read_keeps_the_previous_local_copy(instrument):
    machine, fake = instrument
    exp = _new_copy()
    exp.sync_from_machine(machine)
    name = "apldbio/sds/plate_setup.xml"
    local = exp._dir_base / name
    old = local.read_bytes()
    fake.files[name] = old + b"<!-- more -->"
    fake.read_errors[name] = CommandError(
        {"error": "IOError", "args": {"message": "No such file or directory", "filename": name}}
    )
    exp.sync_from_machine(machine)
    assert local.read_bytes() == old
    assert not [path for path in local.parent.iterdir() if is_transfer_file(path.name)]
    assert _receipt(exp)["files"][name]["size"] == len(old)


def _pending_names() -> list[str]:
    return sorted(name for name in _eds_members(include_images=False) if name != "apldbio/sds/messages.log")


def test_failed_file_does_not_stop_the_sync_and_is_retried(instrument):
    machine, fake = instrument
    exp = _new_copy()
    failing, *rest = _pending_names()
    error = CommandError({"error": "IOError", "args": {}, "message": "Permission denied"})
    fake.read_errors[failing] = error
    with pytest.raises(SyncIncompleteError) as raised:
        exp.sync_from_machine(machine)
    remote = f"experiments:{RUN}/{failing}"
    assert raised.value.failures == {remote: error}
    assert remote in str(raised.value)
    # Read in the batch, then once more on its own.
    assert fake.reads.count(failing) == 2
    assert not (exp._dir_base / failing).exists()
    for name in rest:
        assert (exp._dir_base / name).read_bytes() == fake.files[name]
    assert set(_receipt(exp)["files"]) == set(_eds_members(include_images=False)) - {failing}

    del fake.read_errors[failing]
    fake.reads.clear()
    exp.sync_from_machine(machine)
    assert fake.reads == [failing]
    assert (exp._dir_base / failing).read_bytes() == fake.files[failing]
    assert failing in _receipt(exp)["files"]


def test_timeout_in_the_batch_keeps_earlier_replies(instrument, monkeypatch):
    machine, fake = instrument
    exp = _new_copy()
    names = _pending_names()
    stalled = names[2]
    answer_read = fake.answer_read

    def stall_once(command: str) -> bytes:
        if command.strip().endswith(stalled) and stalled not in fake.reads:
            fake.reads.append(stalled)
            raise TimeoutError("Timed out waiting for response")
        return answer_read(command)

    monkeypatch.setattr(fake, "answer_read", stall_once)
    exp.sync_from_machine(machine)
    # Files before the timeout come from the batch; it and the rest are read
    # again one at a time.
    for name in names[:2]:
        assert fake.reads.count(name) == 1
    for name in names[3:]:
        assert fake.reads.count(name) == 1
    assert fake.reads.count(stalled) == 2
    for name in names:
        assert (exp._dir_base / name).read_bytes() == fake.files[name]
    assert set(_receipt(exp)["files"]) == set(_eds_members(include_images=False))


def test_read_files_records_a_timeout_for_every_unread_path(instrument, monkeypatch):
    machine, fake = instrument
    names = _pending_names()
    paths = [f"experiments:{RUN}/{name}" for name in names]
    error = TimeoutError("Timed out waiting for response")
    fake.read_errors[names[1]] = error
    failures: dict[str, Exception] = {}
    contents = machine.read_files(paths, failures=failures)
    assert list(contents) == paths[:1]
    assert failures == dict.fromkeys(paths[1:], error)
    with pytest.raises(TimeoutError):
        machine.read_files(paths)


def test_local_failure_after_copying_leaves_the_file_to_be_copied_again(instrument, monkeypatch):
    machine, fake = instrument
    exp = _new_copy()
    failing = _pending_names()[0]
    utime = os.utime

    def failing_utime(path, *args, **kwargs):
        if Path(path) == exp._dir_base / failing:
            raise OSError("disk error")
        return utime(path, *args, **kwargs)

    monkeypatch.setattr(os, "utime", failing_utime)
    with pytest.raises(SyncIncompleteError):
        exp.sync_from_machine(machine)
    assert not (exp._dir_base / failing).exists()
    assert failing not in _receipt(exp)["files"]

    monkeypatch.setattr(os, "utime", utime)
    fake.reads.clear()
    exp.sync_from_machine(machine)
    assert fake.reads == [failing]


def test_sync_images_and_deprecated_keyword(instrument):
    machine, fake = instrument
    exp = _new_copy()
    with pytest.warns(DeprecationWarning, match="include_images"):
        exp.sync_from_machine(machine, include_tiffs=True)
    assert set(fake.reads) == set(_eds_members())
    assert len(exp.tiff_images) == 6


def test_save_file_leaves_out_receipts_and_partial_downloads(instrument):
    machine, _fake = instrument
    exp = _new_copy()
    exp.sync_from_machine(machine)
    (exp._dir_eds / ".filterdata.xml.part").write_bytes(b"partial")
    (exp._dir_eds / ".filterdata.xml.part.json").write_text('"1-1"')
    output = io.BytesIO()
    exp.save_file(output, update_files=False)
    names = zipfile.ZipFile(output).namelist()
    assert "apldbio/sds/messages.log" in names
    assert not [name for name in names if is_transfer_file(os.path.basename(name))]


def test_receipt_for_another_run_is_ignored(tmp_path: Path):
    path = tmp_path / RECEIPT_NAME
    path.write_text(json.dumps({"format": 1, "host": "a", "run": "x", "files": {"f": {}}}))
    assert load_receipt(path, host="a", run="y")["files"] == {}
    assert load_receipt(path, host="a", run="x")["files"] == {"f": {}}
    path.write_text("not json")
    assert load_receipt(path, host="a", run="x")["files"] == {}


def test_extraction_refuses_a_member_in_a_sibling_folder_with_a_longer_name(tmp_path: Path):
    target = tmp_path / "run"
    target.mkdir()
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("../run2/escaped.txt", b"x")
    with zipfile.ZipFile(archive) as z, pytest.raises(ValueError, match="outside target"):
        _safe_extractall(z, target)
    assert not (tmp_path / "run2").exists()


def test_file_unchanged_rule(tmp_path: Path):
    local = tmp_path / "f"
    local.write_bytes(b"12345")
    os.utime(local, (MTIME, MTIME))
    entry = {"size": 5, "remote_mtime": MTIME}
    assert file_unchanged(entry, 5, MTIME, local)
    assert not file_unchanged(entry, 5, MTIME + 1, local)
    assert not file_unchanged(entry, 6, MTIME, local)
    assert file_unchanged(None, 5, MTIME, local)
    assert file_unchanged(None, 5, MTIME - 1, local)
    assert not file_unchanged(None, 5, MTIME + 1, local)
    assert not file_unchanged(None, 4, MTIME - 1, local)
    assert not file_unchanged(entry, 5, MTIME, tmp_path / "missing")


def test_download_file_over_scpi_is_atomic(instrument, tmp_path: Path):
    machine, fake = instrument
    dest = tmp_path / "plate_setup.xml"
    dest.write_bytes(b"old")
    name = "apldbio/sds/plate_setup.xml"
    fake.read_errors[name] = CommandError({"error": "IOError", "args": {}, "message": "gone"})
    with pytest.raises(CommandError):
        machine.download_file(f"experiments:{RUN}/{name}", dest)
    assert dest.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [dest]

    del fake.read_errors[name]
    seen = []
    info = machine.download_file(f"experiments:{RUN}/{name}", dest, progress=lambda *args: seen.append(args))
    assert dest.read_bytes() == fake.files[name]
    assert info == {"size": len(fake.files[name]), "etag": None, "mtime": None}
    assert seen == [(f"experiments:{RUN}/{name}", info["size"], info["size"])]


# --- Stored EDS files over direct SCPI ---


class _StoredEdsInstrument(_FakeInstrument):
    def __init__(self, stored_name: str = f"{RUN}.eds"):
        super().__init__({})
        self.stored = EDS.read_bytes()
        self.stored_name = stored_name
        self.read_names: list[str] = []

    def answer_read(self, command: str) -> bytes:
        name = shlex.split(command)[-1].removeprefix("public_run_complete:")
        self.read_names.append(name)
        if name != self.stored_name:
            path = f"/sdcard/public_run_complete/{name}"
            message = "No such file or directory"
            raise CommandError({"error": "IOError", "args": {"message": message, "filename": path}})
        return b"<quote>\n" + base64.encodebytes(self.stored) + b"</quote>"


@pytest.mark.parametrize("include_images", [True, False])
def test_from_machine_storage_over_scpi(include_images):
    machine = Machine("instrument", automatic=False)
    machine._connection = _StoredEdsInstrument()
    exp = Experiment.from_machine_storage(machine, RUN, include_images=include_images)
    images = exp._dir_eds / "images"
    assert images.exists() == include_images
    assert (exp._dir_eds / "filterdata.xml").exists()
    if include_images:
        assert len(exp.tiff_images) == 6


def test_from_machine_storage_over_scpi_tries_each_name():
    machine = Machine("instrument", automatic=False)
    fake = _StoredEdsInstrument(stored_name="a run")
    machine._connection = fake
    exp = Experiment.from_machine_storage(machine, "a run")
    assert (exp._dir_eds / "filterdata.xml").exists()
    assert fake.read_names == ["a_run.eds", "a_run", "a run.eds", "a run"]

    fake.stored_name = "other"
    with pytest.raises(FileNotFoundError, match="Could not find"):
        Experiment.from_machine_storage(machine, "a run")


class _CollectedInstrument(_StoredEdsInstrument):
    """The run's folder has gone from ``experiments:``, and its EDS file is stored."""

    def answer_list(self, command: str) -> str:
        location = shlex.split(command)[-1]
        raise CommandError(
            {"error": "NoMatch", "args": {"location": location}, "message": f"--> No match for {location}"}
        )


def test_sync_after_collection_updates_from_the_stored_eds(instrument, caplog):
    machine, _fake = instrument
    exp = _new_copy()
    exp.sync_from_machine(machine)
    assert (exp._dir_base / RECEIPT_NAME).exists()
    (exp._dir_base / "apldbio/sds/plate_setup.xml").write_bytes(b"stale")

    machine._connection = _CollectedInstrument()
    with caplog.at_level("WARNING"):
        exp.sync_from_machine(machine)
    assert not caplog.records
    for name, data in _eds_members(include_images=False).items():
        assert (exp._dir_base / name).read_bytes() == data
    assert not (exp._dir_base / "apldbio/sds/images").exists()
    assert not (exp._dir_base / RECEIPT_NAME).exists()

    exp.sync_from_machine(machine, include_images=True)
    assert len(exp.tiff_images) == 6


class _ListErrorInstrument(_FakeInstrument):
    """Lists the run folder, but answers ``LIST?`` of ``failing`` with ``error``."""

    def __init__(self, files: dict[str, bytes], failing: str, error: dict):
        super().__init__(files)
        self.failing = failing
        self.error = error

    def answer_list(self, command: str) -> str:
        if shlex.split(command)[-1] == self.failing:
            raise CommandError(self.error)
        return super().answer_list(command)


def _no_match(location: str) -> dict:
    return {"error": "NoMatch", "args": {"location": location}, "message": f"--> No match for {location}"}


@pytest.mark.parametrize(
    ("failing", "error"),
    [
        (f"experiments:{RUN}/", {"error": "InsufficientAccess", "args": {}, "message": "denied"}),
        (f"experiments:{RUN}/apldbio/sds", _no_match(f"experiments:{RUN}/apldbio/sds")),
    ],
)
def test_sync_raises_other_listing_errors(failing, error):
    machine = Machine("instrument", automatic=False)
    machine._connection = _ListErrorInstrument(_eds_members(), failing, error)
    with pytest.raises(CommandError):
        _new_copy().sync_from_machine(machine)


def test_sync_falls_back_to_storage_when_listing_raises_file_not_found(monkeypatch):
    machine = Machine("instrument", automatic=False)
    machine._connection = _StoredEdsInstrument()

    def missing(path, **_kwargs):
        raise FileNotFoundError(path)

    monkeypatch.setattr(machine, "list_files", missing)
    exp = _new_copy()
    exp.sync_from_machine(machine)
    assert (exp._dir_base / "apldbio/sds/plate_setup.xml").read_bytes() == _eds_members()["apldbio/sds/plate_setup.xml"]


@pytest.mark.parametrize("stored_name", [f"{RUN}.eds", "another.eds"])
def test_sync_after_collection_leaves_the_local_copy_when_the_stored_run_does_not_match(instrument, stored_name):
    machine, _fake = instrument
    exp = _new_copy()
    exp.sync_from_machine(machine)
    local_log = exp._dir_base / "apldbio/sds/messages.log"
    if stored_name == f"{RUN}.eds":
        local_log.write_bytes(b"a log from another run")
    before = _local_files(exp)

    machine._connection = _CollectedInstrument()
    machine._connection.stored_name = stored_name
    with pytest.raises(ValueError if stored_name == f"{RUN}.eds" else FileNotFoundError):
        exp.sync_from_machine(machine)
    assert _local_files(exp) == before


def _local_files(exp: Experiment) -> dict[Path, bytes]:
    return {path: path.read_bytes() for path in exp._dir_base.rglob("*") if path.is_file()}


class _CollectingInstrument(_FakeInstrument):
    """Collects the run, as the instrument's own software may, at the first
    ``FILE:READ?`` of the run folder, or before the sync with ``collected``:
    the folder moves to storage.  The stored EDS file is ``stored``, missing
    if ``None``."""

    def __init__(self, stored: bytes | None, collected: bool = False):
        super().__init__(_eds_members())
        self.collected = collected
        self.stored = stored

    def answer_list(self, command: str) -> str:
        if self.collected:
            location = shlex.split(command)[-1]
            if location == f"public_run_complete:{RUN}/":
                line = f'"{location}filterdata.xml" -type=file -size=1 -mtime={MTIME} -atime={MTIME} -ctime={MTIME}'
                return "<quote.reply>\n" + line + "\n</quote.reply>"
            raise CommandError(_no_match(location))
        return super().answer_list(command)

    def answer_read(self, command: str) -> bytes:
        path = shlex.split(command)[-1]
        if path.startswith("experiments:"):
            self.collected = True
        data = self.stored if path == f"public_run_complete:{RUN}.eds" else None
        if data is None:
            filename = "/sdcard/" + path.replace(":", "/", 1)
            message = "Is a directory" if path == f"public_run_complete:{RUN}" else "No such file or directory"
            raise CommandError({"error": "IOError", "args": {"message": message, "filename": filename}})
        return b"<quote>\n" + base64.encodebytes(data) + b"</quote>"


def _synced_copy() -> Experiment:
    machine = Machine("instrument", automatic=False)
    machine._connection = _FakeInstrument(_eds_members())
    exp = _new_copy()
    exp.sync_from_machine(machine)
    return exp


def test_sync_updates_from_the_stored_eds_when_the_run_folder_moves(caplog):
    machine = Machine("instrument", automatic=False)
    fake = _CollectingInstrument(EDS.read_bytes())
    machine._connection = fake
    exp = _new_copy()
    with caplog.at_level("WARNING"):
        exp.sync_from_machine(machine)
    assert not caplog.records
    assert fake.collected
    for name, data in _eds_members(include_images=False).items():
        assert (exp._dir_base / name).read_bytes() == data
    assert not (exp._dir_base / RECEIPT_NAME).exists()


@pytest.mark.parametrize("synced", [True, False])
@pytest.mark.parametrize("collected", [False, True])
@pytest.mark.parametrize("stored", [None, EDS.read_bytes()[:5000]])
def test_sync_during_collection_raises_and_leaves_the_local_copy(synced, collected, stored):
    exp = _synced_copy() if synced else _new_copy()
    before = _local_files(exp)
    machine = Machine("instrument", automatic=False)
    fake = _CollectingInstrument(stored, collected=collected)
    # A changed file, so that the sync reads the run folder.
    fake.mtimes["apldbio/sds/plate_setup.xml"] = MTIME + 10
    machine._connection = fake
    with pytest.raises(RunBeingCollectedError, match="sync again later") as raised:
        exp.sync_from_machine(machine)
    assert isinstance(raised.value, SyncIncompleteError)
    assert fake.collected
    assert _local_files(exp) == before


@pytest.mark.parametrize("stored_name", ["another.eds", f"{RUN}.eds"])
def test_sync_of_a_run_in_neither_place_raises_at_once(stored_name):
    machine = Machine("instrument", automatic=False)
    machine._connection = _CollectedInstrument()
    machine._connection.stored_name = stored_name
    if stored_name != "another.eds":
        machine._connection.stored = EDS.read_bytes()[:5000]
    with pytest.raises(FileNotFoundError if stored_name == "another.eds" else zipfile.BadZipFile):
        _new_copy().sync_from_machine(machine)


def test_sync_finds_the_move_when_copying_files_one_at_a_time(monkeypatch, caplog):
    machine = Machine("instrument", automatic=False)
    fake = _CollectingInstrument(EDS.read_bytes())
    machine._connection = fake

    def no_batch(paths, **kwargs):
        raise OSError("no batch")

    monkeypatch.setattr(machine, "read_files", no_batch)
    exp = _new_copy()
    with caplog.at_level("WARNING"):
        exp.sync_from_machine(machine)
    assert fake.collected
    assert not any("was deleted" in message for message in caplog.messages)
    for name, data in _eds_members(include_images=False).items():
        assert (exp._dir_base / name).read_bytes() == data
    assert not (exp._dir_base / RECEIPT_NAME).exists()


def test_sync_reports_collection_when_the_stored_eds_changes_while_read_over_http(monkeypatch):
    exp = _synced_copy()
    before = _local_files(exp)
    machine = Machine("instrument", automatic=False)
    machine._connection = _CollectingInstrument(EDS.read_bytes(), collected=True)
    error = ServerError("file changed on qslib-server while it was being read", code="file_changed")

    def changing(cls, machine, name, **kwargs):
        raise error

    monkeypatch.setattr(Experiment, "from_machine_storage", classmethod(changing))
    with pytest.raises(RunBeingCollectedError) as raised:
        exp.sync_from_machine(machine)
    assert raised.value.__cause__ is error
    assert _local_files(exp) == before

    def failing(cls, machine, name, **kwargs):
        raise ServerError("other", code="internal")

    monkeypatch.setattr(Experiment, "from_machine_storage", classmethod(failing))
    with pytest.raises(ServerError, match="other"):
        exp.sync_from_machine(machine)


def test_sync_of_the_current_run_skips_deleted_files(instrument, caplog):
    machine, fake = instrument
    fake.running = RUN
    name = "apldbio/sds/plate_setup.xml"
    path = f"/sdcard/experiments/{RUN}/{name}"
    fake.read_errors[name] = CommandError(
        {"error": "IOError", "args": {"message": "No such file or directory", "filename": path}}
    )
    exp = _new_copy()
    with caplog.at_level("WARNING"):
        exp.sync_from_machine(machine)
    assert f"experiments:{RUN}/{name} was deleted before it could be copied" in caplog.messages
    assert (exp._dir_base / RECEIPT_NAME).exists()


def test_sync_reads_the_live_protocol_only_for_the_current_run(instrument, monkeypatch, caplog):
    machine, fake = instrument
    calls = []
    monkeypatch.setattr(machine, "get_running_protocol", lambda: calls.append(1) or Protocol([Stage([Step(1, 50)])]))
    exp = _new_copy()
    fake.running = "another run"
    with caplog.at_level("WARNING"):
        exp.sync_from_machine(machine)
    assert not caplog.records
    assert calls == []
    fake.running = RUN
    exp.sync_from_machine(machine)
    assert calls == [1]


@pytest.mark.parametrize("include_images", [False, True])
def test_from_running_copies_the_folder_as_a_sync_does(instrument, monkeypatch, include_images):
    machine, fake = instrument
    monkeypatch.setattr(machine, "get_running_protocol", lambda: Protocol([Stage([Step(1, 50)])]))
    fake.running = RUN
    exp = Experiment.from_running(machine, include_images=include_images)
    expected = set(_eds_members(include_images))
    assert set(fake.reads) == expected
    for name in expected:
        assert (exp._dir_base / name).read_bytes() == fake.files[name]
    receipt = _receipt(exp)
    assert receipt["run"] == RUN and set(receipt["files"]) == expected
    assert exp.runtitle_safe == RUN

    fake.reads.clear()
    exp.sync_from_machine(machine, include_images=include_images)
    assert fake.reads == []


@pytest.mark.parametrize("include_images", [False, True])
def test_uncollected_scpi_files_copies_the_folder_as_a_sync_does(instrument, include_images):
    machine, fake = instrument
    exp = Experiment.from_uncollected(machine, RUN, method="files", include_images=include_images)
    expected = set(_eds_members(include_images))
    assert set(fake.reads) == expected
    for name in expected:
        assert (exp._dir_base / name).read_bytes() == fake.files[name]
    assert set(_receipt(exp)["files"]) == expected


def test_load_run_from_storage_includes_images_by_default(monkeypatch):
    calls = []
    monkeypatch.setattr(
        Experiment, "from_machine_storage", classmethod(lambda cls, m, name, **kwargs: calls.append(kwargs))
    )
    machine = Machine("instrument", automatic=False)
    machine.load_run_from_storage("run")
    machine.load_run_from_storage("run", include_images=False)
    assert calls == [{"include_images": True}, {"include_images": False}]


# --- Forwarding of include_images ---


class _DispatchMachine:
    host = "instrument"

    def __init__(self, running: str | None, stored: list[str], working: list[str]):
        self.current_run_name = running
        self.stored = stored
        self.working = working

    def ensured_connection(self):
        return nullcontext(self)

    def list_runs_in_storage(self, verbose: bool = False):
        if verbose:
            return [{"path": name, "mtime": datetime.now(tz=timezone.utc)} for name in self.stored]
        return self.stored

    def list_files(self, *_args, **_kwargs):
        return [name + "/" for name in self.working]


@pytest.fixture
def loader_calls(monkeypatch):
    calls: list[tuple[str, dict]] = []
    for name in ("from_running", "from_machine_storage", "from_uncollected"):

        def record(cls, *args, _name=name, **kwargs):
            if _name == "from_running" and args[0].current_run_name is None:
                raise ValueError("Nothing is currently running.")
            calls.append((_name, kwargs))
            return None

        monkeypatch.setattr(Experiment, name, classmethod(record))
    return calls


@pytest.mark.parametrize(
    ("machine", "loader"),
    [
        (_DispatchMachine("run", [], []), "from_running"),
        (_DispatchMachine(None, ["run"], []), "from_machine_storage"),
        (_DispatchMachine(None, [], ["run"]), "from_uncollected"),
    ],
)
@pytest.mark.parametrize("include_images", [None, True, False])
def test_from_machine_forwards_include_images(loader_calls, machine, loader, include_images):
    Experiment.from_machine(machine, "run", include_images=include_images)
    expected = {} if include_images is None else {"include_images": include_images}
    assert loader_calls == [(loader, expected)]


@pytest.mark.parametrize("running", ["run", None])
@pytest.mark.parametrize("include_images", [None, True, False])
def test_latest_from_machine_forwards_include_images(loader_calls, running, include_images):
    Experiment.latest_from_machine(_DispatchMachine(running, ["run"], []), include_images=include_images)
    expected = {} if include_images is None else {"include_images": include_images}
    assert loader_calls == [("from_running" if running else "from_machine_storage", expected)]


@pytest.mark.parametrize(("flag", "expected"), [([], None), (["--images"], True), (["--no-images"], False)])
def test_cli_copy_images_flag(monkeypatch, tmp_path: Path, flag, expected):
    calls = []

    class FakeMachine:
        def __init__(self, *_args, **_kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    class FakeExperiment:
        def save_file(self, *_args, **_kwargs):
            pass

    def from_machine(machine, name, *, include_images):
        calls.append(include_images)
        return FakeExperiment()

    monkeypatch.setattr(qslib.cli, "Machine", FakeMachine)
    monkeypatch.setattr(qslib.cli.Experiment, "from_machine", from_machine)
    result = CliRunner().invoke(qslib.cli.cli, ["copy", "instrument", "run", "-o", str(tmp_path / "x.eds"), *flag])
    assert result.exit_code == 0, result.output
    assert calls == [expected]
