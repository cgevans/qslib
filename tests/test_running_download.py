# SPDX-FileCopyrightText: 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Reading run folders file by file or as a ZIP archive, and timeouts."""

from __future__ import annotations

import base64
import io
import shlex
import time
import zipfile
from contextlib import nullcontext
from types import SimpleNamespace
from pathlib import Path

import pytest

import qslib.machine
from qslib import Experiment, Machine, PlateSetup, Protocol, Stage
from qslib.experiment import AlreadyExistsUncollectedError, AlreadyExistsWorkingError, _download_run_folder
from qslib._util import in_folder
from qslib.scpi_commands import CommandError
from _scripted_server import Reply, ScriptedServer
from qslib.server import ServerClient, ServerError, ServerUnavailable

ROOT = "/data/vendor/IS/experiments/run"
MID_RUN = Path(__file__).parent / "mid-run.eds"

FILES = {
    "apldbio/sds/experiment.xml": b"<experiment/>",
    "apldbio/sds/messages.log": b"log",
    "apldbio/sds/filter/S01_C001_T01_P0001_M1_X1_filterdata.xml": b"<filter/>",
    "apldbio/sds/images/S01_C001_T01_P0001_M1_X1_E1.tiff": b"tiff1",
    "apldbio/sds/images/S01_C001_T01_P0001_M1_X1_E2.tiff": b"tiff2",
}
IMAGES = {name for name in FILES if "/images/" in name}


class _Response:
    def __init__(self, connection: _FakeInstrument, command: str):
        self.connection = connection
        self.command = command

    def get_response(self) -> str:
        return self.connection.answer_text(self.command)

    def get_response_bytes(self) -> bytes:
        if self.command.startswith("EXP:READ?"):
            self.connection.events.append("reply")
            return self.connection.answer_read(self.command)
        return self.get_response_bytes_with_timeout(None)

    def get_response_bytes_with_timeout(self, timeout) -> bytes:
        self.connection.timeouts.append(timeout)
        return self.connection.answer_zip(self.command)


class _FakeInstrument:
    """Answers ``EXP:LIST? -verbose``, ``EXP:READ?`` and ``EXP:ZIPREAD?`` for one folder."""

    def __init__(self, files: dict[str, bytes]):
        self.files = dict(files)
        self.commands: list[str] = []
        self.timeouts: list[float | None] = []
        self.events: list[str] = []
        self.vanished: set[str] = set()
        self.folder = "run"
        self.zip_error: CommandError | None = None

    def connected(self) -> bool:
        return True

    def disconnect(self) -> None:
        pass

    def run_command(self, command: str) -> _Response:
        self.commands.append(command)
        if command.startswith("EXP:READ?"):
            self.events.append("send")
        return _Response(self, command)

    def answer_text(self, command: str) -> str:
        words = [word for word in shlex.split(command) if word != "-verbose"]
        assert words[0] == "EXP:LIST?" and len(words) == 2, command
        location = words[1].split(":", 1)[-1].strip("/")
        if location != self.folder and not location.startswith(self.folder + "/"):
            raise CommandError({"error": "NoMatch", "args": {"location": location}})
        prefix = location.removeprefix(self.folder).strip("/")
        children: dict[str, str] = {}
        for name in self.files:
            if prefix and not name.startswith(prefix + "/"):
                continue
            rest = name[len(prefix) + 1 :] if prefix else name
            child = rest.split("/", 1)[0]
            children[child] = "folder" if "/" in rest else "file"
        lines = [
            f'"{"/".join(filter(None, [self.folder, prefix, child]))}" -type={kind} -size=5 -mtime=1.0 -atime=1.0 -ctime=1.0'
            for child, kind in sorted(children.items())
        ]
        return "<quote.reply>\n" + "".join(line + "\n" for line in lines) + "</quote.reply>"

    def answer_read(self, command: str) -> bytes:
        words = shlex.split(command)
        assert words[:2] == ["EXP:READ?", "-encoding=base64"], command
        name = words[2].removeprefix(self.folder + "/")
        if name in self.vanished or name not in self.files:
            raise CommandError({"error": "IOError", "args": {"message": "No such file or directory"}})
        return b"<quote>\n" + base64.encodebytes(self.files[name]) + b"</quote>"

    def answer_zip(self, command: str) -> bytes:
        words = shlex.split(command)
        assert words[:2] == ["EXP:ZIPREAD?", self.folder], command
        named = set(words[2:])
        if self.zip_error is not None:
            raise self.zip_error
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as archive:
            for name, data in self.files.items():
                if not named or name in named:
                    archive.writestr(name, data)
        return b"<quote>\n" + base64.encodebytes(output.getvalue()) + b"</quote>"


@pytest.fixture
def instrument():
    fake = _FakeInstrument(FILES)
    machine = Machine("instrument", automatic=False)
    machine._connection = fake
    return machine, fake


def test_in_folder_does_not_match_a_longer_name():
    assert in_folder("apldbio/sds/images/a.tiff", "apldbio/sds/images")
    assert in_folder("apldbio/sds/images/a.tiff", "apldbio/sds/images/")
    assert in_folder("apldbio/sds/images", "apldbio/sds/images")
    assert not in_folder("apldbio/sds/imagesx/a.tiff", "apldbio/sds/images")


def test_whole_directory_read_is_one_zipread_with_the_archive_timeout(instrument):
    machine, fake = instrument
    archive = machine.read_dir_as_zip("run", leaf="EXP")
    assert sorted(archive.namelist()) == sorted(FILES)
    assert fake.commands == ['EXP:ZIPREAD? "run"']
    assert fake.timeouts == [qslib.machine.ZIPREAD_TIMEOUT]


def test_read_dir_files_reads_every_file_or_leaves_out_images(instrument):
    machine, _fake = instrument
    assert machine.read_dir_files("run", leaf="EXP") == FILES
    without_images = machine.read_dir_files("run", leaf="EXP", include_images=False)
    assert without_images == {name: data for name, data in FILES.items() if name not in IMAGES}


def test_read_dir_files_leaves_out_a_file_deleted_before_it_is_read(instrument):
    machine, fake = instrument
    fake.vanished = {next(iter(IMAGES))}
    assert set(machine.read_dir_files("run", leaf="EXP")) == set(FILES) - fake.vanished


def test_read_dir_files_of_a_missing_folder_is_file_not_found(instrument):
    machine, _fake = instrument
    with pytest.raises(FileNotFoundError):
        machine.read_dir_files("absent", leaf="EXP")


def test_read_dir_files_of_a_folder_with_spaces_in_its_name(instrument):
    machine, fake = instrument
    fake.folder = "a run"
    assert machine.read_dir_files("a run", leaf="EXP") == FILES
    assert machine.read_dir_files('"a run"', leaf="EXP") == FILES


def _missing_error(path: str) -> CommandError:
    message = "No such file or directory"
    return CommandError({"error": "IOError", "args": {"message": message, "filename": path}})


def test_read_dir_as_zip_of_a_missing_folder_is_file_not_found(instrument, monkeypatch):
    machine, fake = instrument
    fake.zip_error = _missing_error(ROOT)

    def no_match(_command):
        raise CommandError({"error": "NoMatch", "args": {"location": "run"}})

    monkeypatch.setattr(fake, "answer_text", no_match)
    with pytest.raises(FileNotFoundError):
        machine.read_dir_as_zip("run", leaf="EXP")


def _unread_experiment(monkeypatch) -> Experiment:
    exp = Experiment(_create_xml=False)
    monkeypatch.setattr(exp, "_update_from_files", lambda: None)
    return exp


def test_zip_download_without_images_names_only_the_other_files(instrument, monkeypatch):
    machine, fake = instrument
    exp = _unread_experiment(monkeypatch)
    tmp_path = exp._dir_base
    _download_run_folder(machine, "run", exp, method="zip", include_images=False)
    zipreads = [command for command in fake.commands if command.startswith("EXP:ZIPREAD?")]
    assert len(zipreads) == 1
    assert sorted(shlex.split(zipreads[0])[2:]) == sorted(set(FILES) - IMAGES)
    assert not [command for command in fake.commands if command.startswith("EXP:READ?")]
    assert (tmp_path / "apldbio/sds/messages.log").read_bytes() == b"log"
    assert not (tmp_path / "apldbio/sds/images").exists()


def test_zip_download_of_a_folder_without_images_reads_it_whole(monkeypatch):
    fake = _FakeInstrument({name: data for name, data in FILES.items() if name not in IMAGES})
    machine = Machine("instrument", automatic=False)
    machine._connection = fake
    exp = _unread_experiment(monkeypatch)
    _download_run_folder(machine, "run", exp, method="zip", include_images=False)
    assert [command for command in fake.commands if not command.startswith("EXP:LIST?")] == ['EXP:ZIPREAD? "run"']
    listed = [shlex.split(command)[-1] for command in fake.commands if command.startswith("EXP:LIST?")]
    assert listed == ["run/apldbio/sds/images"]
    assert (exp._dir_base / "apldbio/sds/messages.log").read_bytes() == b"log"


def test_zip_download_with_a_very_long_name_list_copies_files_instead(instrument, monkeypatch):
    machine, fake = instrument
    monkeypatch.setattr("qslib.experiment.ZIPREAD_MAX_NAMES", 2)
    exp = _unread_experiment(monkeypatch)
    copies = []
    monkeypatch.setattr(exp, "_copy_run_folder", lambda m, run, **kwargs: copies.append((m, run, kwargs)))
    _download_run_folder(machine, "run", exp, method="zip", include_images=False)
    assert not [command for command in fake.commands if command.startswith("EXP:ZIPREAD?")]
    assert copies == [(machine, "run", {"include_images": False})]


def test_read_dir_as_zip_with_no_names_reads_nothing(instrument):
    machine, fake = instrument
    assert machine.read_dir_as_zip("run", leaf="EXP", files=[]).namelist() == []
    assert fake.commands == []


@pytest.mark.parametrize("filename", [f"{ROOT}/apldbio/sds/images/a.tiff", f"{ROOT}/apldbio/run"])
def test_read_dir_as_zip_keeps_the_error_for_a_missing_file_in_the_folder(instrument, filename):
    machine, fake = instrument
    fake.zip_error = _missing_error(filename)
    with pytest.raises(CommandError, match="No such file"):
        machine.read_dir_as_zip("run", leaf="EXP")


def test_read_files_sends_each_group_before_collecting_its_replies(instrument, monkeypatch):
    machine, fake = instrument
    monkeypatch.setattr(qslib.machine, "READ_GROUP_SIZE", 2)
    paths = [f"run/{name}" for name in FILES]
    contents = machine.read_files(paths, leaf="EXP")
    assert contents == {f"run/{name}": data for name, data in FILES.items()}
    assert fake.events == ["send", "send", "reply", "reply", "send", "send", "reply", "reply", "send", "reply"]


def test_read_files_raises_other_errors(instrument, monkeypatch):
    machine, fake = instrument

    def denied(_command):
        raise CommandError({"error": "InsufficientAccess", "args": {}})

    monkeypatch.setattr(fake, "answer_read", denied)
    with pytest.raises(CommandError):
        machine.read_files(["run/apldbio/sds/messages.log"], leaf="EXP")


def test_run_command_to_bytes_uses_the_timeout_variant_only_when_asked(instrument):
    machine, fake = instrument
    machine.run_command_to_bytes("EXP:ZIPREAD? run")
    machine.run_command_to_bytes("EXP:ZIPREAD? run", timeout=5.0)
    assert fake.timeouts == [None, 5.0]


def _archive_body() -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        for name, data in FILES.items():
            archive.writestr(name, data)
    return output.getvalue()


def test_download_dir_leaves_out_excluded_files_even_if_the_server_sends_them(tmp_path: Path):
    with _archive_server(Reply(200, _archive_body(), {"Content-Type": "application/zip"})) as scripted:
        client = ServerClient(scripted.host, port=scripted.port)
        count = client.download_dir(ROOT, tmp_path / "run", exclude=["apldbio/sds/images"])
        assert scripted.paths() == ["/api/v1/archives/experiments/run?exclude=apldbio%2Fsds%2Fimages"]
    assert count == len(FILES) - len(IMAGES)
    assert not (tmp_path / "run" / "apldbio" / "sds" / "images").exists()


def test_download_dir_reports_an_archive_cut_short_as_a_server_error(tmp_path: Path):
    body = _archive_body()
    with _archive_server(Reply(200, body, {"Content-Type": "application/zip"}, cut=len(body) // 2)) as scripted:
        client = ServerClient(scripted.host, port=scripted.port)
        with pytest.raises(ServerError, match="could not download"):
            client.download_dir(ROOT, tmp_path / "run")
    assert not (tmp_path / "run").exists()


class _RunningMachine(Machine):
    def __init__(self):
        super().__init__("instrument", automatic=False)
        self.calls: list[tuple] = []

    @property
    def current_run_name(self):
        return "run"

    def get_running_protocol(self):
        raise ValueError("not needed")

    def ensured_connection(self, *_args, **_kwargs):
        return nullcontext(self)

    def read_dir_files(self, path, leaf="FILE", **kwargs):
        self.calls.append(("read_dir_files", path, leaf, kwargs))
        with zipfile.ZipFile(MID_RUN) as archive:
            return {name: archive.read(name) for name in archive.namelist() if not name.endswith("/")}

    def read_dir_as_zip(self, path, leaf="FILE", **kwargs):
        self.calls.append(("read_dir_as_zip", path, leaf, kwargs))
        return zipfile.ZipFile(MID_RUN)

    def _dir_file_names(self, path, leaf, *, include_images):
        with zipfile.ZipFile(MID_RUN) as archive:
            names = [name for name in archive.namelist() if not name.endswith("/")]
        return {f"{path}/{name}": name for name in names if include_images or "/images/" not in name}


def test_from_running_can_use_one_zip_read():
    machine = _RunningMachine()
    exp = Experiment.from_running(machine, method="zip", include_images=True)
    assert machine.calls == [("read_dir_as_zip", "run", "EXP", {"files": None})]
    assert exp.runtitle_safe


@pytest.mark.parametrize(("method", "call"), [(None, "read_dir_as_zip"), ("files", "copy_run_folder")])
@pytest.mark.parametrize("include_images", [None, True])
def test_from_uncollected_reads_a_zip_by_default(method, call, include_images, monkeypatch):
    machine = _RunningMachine()

    def copy_run_folder(exp, m, run, *, include_images):
        m.calls.append(("copy_run_folder", run, include_images))
        with zipfile.ZipFile(MID_RUN) as archive:
            archive.extractall(exp._dir_base)
        exp._update_from_files()

    monkeypatch.setattr(Experiment, "_copy_run_folder", copy_run_folder)
    kwargs = {} if method is None else {"method": method}
    if include_images is not None:
        kwargs["include_images"] = include_images
    exp = Experiment.from_uncollected(machine, "run", **kwargs)
    assert len(machine.calls) == 1
    assert machine.calls[0][0] == call
    assert exp.runtitle_safe


class _StartingMachine(Machine):
    """Records the commands `Experiment.run` sends, with ``folders`` (name to attributes)
    listed in experiments:, in the firmware's ``LIST? -verbose`` format."""

    def __init__(self, folders: dict[str, str]):
        super().__init__("instrument", automatic=False)
        self.folders = folders
        self.commands: list[str] = []

    def ensured_connection(self, *_args, **_kwargs):
        return nullcontext(self)

    def at_access(self, *_args, **_kwargs):
        return nullcontext(self)

    def run_status(self):
        return SimpleNamespace(state="Idle", name="-")

    def run_command(self, command, **_kwargs):
        self.commands.append(str(command))
        if str(command).startswith("EXP:LIST? -verbose"):
            lines = [
                f'"{name}" -type=folder -size=4096 -mtime=1.5 -atime=1.5 -ctime=1.5 {attributes}'.rstrip()
                for name, attributes in self.folders.items()
            ]
            return "<quote.reply>\n" + "".join(line + "\n" for line in lines) + "</quote.reply>"
        if str(command).startswith("FILE:LIST?"):
            return "<quote.reply>\n</quote.reply>"
        return ""

    @property
    def power(self):
        return True

    @power.setter
    def power(self, value):
        pass

    def drawer_close(self, *_args, **_kwargs):
        pass

    def run_command_bytes(self, command):
        return b""

    def define_protocol(self, protocol):
        pass

    def run_command_to_ack(self, command):
        self.commands.append(str(command))


def _starting_experiment(name: str) -> Experiment:
    return Experiment(name, Protocol([Stage.hold_for(50, 60, 1)], name="prot"), PlateSetup({"s": "A1"}))


def _removed(machine: _StartingMachine) -> list[str]:
    return [command for command in machine.commands if "REMove" in command or command.upper().startswith("EXP:DEL")]


REMOVE_RUN = "EXP:REMove -recursive -ignoreMissing <quote>run</quote>"


@pytest.mark.parametrize("overwrite", [True, "incomplete"])
@pytest.mark.parametrize(
    "attributes",
    [
        "-state=Running -collected=False -run=-",
        "-state=Terminated -collected=False -run=-",
        "-state=Failed -collected=False -run=-",
        "-state=Created -collected=False -run=-",
        "-collected=True -state=Completed -run=-",
        "",
    ],
)
def test_run_overwrite_removes_a_folder_that_is_not_a_completed_uncollected_run(overwrite, attributes):
    machine = _StartingMachine({"xrun": "", "run": attributes})
    _starting_experiment("run").run(machine, overwrite=overwrite)
    assert _removed(machine) == [REMOVE_RUN]


def test_incomplete_overwrite_refuses_a_completed_uncollected_run():
    machine = _StartingMachine({"run": "-collected=False -state=Completed -run=-"})
    with pytest.raises(AlreadyExistsUncollectedError, match="overwrite=True"):
        _starting_experiment("run").run(machine, overwrite="incomplete")
    assert _removed(machine) == []
    assert not any(command.startswith("EXP:NEW") for command in machine.commands)


def test_full_overwrite_removes_a_completed_uncollected_run():
    machine = _StartingMachine({"run": "-collected=False -state=Completed -run=-"})
    _starting_experiment("run").run(machine, overwrite=True)
    assert _removed(machine) == [REMOVE_RUN]


def test_run_without_overwrite_refuses_any_existing_folder():
    with pytest.raises(AlreadyExistsWorkingError) as info:
        _starting_experiment("run").run(_StartingMachine({"run": "-state=Terminated -collected=False"}))
    assert type(info.value) is AlreadyExistsWorkingError


def test_run_overwrite_matches_an_asterisk_in_the_run_name_literally():
    machine = _StartingMachine({"run*": "-state=Terminated -collected=False"})
    _starting_experiment("run*").run(machine, overwrite=True)
    assert _removed(machine) == ["EXP:REMove -recursive -ignoreMissing <quote>run[*]</quote>"]


def test_run_is_not_refused_for_a_folder_whose_name_only_contains_the_run_name():
    machine = _StartingMachine({"xrun": "", "run2": "", "run/x": ""})
    _starting_experiment("run").run(machine)
    assert _removed(machine) == []


def test_download_dir_fails_after_the_usual_timeout_when_the_archive_stalls(tmp_path: Path):
    stalled = Reply(
        raw=b"HTTP/1.1 200 OK\r\nContent-Type: application/zip\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nPK\x03\x04\r\n",
        hold=3.0,
    )
    with _archive_server(stalled) as scripted:
        client = ServerClient(scripted.host, port=scripted.port, timeout=0.3)
        started = time.monotonic()
        with pytest.raises(ServerUnavailable, match="300ms"):
            client.download_dir(ROOT, tmp_path / "run")
        assert time.monotonic() - started < 2
    assert not (tmp_path / "run").exists()


def _archive_server(reply: Reply) -> ScriptedServer:
    return ScriptedServer(lambda request: reply if request.path.startswith("/api/v1/archives/") else None)
