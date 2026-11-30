# SPDX-FileCopyrightText: 2024 - 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Contract tests for the optional v1 HTTP client and Python dispatch."""

from __future__ import annotations

import _thread
import hashlib
import json
import io
import math
import os
import shutil
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import zipfile
from contextlib import contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from _image_eds import IMAGE_BYTES as _IMAGE_BYTES
from _scripted_server import CapabilityLinks, RecordingProxy, Reply, ScriptedServer, error_reply, json_reply
from _image_eds import IMAGE_EDS as _TIFF_EDS
from _image_eds import RUN as _TIFF_RUN
from qslib import AccessLevel, Experiment, Machine, Protocol, Stage, Step
from qslib.experiment import (
    AlreadyExistsCompleteError,
    AlreadyExistsUncollectedError,
    AlreadyExistsWorkingError,
    MachineBusyError,
    MachineInErrorError,
    NotRunningError,
    SyncIncompleteError,
)
from qslib._machine_server import _file_location
from qslib.server import ServerClient, ServerError, ServerOutcomeUnknown, ServerUnavailable


def _server_binary() -> Path:
    """Locate the binary, including under ``CARGO_TARGET_DIR``."""
    override = os.environ.get("QSLIB_SERVER_BINARY")
    if override:
        return Path(override)
    target_dir = os.environ.get("CARGO_TARGET_DIR")
    if target_dir:
        candidate = Path(target_dir) / "debug" / "qslib-server"
        if candidate.exists():
            return candidate
    return Path(__file__).parent.parent / "target" / "debug" / "qslib-server"


BINARY = _server_binary()


def test_server_client_repr_omits_token():
    assert "server-secret" not in repr(ServerClient("instrument", token="server-secret"))


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class _MutationResponse:
    def __init__(self, body: bytes = b"", error: BaseException | None = None):
        self.body = body
        self.error = error
        self.headers: dict[str, str] = {}

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def read(self) -> bytes:
        if self.error is not None:
            raise self.error
        return self.body


def _zip_bytes(entries: list[tuple[str, bytes]]) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        for name, data in entries:
            archive.writestr(name, data)
    return output.getvalue()


class _ScpiHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        self.wfile.write(b"READy -session=1 -product=Test -version=1 -build=1 -capabilities=Index\n")
        self.wfile.flush()
        for raw in self.rfile:
            line = raw.decode().strip()
            first, separator, rest = line.partition(" ")
            identifier = first if first.isdigit() else None
            command = rest if identifier and separator else line
            if command == "ACC?":
                body = "-stealth=False -exclusive=False Observer"
            elif command.startswith("TBC:ControlZones?"):
                body = "6"
            elif command.startswith("POW?"):
                body = "ON"
            elif command.startswith("BLOCK?"):
                body = "ON 60"
            elif command.startswith("LED:STATus?"):
                body = "green on"
            elif command.startswith("RET ${RunTitle"):
                body = "- -1 -1 -1 -1 -1 -1 Idle"
            elif command.startswith("REMainingTime?"):
                body = "-"
            elif command == "ERRor?":
                body = "0"
            elif command == "LOGG:READ? Error":
                body = (
                    "<quote>\nError 1791905210.5 -severity=Warning -subsystem=TBC -id=0x8012 -text='Board1: warning.'\n"
                    "Error 1791905217.121 -severity=Fatal -subsystem=Optics -id=0x8106 "
                    "-text='The motor driver encountered a fault condition.' -data=0x00,0x00,0x00,0x02\n</quote>"
                )
            elif command.startswith("RET $(DRAWER?)"):
                body = (
                    'Closed Down off "25 25 25 25 25 25" "25 25 25 25 25 25" 30 '
                    '"-Zone1=25 -Zone2=25 -Zone3=25 -Zone4=25 -Zone5=25 -Zone6=25" '
                    '"-Zone1=False -Zone2=False -Zone3=False -Zone4=False -Zone5=False -Zone6=False" 31'
                )
            else:
                body = ""
            prefix = f"OK {identifier}" if identifier else "OK"
            self.wfile.write(f"{prefix}{' ' if body else ''}{body}\n".encode())
            self.wfile.flush()
            if command.startswith("QUIT"):
                return


@pytest.fixture
def server(tmp_path: Path):
    if not BINARY.exists():
        message = f"server binary not built ({BINARY})"
        # CI requires the binary so HTTP integration tests cannot be skipped.
        if os.environ.get("QSLIB_REQUIRE_SERVER_BINARY") == "1":
            pytest.fail(message)
        pytest.skip(message)
    for context in (
        "experiments",
        "runs",
        "logs",
        "templates",
        "calibrations",
        "public_run_complete",
        "private_run_complete",
    ):
        (tmp_path / context).mkdir()
    scpi = socketserver.ThreadingTCPServer(("127.0.0.1", 0), _ScpiHandler)
    scpi.daemon_threads = True
    thread = threading.Thread(target=scpi.serve_forever, daemon=True)
    thread.start()
    port = _free_port()
    token = "python-test-administrator"
    auth_config = tmp_path / "auth.toml"
    auth_config.write_text(
        "[[tokens]]\n"
        'name = "python-tests"\n'
        f'sha256 = "{hashlib.sha256(token.encode()).hexdigest()}"\n'
        'role = "administrator"\n'
    )
    # Preserve output for startup failures.
    log = tempfile.TemporaryFile()
    process = subprocess.Popen(
        [
            str(BINARY),
            "--listen",
            f"127.0.0.1:{port}",
            "--scpi-target",
            f"127.0.0.1:{scpi.server_address[1]}",
            "--file-root",
            str(tmp_path),
            "--auth-config",
            str(auth_config),
            "--max-access",
            "Administrator",
            "--allow-file-writes",
            "--allow-controls",
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    def server_output() -> str:
        log.flush()
        log.seek(0)
        return log.read().decode(errors="replace")

    client = ServerClient("127.0.0.1", port=port, token=token, timeout=2)
    deadline = time.monotonic() + 20
    try:
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"qslib-server exited with {process.returncode}\n{server_output()}")
            try:
                if client.health().get("ready"):
                    break
            except ServerError:
                pass
            time.sleep(0.02)
        else:
            raise TimeoutError(f"qslib-server actor did not become ready\n{server_output()}")
        yield client, tmp_path
    finally:
        process.terminate()
        process.wait(timeout=5)
        log.close()
        scpi.shutdown()
        scpi.server_close()


def test_health_capabilities_and_status(server):
    client, _root = server
    health = client.health()
    assert health["ready"] is True
    assert health["current_access"]["level"] == "observer"
    capabilities = client.capabilities()
    assert capabilities["api_version"] == "v1"
    assert capabilities["sse"] is True
    assert capabilities["sse_cursor_format"] == "epoch-sequence"
    assert capabilities["raw_scpi"] is False
    status = client.instrument_status()
    assert status["zone_count"] == 6
    assert status["run"]["state"] == "Idle"
    assert status["run"]["remaining_time_s"] is None
    assert status["error_count"] == 0
    assert status["fatal_errors"] == []


def test_machine_errors_over_http(server, monkeypatch):
    client, _root = server
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    monkeypatch.setattr(machine, "_direct_connection", lambda: pytest.fail("unexpected direct SCPI"))
    warning, fatal = machine.errors()
    assert not warning.fatal and warning.text == "Board1: warning."
    assert fatal.fatal
    assert fatal.subsystem == "Optics" and fatal.id == "0x8106"
    assert fatal.timestamp == 1791905217.121
    assert str(fatal) == "Fatal Optics 0x8106: The motor driver encountered a fault condition."
    assert [e.line for e in machine.errors(limit=1)] == [fatal.line]
    assert len(machine.errors(limit=None)) == 2
    with pytest.raises(ValueError):
        machine.errors(limit=0)


def _scripted_client(scripted: ScriptedServer, **kwargs) -> ServerClient:
    return ServerClient(scripted.host, port=scripted.port, **kwargs)


def _event_reply(body: bytes) -> Reply:
    return Reply(200, body, {"Content-Type": "text/event-stream"})


def test_sse_events_preserve_opaque_cursor():
    def handler(request):
        if request.path == "/api/v1/events":
            return _event_reply(
                b'id: 4db8d4e9-87a7-4ce7-8f5f-f6718c3887e1:42\nevent: run\ndata: {"message":"Starting"}\n\n'
            )
        return None

    with ScriptedServer(handler) as scripted:
        events = _scripted_client(scripted).events("epoch:7")
        event = next(events)
        assert event == {
            "id": "4db8d4e9-87a7-4ce7-8f5f-f6718c3887e1:42",
            "event": "run",
            "data": {"message": "Starting"},
        }
        assert scripted.requests[-1].headers["last-event-id"] == "epoch:7"
        next(events)
        assert scripted.requests[-1].headers["last-event-id"] == "4db8d4e9-87a7-4ce7-8f5f-f6718c3887e1:42"


def test_sse_events_surface_permanent_http_errors():
    def handler(request):
        if request.path == "/api/v1/events":
            return error_reply(401, "unauthorized", "invalid token")
        return None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerError, match="invalid token") as error:
            next(_scripted_client(scripted).events())
    assert error.value.status == 401
    assert error.value.code == "unauthorized"


def test_sse_events_retry_retryable_server_errors():
    attempts = 0

    def handler(request):
        nonlocal attempts
        if request.path != "/api/v1/events":
            return None
        attempts += 1
        if attempts == 1:
            return error_reply(503, "unavailable", "temporarily unavailable", retryable=True)
        return _event_reply(b'id: epoch:1\nevent: run\ndata: {"state":"running"}\n\n')

    with ScriptedServer(handler) as scripted:
        event = next(_scripted_client(scripted).events())
    assert attempts == 2
    assert event == {"id": "epoch:1", "event": "run", "data": {"state": "running"}}


def test_sse_events_reconnect_after_clean_eof():
    bodies = iter([b"", b'id: epoch:2\nevent: run\ndata: {"state":"completed"}\n\n'])

    def handler(request):
        if request.path == "/api/v1/events":
            return _event_reply(next(bodies))
        return None

    with ScriptedServer(handler) as scripted:
        started = time.monotonic()
        event = next(_scripted_client(scripted).events())
        assert time.monotonic() - started >= 0.25
        assert event["id"] == "epoch:2"
        assert len(scripted.paths()) == 2


def test_sse_events_reject_oversized_blocks():
    def handler(request):
        if request.path == "/api/v1/events":
            return _event_reply(b"data: " + (b"x" * (1 << 20)) + b"\n\n")
        return None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerError, match="1 MiB limit") as error:
            next(_scripted_client(scripted).events())
    assert error.value.status == 502
    assert error.value.code == "invalid_sse"


def test_sse_events_reject_malformed_json():
    def handler(request):
        if request.path == "/api/v1/events":
            return _event_reply(b"data: {\n\n")
        return None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerError, match="invalid JSON") as error:
            next(_scripted_client(scripted).events())
    assert error.value.status == 502
    assert error.value.code == "invalid_sse"


def test_auto_selects_a_live_server(server, monkeypatch):
    client, _root = server

    def unexpected_scpi(_machine):
        pytest.fail("auto selected direct SCPI despite a live server")

    monkeypatch.setattr(Machine, "_direct_connection", unexpected_scpi)
    machine = Machine(client.host, backend="auto", server_port=client.port, server_token=client.token)
    assert machine.backend == "qslib"
    assert machine.get_zone_count() == 6


def test_machine_get_running_protocol_no_run_server(server):
    client, _root = server
    machine = Machine(client.host, server_port=client.port, server_token=client.token, backend="qslib")

    with pytest.raises(ValueError, match="Nothing is currently running"):
        machine.get_running_protocol()


def test_named_file_resources_and_range(server, tmp_path: Path):
    client, root = server
    data = b"0123456789" * 100
    (root / "logs" / "messages.log").write_bytes(data)
    assert client.get_file("messages.log", context="logs") == data
    assert client.get_file("messages.log", context="logs", range_start=995) == data[995:]

    client.put_file("nested/value.bin", b"value", context="experiments")
    assert (root / "experiments" / "nested" / "value.bin").read_bytes() == b"value"
    (root / "experiments" / "nested" / ".attributes").write_text("[.]\nstate = Completed\n")
    entries = client.list_context_dir("experiments", "")
    assert entries[0]["path"] == "nested"
    assert entries[0]["type"] == "folder"
    recursive = client.list_context_dir("experiments", "", recursive=True)
    assert recursive[0]["path"] == "nested/value.bin"

    destination = tmp_path / "download"
    assert client.download_dir("/data/vendor/IS/experiments/nested", destination) == 2
    assert (destination / "value.bin").read_bytes() == b"value"
    assert (destination / ".attributes").read_text() == "[.]\nstate = Completed\n"

    with pytest.raises(FileNotFoundError):
        client.get_file("missing.bin", context="logs")
    with pytest.raises(FileNotFoundError):
        client.list_context_dir("logs", "missing")
    with pytest.raises(FileNotFoundError):
        client.download_dir("/data/vendor/IS/logs/missing", tmp_path / "missing")


def test_archive_exclude_leaves_out_running_experiment_images(server, tmp_path: Path):
    client, root = server
    run = root / "experiments" / "running"
    for name in ("apldbio/sds/messages.log", "apldbio/sds/images/S01_C001.tiff"):
        (run / name).parent.mkdir(parents=True, exist_ok=True)
        (run / name).write_bytes(b"data")

    destination = tmp_path / "download"
    count = client.download_dir("/data/vendor/IS/experiments/running", destination, exclude=["apldbio/sds/images"])
    assert count == 1
    assert (destination / "apldbio" / "sds" / "messages.log").read_bytes() == b"data"
    assert not (destination / "apldbio" / "sds" / "images").exists()


def test_machine_reads_a_folder_over_http_from_one_archive(server, monkeypatch):
    client, root = server
    run = root / "experiments" / "many run"
    expected = {}
    for index in range(150):
        name = f"apldbio/sds/f{index:03}.txt"
        (run / name).parent.mkdir(parents=True, exist_ok=True)
        (run / name).write_bytes(name.encode())
        expected[name] = name.encode()
    (run / "apldbio" / "sds" / "images").mkdir()
    (run / "apldbio" / "sds" / "images" / "S01_C001.tiff").write_bytes(b"image")
    (run / ".attributes").write_text("[.]\nstate = Completed\n")
    (run / ".hidden").mkdir()
    (run / ".hidden" / "inside.txt").write_bytes(b"hidden")
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    monkeypatch.setattr(machine, "_direct_connection", lambda: pytest.fail("unexpected direct SCPI"))
    monkeypatch.setattr(machine, "read_files", lambda *args, **kwargs: pytest.fail("read file by file"))

    assert machine.read_dir_files("many run", leaf="EXP", include_images=False) == expected
    with_images = machine.read_dir_files("many run", leaf="EXP")
    assert with_images == {**expected, "apldbio/sds/images/S01_C001.tiff": b"image"}
    with pytest.raises(FileNotFoundError, match="absent"):
        machine.read_dir_files("absent", leaf="EXP")


def test_machine_reads_a_folder_file_by_file_while_archives_are_busy(server, monkeypatch):
    client, root = server
    run = root / "experiments" / "busy"
    run.mkdir()
    (run / "a.txt").write_bytes(b"a")
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)

    def busy(*args, **kwargs):
        raise ServerError("too many archive downloads are active", status=503, code="archive_busy")

    monkeypatch.setattr(ServerClient, "read_context_dir", busy)
    assert machine.read_dir_files("busy", leaf="EXP") == {"a.txt": b"a"}


def test_machine_reads_listed_files_over_http_from_one_archive(server, monkeypatch):
    client, root = server
    run = root / "experiments" / "listed run"
    names = [f"apldbio/sds/f{index:03}.txt" for index in range(150)]
    for name in names:
        (run / name).parent.mkdir(parents=True, exist_ok=True)
        (run / name).write_bytes(name.encode())
    (run / ".attributes").write_text("[.]\nstate = Completed\n")
    (root / "public_run_complete" / "done.txt").write_bytes(b"done")
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    monkeypatch.setattr(machine, "_direct_connection", lambda: pytest.fail("unexpected direct SCPI"))
    monkeypatch.setattr(ServerClient, "get_file", lambda *args, **kwargs: pytest.fail("read file by file"))
    requests = []
    read_context_files = ServerClient.read_context_files

    def counted(self, context, paths):
        requests.append(context)
        return read_context_files(self, context, paths)

    monkeypatch.setattr(ServerClient, "read_context_files", counted)
    paths = [
        *(f"experiments:listed run/{name}" for name in names),
        "experiments:listed run/.attributes",
        "experiments:listed run//apldbio/./sds/f000.txt",
        "experiments:listed run/missing.txt",
        "experiments:listed run/apldbio",
        "public_run_complete:done.txt",
    ]
    failures: dict[str, Exception] = {}

    files = machine.read_files(paths, failures=failures)

    assert failures == {}
    assert sorted(requests) == ["experiments", "public_run_complete"]
    assert files == {
        **{f"experiments:listed run/{name}": name.encode() for name in names},
        "experiments:listed run/.attributes": b"[.]\nstate = Completed\n",
        "experiments:listed run//apldbio/./sds/f000.txt": b"apldbio/sds/f000.txt",
        "public_run_complete:done.txt": b"done",
    }
    assert list(files) == [path for path in paths if path in files]


@pytest.mark.skipif(os.name == "nt", reason="symlinks")
def test_machine_reads_listed_files_one_by_one_when_the_archive_is_refused(server, tmp_path: Path):
    client, root = server
    run = root / "experiments" / "refused"
    run.mkdir()
    (run / "a.txt").write_bytes(b"a")
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"outside")
    (run / "escape.txt").symlink_to(outside)
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    failures: dict[str, Exception] = {}

    paths = ["experiments:refused/a.txt", "experiments:refused/escape.txt", "experiments:refused/missing.txt"]

    files = machine.read_files(paths, failures=failures)

    assert files == {"experiments:refused/a.txt": b"a"}
    assert list(failures) == ["experiments:refused/escape.txt"]
    assert isinstance(failures["experiments:refused/escape.txt"], ServerError)
    assert failures["experiments:refused/escape.txt"].status == 403


def test_machine_reads_listed_files_one_by_one_without_file_archives(server, monkeypatch):
    client, root = server
    (root / "experiments" / "old").mkdir()
    (root / "experiments" / "old" / "a.txt").write_bytes(b"a")
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    has_link = ServerClient.has_link
    monkeypatch.setattr(ServerClient, "has_link", lambda self, rel: rel != "archive-files" and has_link(self, rel))
    monkeypatch.setattr(ServerClient, "read_context_files", lambda *args: pytest.fail("used file archives"))

    assert machine.read_files(["experiments:old/a.txt", "experiments:old/b.txt"]) == {"experiments:old/a.txt": b"a"}


@pytest.mark.parametrize("refusal", ["busy", "lost"])
def test_machine_keeps_the_archives_read_when_another_context_fails(server, monkeypatch, refusal):
    client, root = server
    (root / "experiments" / "a.txt").write_bytes(b"a")
    (root / "public_run_complete" / "b.txt").write_bytes(b"b")
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    read_context_files = ServerClient.read_context_files
    error = (
        ServerError("busy", status=503, code="archive_busy")
        if refusal == "busy"
        else ServerError("connection lost", code="unreachable")
    )

    def refusing(self, context, paths):
        if context == "public_run_complete":
            raise error
        return read_context_files(self, context, paths)

    reads = []
    get_file = ServerClient.get_file

    def counted(self, path, *args, **kwargs):
        reads.append(path)
        return get_file(self, path, *args, **kwargs)

    monkeypatch.setattr(ServerClient, "read_context_files", refusing)
    monkeypatch.setattr(ServerClient, "get_file", counted)
    failures: dict[str, Exception] = {}
    paths = ["public_run_complete:b.txt", "experiments:a.txt"]

    files = machine.read_files(paths, failures=failures)

    if refusal == "busy":
        assert files == {"public_run_complete:b.txt": b"b", "experiments:a.txt": b"a"}
        assert list(files) == paths
        assert reads == ["b.txt"]
        assert failures == {}
    else:
        assert files == {"experiments:a.txt": b"a"}
        assert reads == []
        assert failures == {"public_run_complete:b.txt": error}


@pytest.mark.parametrize(
    ("status", "code"), [(413, "archive_too_large"), (422, "unsupported_archive_path"), (403, "forbidden")]
)
def test_machine_reads_a_folder_file_by_file_when_its_archive_is_refused(server, monkeypatch, status, code):
    client, root = server
    run = root / "experiments" / "refused folder"
    run.mkdir()
    (run / "a.txt").write_bytes(b"a")
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)

    def refused(*args, **kwargs):
        raise ServerError("refused", status=status, code=code)

    monkeypatch.setattr(ServerClient, "read_context_dir", refused)
    assert machine.read_dir_files("refused folder", leaf="EXP") == {"a.txt": b"a"}


def test_machine_records_a_failed_file_archive_for_every_path(server, monkeypatch):
    client, _root = server
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    error = ServerError("connection lost", code="unreachable")

    def lost(*args, **kwargs):
        raise error

    monkeypatch.setattr(ServerClient, "read_context_files", lost)
    monkeypatch.setattr(ServerClient, "get_file", lambda *args, **kwargs: pytest.fail("read file by file"))
    failures: dict[str, Exception] = {}

    assert machine.read_files(["experiments:a", "experiments:b"], failures=failures) == {}
    assert failures == {"experiments:a": error, "experiments:b": error}
    with pytest.raises(ServerError, match="connection lost"):
        machine.read_files(["experiments:a"])


@pytest.mark.parametrize(
    ("locator", "expected"),
    [
        ("experiments:run/apldbio/sds", ("experiments", "run/apldbio/sds")),
        ("experiments:run;apldbio\\sds", ("experiments", "run/apldbio/sds")),
        ("experiments:run/./apldbio", ("experiments", "run/apldbio")),
        ("experiments:run/old/../apldbio", ("experiments", "run/apldbio")),
        ("logs:a/b/../../messages.log", ("logs", "messages.log")),
    ],
)
def test_scpi_locator_matches_instrumentserver_path_rules(locator, expected):
    assert _file_location(locator) == expected


@pytest.mark.parametrize("locator", ["experiments:../run", "experiments:run/../../other"])
def test_scpi_locator_rejects_context_escape(locator):
    with pytest.raises(ValueError, match="escapes its SCPI context"):
        _file_location(locator)


def test_archive_download_replaces_destination_and_preserves_dotfiles(tmp_path: Path):
    body = _zip_bytes(
        [
            (".attributes", b"[.]\nstate = Completed\n"),
            (".hidden/result.xml", b"<result/>"),
            ("apldbio/sds/experiment.xml", b"<experiment/>"),
            ("literal;semicolon.txt", b"semicolon"),
        ]
    )
    destination = tmp_path / "run"
    destination.mkdir()
    (destination / "stale.txt").write_text("old snapshot")

    with _archive_server(body) as scripted:
        client = _scripted_client(scripted)
        assert client.download_dir("/data/vendor/IS/experiments/old/../demo", destination) == 4
        assert scripted.paths() == ["/api/v1/archives/experiments/demo"]
    assert not (destination / "stale.txt").exists()
    assert (destination / ".attributes").read_bytes() == b"[.]\nstate = Completed\n"
    assert (destination / ".hidden" / "result.xml").read_bytes() == b"<result/>"
    assert (destination / "literal;semicolon.txt").read_bytes() == b"semicolon"


@pytest.mark.parametrize(
    "unsafe_name",
    [
        "../escape",
        "nested/../../escape",
        "/absolute",
        "\\absolute",
        pytest.param(
            "nested\\escape",
            marks=pytest.mark.skipif(
                os.sep == "\\", reason="zipfile on Windows reads backslashes in member names as '/'"
            ),
        ),
        "C:/absolute",
    ],
)
def test_archive_download_rejects_unsafe_members_transactionally(tmp_path: Path, unsafe_name: str):
    body = _zip_bytes([("valid.txt", b"new"), (unsafe_name, b"escape")])
    destination = tmp_path / "run"
    destination.mkdir()
    (destination / "original.txt").write_text("original")

    with _archive_server(body) as scripted:
        with pytest.raises(ServerError, match="unsafe archive member"):
            _scripted_client(scripted).download_dir("/data/vendor/IS/experiments/demo", destination)

    assert [path.name for path in destination.iterdir()] == ["original.txt"]
    assert (destination / "original.txt").read_text() == "original"
    assert not (tmp_path / "escape").exists()


def test_unversioned_routes_are_gone(server):
    client, _root = server
    request = urllib.request.Request(f"{client.base_url}/file/old", headers={"Authorization": f"Bearer {client.token}"})
    with pytest.raises(urllib.error.HTTPError) as error:
        urllib.request.urlopen(request, timeout=5)  # noqa: S310
    assert error.value.code == 404


def test_resolve_honors_advertised_links():
    entry = {
        "api_version": "v1",
        "_links": {
            "qs:instrument-status": {"href": "/decoy/status"},
            "qs:run": {"href": "/decoy/runs/{name}", "templated": True},
            "qs:current-run": {"href": "http://elsewhere:1/steal"},
            "qs:current-protocol": {"href": "/decoy/protocol{#fragment}", "templated": True},
            "qs:run-preflight": {
                "href": "/decoy/preflight{?experiment,overwrite}",
                "templated": True,
            },
        },
        "_templates": {"start-run": {"method": "POST", "target": "/api/v1/runs"}},
    }

    def handler(request):
        return json_reply({}) if request.path != "/api/v1" else None

    with ScriptedServer(handler, entry=entry) as scripted:
        client = _scripted_client(scripted)
        client.instrument_status()
        client.run("demo run")
        client.preflight_run("demo run", overwrite=True)
        # A foreign-origin link must not receive the bearer token.
        with pytest.raises(ServerError, match="cannot use the current-run link"):
            client.current_run()
        # An unsupported template operator makes the link unusable.
        with pytest.raises(ServerError, match="cannot use the current-protocol link"):
            client.get_running_protocol()
        with pytest.raises(ServerError, match='does not provide the "experiments" resource') as missing:
            client.list_experiments()
        assert missing.value.code == "unsupported_resource"
        assert scripted.paths() == [
            "/decoy/status",
            "/decoy/runs/demo%20run",
            "/decoy/preflight?experiment=demo%20run&overwrite=true",
        ]
        assert client.has_link("instrument-status") is True
        assert client.has_link("missing") is False
        assert client.allows("start-run") is True
        assert client.allows("put-file") is False
        assert client.allows("put-file", group="start-run") is True
        assert [request.target for request in scripted.requests].count("/api/v1") == 1


def test_submitted_operations_carry_their_poll_target():
    records = iter(
        [
            {"id": "op", "state": "queued", "_links": {"self": {"href": "/decoy/operations/op"}}},
            {"id": "op", "state": "queued", "_links": {"self": {"href": "http://elsewhere:1/op"}}},
        ]
    )

    def handler(request):
        if request.method == "POST" and request.path == "/api/v1/runs":
            return json_reply(next(records), 202, {"Location": "/location/op"})
        if request.path in ("/decoy/operations/op", "/api/v1/operations/bare-id"):
            return json_reply({"id": "op", "state": "succeeded"})
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted)
        accepted = client.start_run("run", '"etag"', idempotency_key="key")
        assert accepted["_qslib_poll_path"] == "/decoy/operations/op"
        located = client.start_run("run", '"etag"', idempotency_key="key")
        assert located["_qslib_poll_path"] == "/location/op"

        assert client.wait_operation(accepted, timeout=1)["state"] == "succeeded"
        assert scripted.paths("GET")[-1] == "/decoy/operations/op"
        assert client.wait_operation("bare-id", timeout=1)["state"] == "succeeded"
        assert scripted.paths("GET")[-1] == "/api/v1/operations/bare-id"


def test_dead_server_and_negative_capability_cache(monkeypatch):
    client = ServerClient("127.0.0.1", port=_free_port(), timeout=0.1)
    with pytest.raises(ServerError):
        client.capabilities()
    with pytest.raises(ServerError, match="negatively cached"):
        client.capabilities()
    assert client.available() is False


def test_machine_connect_timeout_applies_only_to_the_transport_probe():
    delays = {"/api/v1/capabilities": 0.0, "/api/v1/instrument/drawer": 1.0}

    def handler(request):
        time.sleep(delays.get(request.path, 0.0))
        if request.path == "/api/v1/capabilities":
            return json_reply({"api_version": "v1", "resources": ["instrument"], "controls": True})
        if request.path == "/api/v1/instrument/drawer":
            return json_reply({})
        return None

    with ScriptedServer(handler) as scripted:
        machine = Machine(scripted.host, server_port=scripted.port, server_connect_timeout=0.5, backend="qslib")
        machine._direct_connection = lambda: (_ for _ in ()).throw(AssertionError("opened direct SCPI"))
        machine.drawer_close(lower_cover=True, check=False)
        assert "/api/v1/instrument/drawer" in scripted.paths("PUT")

        delays["/api/v1/capabilities"] = 1.0
        slow = Machine(scripted.host, server_port=scripted.port, server_connect_timeout=0.3, backend="qslib")
        with pytest.raises(ServerUnavailable):
            slow.server.capabilities()


def test_capabilities_do_not_negative_cache_auth_failures():
    def handler(request):
        if request.path == "/api/v1/capabilities":
            return error_reply(401, "unauthorized", "invalid token")
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted, token="bad-token")
        for _ in range(2):
            with pytest.raises(ServerError, match="invalid token") as error:
                client.capabilities()
            assert error.value.status == 401
            assert error.value.code == "unauthorized"
        assert scripted.paths() == ["/api/v1/capabilities", "/api/v1/capabilities"]
        assert scripted.requests[0].headers["authorization"] == "Bearer bad-token"


@pytest.mark.parametrize("status", [401, 403])
def test_machine_capability_auth_failure_never_falls_back_to_scpi(monkeypatch, status):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            raise ServerError("server credentials rejected", status=status)

    machine = Machine("instrument", server_port=7500, server_token="wrong-token", backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("auth failure must not open direct SCPI")),
    )

    with pytest.raises(ServerError, match="server credentials rejected") as error:
        machine.drawer_open()
    assert error.value.status == status


@pytest.mark.parametrize(
    ("resources", "controls", "method", "message"),
    [
        ([], True, "machine_status", "does not provide"),
        (["instrument"], False, "drawer_open", "controls are disabled"),
        (["files"], False, "write_file", "file writes are disabled"),
    ],
)
def test_reachable_server_policy_never_falls_back_to_scpi(monkeypatch, resources, controls, method, message):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {
                "api_version": "v1",
                "resources": resources,
                "controls": controls,
                "file_writes": controls,
            }

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("server policy must not open direct SCPI")),
    )

    with pytest.raises(ServerError, match=message):
        if method == "write_file":
            machine.write_file("logs:value", b"data")
        else:
            getattr(machine, method)()


def test_machine_gating_prefers_entry_templates_over_capability_booleans(monkeypatch):
    drawer_calls: list[str] = []

    class LinkfulServer:
        def capabilities(self):
            return {"api_version": "v2", "resources": [], "controls": False, "file_writes": False}

        def has_link(self, rel):
            return rel == "instrument-status"

        def allows(self, key, *, group=None):
            return key == "set-power"

        def set_drawer(self, position, *, lower_cover, verify):
            drawer_calls.append(position)

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: LinkfulServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("advertised affordances must use the server")),
    )

    machine.drawer_open()
    assert drawer_calls == ["open"]


def test_machine_gating_honors_entry_document_denials(monkeypatch):
    class DenyingServer:
        def __init__(self, *, present: bool):
            self.present = present

        def capabilities(self):
            return {
                "api_version": "v1",
                "resources": ["instrument"],
                "controls": True,
                "file_writes": True,
            }

        def has_link(self, rel):
            return self.present

        def allows(self, key, *, group=None):
            return False

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("server denial must not open direct SCPI")),
    )

    monkeypatch.setattr(type(machine), "server", property(lambda _self: DenyingServer(present=False)))
    with pytest.raises(ServerError, match="does not provide"):
        machine.machine_status()

    monkeypatch.setattr(type(machine), "server", property(lambda _self: DenyingServer(present=True)))
    with pytest.raises(ServerError, match="controls are disabled"):
        machine.drawer_open()


def test_malformed_server_response_never_falls_back_to_scpi(monkeypatch):
    def handler(request):
        return Reply(502, b"invalid entry document")

    with ScriptedServer(handler) as scripted:
        machine = Machine(scripted.host, server_port=scripted.port, backend="qslib")
        monkeypatch.setattr(
            machine,
            "_direct_connection",
            lambda: (_ for _ in ()).throw(AssertionError("responding server must not open direct SCPI")),
        )
        for _ in range(2):
            with pytest.raises(ServerError, match="invalid entry document") as error:
                machine.machine_status()
            assert not isinstance(error.value, ServerUnavailable)
        assert [request.target for request in scripted.requests] == ["/api/v1", "/api/v1"]


def test_directory_listing_rejects_missing_or_invalid_entries():
    bodies = iter([{"files": []}, {"entries": {}}])

    def handler(request):
        if request.path.startswith("/api/v1/directories/"):
            return json_reply(next(bodies))
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted)
        for _ in range(2):
            with pytest.raises(ServerError, match="omitted its entries list"):
                client.list_context_dir("runs")


def test_mutation_transport_failure_is_outcome_unknown():
    def handler(request):
        if request.method == "PUT":
            return Reply(raw=b"")
        return None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerOutcomeUnknown) as error:
            _scripted_client(scripted).set_power(True)
    assert error.value.state_query == "/api/v1/instrument/status"


@pytest.mark.parametrize(
    "reply",
    [
        Reply(200, b'{"applied": true}', cut=4),
        Reply(200, b"not json"),
        Reply(200, b"[]"),
    ],
    ids=["truncated", "invalid", "non-object"],
)
def test_json_mutation_response_failure_is_outcome_unknown(reply):
    def handler(request):
        return reply if request.method == "PUT" else None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerOutcomeUnknown) as error:
            _scripted_client(scripted).set_power(True)
    assert error.value.state_query == "/api/v1/instrument/status"


def test_operation_key_survives_post_accept_disconnect_and_can_be_reused():
    replies = iter([Reply(raw=b""), json_reply({"id": "operation"}, 202)])
    keys = []

    def handler(request):
        if request.method == "POST":
            keys.append(request.headers["idempotency-key"])
            return next(replies)
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted)
        with pytest.raises(ServerOutcomeUnknown) as unknown:
            client.start_run("run", '"etag"')
        key = unknown.value.idempotency_key
        assert key
        assert client.start_run("run", '"etag"', idempotency_key=key) == {"id": "operation"}
    assert keys == [key, key]


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"<html>bad gateway</html>",
        b'{"error":{"code":"internal","message":"failed"}}',
    ],
    ids=["empty", "malformed", "missing-outcome"],
)
def test_operation_http_error_without_terminal_outcome_is_unknown(body):
    def handler(request):
        return Reply(502, body) if request.method == "POST" else None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerOutcomeUnknown) as unknown:
            _scripted_client(scripted).start_run("run", '"etag"', idempotency_key="caller-key")

    assert unknown.value.status == 502
    assert unknown.value.state_query == "/api/v1/runs/current"
    assert unknown.value.idempotency_key == "caller-key"


@pytest.mark.parametrize(
    "submit",
    [
        lambda client: client.start_run("run", '"etag"', idempotency_key="caller-key"),
        lambda client: client.run_action("run", "pause", idempotency_key="caller-key"),
        lambda client: client.restart_instrument(idempotency_key="caller-key"),
    ],
    ids=["start-run", "run-action", "restart"],
)
def test_operation_methods_accept_caller_idempotency_key(submit):
    def handler(request):
        return json_reply({"id": "operation"}, 202) if request.method == "POST" else None

    with ScriptedServer(handler) as scripted:
        submit(_scripted_client(scripted))
        assert scripted.requests[-1].headers["idempotency-key"] == "caller-key"


def test_operation_response_without_id_retains_key():
    def handler(request):
        return json_reply({}, 202) if request.method == "POST" else None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerOutcomeUnknown, match="omitted its id") as unknown:
            _scripted_client(scripted).start_run("run", '"etag"', idempotency_key="caller-key")

    assert unknown.value.state_query == "/api/v1/runs/current"
    assert unknown.value.idempotency_key == "caller-key"


@pytest.mark.parametrize(
    "reply",
    [Reply(200, b"OK ON", cut=2), Reply(200, b"\xff")],
    ids=["truncated", "invalid-utf8"],
)
def test_scpi_response_failure_is_outcome_unknown(reply):
    def handler(request):
        return reply if request.method == "POST" else None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerOutcomeUnknown) as error:
            _scripted_client(scripted).scpi("POW?")
    assert error.value.state_query == "/api/v1/instrument/status"


@pytest.mark.parametrize("delete", ["experiment", "staged-package"])
def test_delete_response_failure_is_outcome_unknown(delete):
    def handler(request):
        return Reply(raw=b"") if request.method == "DELETE" else None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted)
        with pytest.raises(ServerOutcomeUnknown) as error:
            if delete == "experiment":
                client.delete_experiment("active")
            else:
                client.delete_staged_package("active", '"etag"')
    assert error.value.state_query == "/api/v1/experiments/active"


def test_connection_refusal_is_known_not_submitted():
    port = _free_port()
    client = ServerClient("127.0.0.1", port=port, timeout=5)
    with pytest.raises(ServerUnavailable) as error:
        client.set_power(True)
    assert error.value.outcome == "not_started"


def test_read_transport_failures_are_server_unavailable():
    def handler(request):
        return Reply(raw=b"") if request.path == "/health" else None

    for client in (ServerClient("127.0.0.1", port=_free_port(), timeout=0.5), None):
        with ScriptedServer(handler) as scripted:
            client = client or _scripted_client(scripted)
            with pytest.raises(ServerUnavailable) as error:
                client.health()
        assert error.value.outcome == "not_started"
        assert error.value.retryable is True


def test_malformed_http_response_is_not_classified_as_unavailable():
    def handler(request):
        return Reply(raw=b"SPAM 200 NOT HTTP\r\n\r\n") if request.path == "/health" else None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerError, match="invalid HTTP response") as error:
            _scripted_client(scripted).health()
    assert not isinstance(error.value, ServerUnavailable)


def test_empty_reply_is_unavailable_not_malformed():
    # A proxy may accept TCP and close when its HTTP backend is absent.
    def handler(request):
        return Reply(raw=b"") if request.path == "/health" else None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerUnavailable) as error:
            _scripted_client(scripted).health()
    assert error.value.outcome == "not_started"
    assert error.value.retryable is True


def test_status_from_server_json():
    from qslib._machine_server import machine_status_from_server, run_status_from_server

    run = run_status_from_server(
        {
            "name": "active run",
            "stage": 3,
            "stage_name": "POSTRun",
            "num_stages": 2,
            "cycle": 1,
            "num_cycles": 40,
            "step": 2,
            "point": 0,
            "state": "Paused",
            "remaining_time_s": 60,
        }
    )
    assert (run.name, run.stage, run.stage_name, run.num_stages) == ("active run", 3, "POSTRun", 2)
    assert (run.cycle, run.num_cycles, run.step, run.point, run.state) == (1, 40, 2, 0, "Paused")

    empty = run_status_from_server({})
    assert (empty.name, empty.stage, empty.stage_name, empty.point, empty.state) == ("-", -1, "-1", -1, "Unknown")

    status = machine_status_from_server(
        {
            "drawer": "Closed",
            "cover": "Down",
            "lamp_status": "off",
            "sample_temperatures_c": [25.5, None, 26.0],
            "block_temperatures_c": [25.0, 25.25],
            "cover_temperature_c": None,
            "target_temperatures_c": {"Zone1": 60.0, "Cover": 105.0},
            "target_controlled": {"Zone1": True, "Cover": False},
            "led_temperature_c": 31.5,
        }
    )
    assert (status.drawer, status.cover, status.lamp_status) == ("Closed", "Down", "off")
    assert len(status.sample_temperatures) == 3
    assert status.sample_temperatures[0] == 25.5
    assert math.isnan(status.sample_temperatures[1])
    assert status.sample_temperatures[2] == 26.0
    assert status.block_temperatures == [25.0, 25.25]
    assert math.isnan(status.cover_temperature)
    assert status.target_temperatures == {"Zone1": 60.0, "Cover": 105.0}
    assert status.target_controlled == {"Zone1": True, "Cover": False}
    assert status.led_temperature == 31.5


def test_server_nan_temperatures_keep_their_zones():
    status = {
        "observed_at": "2026-01-01T00:00:00Z",
        "power_enabled": True,
        "block": {"enabled": True, "target_c": None},
        "zone_count": 3,
        "drawer": "Closed",
        "cover": "Down",
        "lamp_status": "Off",
        "sample_temperatures_c": [25.0, None, 26.0],
        "block_temperatures_c": [None, 25.5, 25.5],
        "cover_temperature_c": None,
        "target_temperatures_c": {"Zone1": 25.0},
        "target_controlled": {"Zone1": True},
        "led_temperature_c": None,
        "indicator": {"color": None, "mode": "off"},
        "run": {
            "name": "-",
            "stage": -1,
            "stage_name": "-",
            "num_stages": -1,
            "cycle": -1,
            "num_cycles": -1,
            "step": -1,
            "point": -1,
            "state": "Idle",
        },
    }

    def handler(request):
        if request.path == "/api/v1/instrument/status":
            return json_reply(status)
        return None

    with ScriptedServer(handler) as scripted:
        machine = Machine(scripted.host, server_port=scripted.port, backend="qslib")
        result = machine.machine_status()
        enabled, target = machine.block
    temperatures = result.sample_temperatures
    assert len(temperatures) == 3
    assert (temperatures[0], temperatures[2]) == (25.0, 26.0)
    assert math.isnan(temperatures[1])
    assert math.isnan(result.block_temperatures[0])
    assert result.block_temperatures[1:] == [25.5, 25.5]
    assert math.isnan(result.cover_temperature)
    assert math.isnan(result.led_temperature)
    assert enabled is True and math.isnan(target)


def test_machine_server_status_opens_no_scpi(monkeypatch):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["instrument"], "controls": True}

        def instrument_status(self):
            return {
                "drawer": "Closed",
                "cover": "Down",
                "lamp_status": "off",
                "sample_temperatures_c": [25.0] * 6,
                "block_temperatures_c": [25.0] * 6,
                "cover_temperature_c": 30.0,
                "target_temperatures_c": {"Zone1": 25.0},
                "target_controlled": {"Zone1": False},
                "led_temperature_c": 31.0,
                "zone_count": 6,
                "indicator": {"color": "green", "mode": "on"},
                "block": {"enabled": True, "target_c": 60.0},
            }

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("server success must not open SCPI")),
    )
    assert machine.machine_status().drawer == "Closed"
    assert machine.get_zone_count() == 6


def test_machine_get_running_protocol_idle_uses_server_without_opening_scpi(monkeypatch):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["runs"], "controls": True}

        def current_run(self):
            return {"name": "-", "state": "idle"}

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("idle server result must not open SCPI")),
    )

    with pytest.raises(ValueError, match="Nothing is currently running"):
        machine.get_running_protocol()


def test_machine_get_running_protocol_uses_server_scpi_not_display_xml(monkeypatch):
    scpi = """PROT -volume=35 -runmode=standard exact_protocol <multiline.protocol>
        STAGE 1 STAGE_1 <multiline.stage>
            STEP 1 <multiline.step>
                RAMP 25
                HOLD 60
            </multiline.step>
        </multiline.stage>
    </multiline.protocol>"""

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["runs"], "controls": True}

        def current_run(self):
            return {"name": "active_run", "state": "running"}

        def get_running_protocol(self):
            return {"name": "exact_protocol", "scpi": scpi}

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("server protocol success must not open SCPI")),
    )

    protocol = machine.get_running_protocol()

    assert protocol.name == "exact_protocol"
    assert protocol.volume == 35
    assert len(protocol.stages) == 1


def test_experiment_action_uses_server_without_opening_scpi(monkeypatch):
    actions: list[tuple[str, str]] = []

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["runs"], "controls": True}

        def current_run(self):
            return {
                "name": "server-run",
                "stage": 1,
                "stage_name": "1",
                "num_stages": 1,
                "cycle": 1,
                "num_cycles": 1,
                "step": 1,
                "point": 1,
                "state": "running",
            }

        def run_action(self, name, action):
            actions.append((name, action))
            return {"id": "operation"}

        def wait_operation(self, operation, timeout=120.0):
            assert operation["id"] == "operation"
            return {"state": "succeeded"}

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("server action must not open SCPI")),
    )
    Experiment("server-run").pause_now(machine)
    assert actions == [("server-run", "pause")]


def test_server_dispatch_binds_required_keyword_arguments(monkeypatch):
    calls = []

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {
                "api_version": "v1",
                "resources": ["files", "runs"],
                "controls": True,
                "file_writes": True,
            }

        def run_action(self, name, action):
            calls.append(("action", name, action))
            return {"id": "compile"}

        def wait_operation(self, operation, timeout=120.0):
            calls.append(("wait", operation["id"], timeout))
            return {"state": "succeeded"}

        def get_file(self, path, *, context):
            calls.append(("read", context, path))
            return b"value"

        def put_file(self, path, data, *, context):
            calls.append(("write", context, path, data))

        def list_context_dir(self, context, path, *, pattern="*", recursive=False):
            calls.append(("list", context, path, pattern, recursive))
            return [{"path": "entry", "type": "file"}]

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("keyword dispatch must not open SCPI")),
    )

    machine.compile_eds(run_name="run")
    assert machine.read_file(path="logs:value") == b"value"
    machine.write_file(path="logs:value", data=b"written")
    assert machine.list_files(path="logs:") == ["logs:entry"]

    assert calls == [
        ("action", "run", "compile"),
        ("wait", "compile", 610.0),
        ("read", "logs", "value"),
        ("write", "logs", "value", b"written"),
        ("list", "logs", "", "*", False),
    ]


def test_scpi_never_probes_http_even_with_server_port(monkeypatch):
    machine = Machine("instrument", server_port=7500)
    monkeypatch.setattr(
        ServerClient,
        "capabilities",
        lambda _self: (_ for _ in ()).throw(AssertionError("unexpected HTTP probe")),
    )
    marker = RuntimeError("direct path selected")
    monkeypatch.setattr(machine, "_direct_connection", lambda: (_ for _ in ()).throw(marker))
    with pytest.raises(RuntimeError, match="direct path selected"):
        machine.machine_status()


@pytest.mark.parametrize("remote_path", ['/data/x";reboot', "/data/it's-bad", "/data/with space"])
def test_ensure_server_rejects_unsafe_exec_values(remote_path):
    machine = Machine("127.0.0.1", server_port=_free_port())
    with pytest.raises(ValueError, match="unsafe"):
        machine.ensure_server(
            binary=b"stub",
            listen="1.2.3.4:7500",
            remote_path=remote_path,
        )


@pytest.mark.parametrize("remote_path", ["qslib-server", "/data/../data/qslib-server"])
def test_ensure_server_requires_a_normalized_absolute_path(remote_path):
    machine = Machine("127.0.0.1", server_port=_free_port())
    with pytest.raises(ValueError, match="normalized absolute path"):
        machine.ensure_server(binary=b"stub", listen="1.2.3.4:7500", remote_path=remote_path)


def test_ensure_server_rejects_unsafe_extra_arguments_and_listen_address():
    machine = Machine("127.0.0.1", server_port=_free_port())
    with pytest.raises(ValueError, match="unsafe"):
        machine.ensure_server(binary=b"stub", listen="1.2.3.4:7500", extra_args=("$(reboot)",))
    with pytest.raises(ValueError, match="listen"):
        machine.ensure_server(binary=b"stub", listen="instrument;reboot")


class _FakeDeployment:
    """Stands in for the Rust ServerDeployment and records its use."""

    created: list[dict] = []
    deployed: list[tuple] = []
    error: BaseException | None = None
    result = True

    def __init__(self, **kwargs):
        type(self).created.append(kwargs)

    def deploy(self, connection, binary, server_host, server_port):
        type(self).deployed.append((connection, binary, server_host, server_port))
        if type(self).error is not None:
            raise type(self).error
        return type(self).result


@pytest.fixture
def fake_deployment(monkeypatch):
    class Fake(_FakeDeployment):
        created = []
        deployed = []

    monkeypatch.setattr("qslib._server_deployment.ServerDeployment", Fake)
    return Fake


def _unavailable_then_ready_server(monkeypatch, machine):
    class FakeServer(CapabilityLinks):
        cleared = 0

        def health(self):
            raise ServerUnavailable("not running")

        def clear_capability_cache(self):
            FakeServer.cleared += 1

    fake = FakeServer()
    connection = object()
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(machine, "ensured_connection", lambda *_args, **_kwargs: nullcontext(machine))
    monkeypatch.setattr(type(machine), "connection", property(lambda _self: connection))
    return fake, connection


@pytest.mark.parametrize("status", [401, 403, 404, 503])
def test_ensure_server_does_not_redeploy_over_http_response(monkeypatch, fake_deployment, status):
    class FakeServer(CapabilityLinks):
        def health(self):
            raise ServerError("existing server rejected health request", status=status)

    machine = Machine("instrument", server_port=7500, server_token="wrong-token")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    commands: list[str] = []
    monkeypatch.setattr(machine, "run_command", commands.append)

    with pytest.raises(ServerError, match="existing server rejected") as error:
        machine.ensure_server(binary=b"replacement", listen="169.254.1.2:7500")
    assert error.value.status == status
    assert fake_deployment.deployed == []
    assert commands == []


def test_ensure_server_does_not_redeploy_after_malformed_health_response(monkeypatch, fake_deployment):
    class FakeServer(CapabilityLinks):
        def health(self):
            raise ServerError("qslib-server returned invalid JSON for /health")

    machine = Machine("instrument", server_port=7500)
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))

    with pytest.raises(ServerError, match="invalid JSON"):
        machine.ensure_server(binary=b"replacement", listen="169.254.1.2:7500")
    assert fake_deployment.deployed == []


def test_ensure_server_waits_for_existing_server_to_be_ready(monkeypatch, fake_deployment):
    health_responses = iter([{"ready": False}, {"ready": True}])

    class FakeServer(CapabilityLinks):
        def health(self):
            return next(health_responses)

    machine = Machine("instrument", server_port=7500)
    fake = FakeServer()
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr("qslib._server_deployment.time.sleep", lambda _seconds: None)

    assert machine.ensure_server(binary=b"replacement", listen="169.254.1.2:7500") is fake
    assert fake_deployment.deployed == []


@pytest.mark.parametrize("health", [{"ready": False}, {}])
def test_ensure_server_refuses_to_redeploy_over_unready_server(monkeypatch, fake_deployment, health):
    class FakeServer(CapabilityLinks):
        def health(self):
            return health

    ticks = iter([0.0, 0.0, 1.0])
    machine = Machine("instrument", server_port=7500)
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr("qslib._server_deployment.time.monotonic", lambda: next(ticks))
    monkeypatch.setattr("qslib._server_deployment.time.sleep", lambda _seconds: None)

    with pytest.raises(ServerError, match="refusing to redeploy"):
        machine.ensure_server(binary=b"replacement", listen="169.254.1.2:7500", timeout=0.5)
    assert fake_deployment.deployed == []


def test_ensure_server_tokenless_defaults_to_read_only_observer(monkeypatch, fake_deployment):
    machine = Machine("instrument", server_port=7600)
    fake, connection = _unavailable_then_ready_server(monkeypatch, machine)

    assert machine.ensure_server(binary=b"server", listen="169.254.1.2:7500", timeout=2.5) is fake
    assert fake_deployment.created == [
        {
            "remote_path": "/data/qslib-server",
            "file_root": "/data/vendor/IS",
            "listen": "169.254.1.2:7500",
            "token": None,
            "token_name": "qslib-bootstrap",
            "unauthenticated_observer": False,
            "extra_args": [],
            "lock_owner": "qslib instrument",
            "start_timeout": 2.5,
            "scpi_password": None,
        }
    ]
    assert fake_deployment.deployed == [(connection, b"server", "instrument", 7600)]
    assert fake.cleared == 1


def test_ensure_server_token_settings_reach_the_deployment(monkeypatch, fake_deployment, tmp_path):
    binary = tmp_path / "qslib-server"
    binary.write_bytes(b"from file")
    machine = Machine("instrument", password="instrument-pass", server_token="a-high-entropy-bootstrap-token")
    _fake, _connection = _unavailable_then_ready_server(monkeypatch, machine)

    machine.ensure_server(
        binary=str(binary),
        listen="0.0.0.0:7500",
        unauthenticated_role="observer",
        extra_args=("--enable-raw-scpi",),
    )
    created = fake_deployment.created[0]
    assert created["token"] == "a-high-entropy-bootstrap-token"
    assert created["unauthenticated_observer"] is True
    assert created["extra_args"] == ["--enable-raw-scpi"]
    assert created["scpi_password"] == "instrument-pass"
    assert fake_deployment.deployed[0][1:] == (b"from file", "instrument", 7500)


def test_ensure_server_rejects_elevated_unauthenticated_role(monkeypatch, fake_deployment):
    machine = Machine("instrument", server_port=7500)
    _unavailable_then_ready_server(monkeypatch, machine)

    with pytest.raises(ValueError, match="observer or None"):
        machine.ensure_server(
            binary=b"server",
            listen="169.254.1.2:7500",
            unauthenticated_role="administrator",
        )
    assert fake_deployment.created == []


@pytest.mark.parametrize(
    ("code", "details", "match", "retryable", "outcome"),
    [
        (
            "deployment_locked",
            {"lock": "/data/qslib-server.qslib-deploy.lock", "owner": "qs-monitor qpcr-example active 1"},
            "another deployment may be active",
            True,
            "not_started",
        ),
        ("deployment_rollback_failed", {"lock": "/data/qslib-server.qslib-deploy.lock"}, "failed", False, "unknown"),
        ("deployment_cleanup_failed", {"lock": "/l", "deployed": True}, "failed", False, "applied"),
        ("deployment_cleanup_failed", {"lock": "/l", "deployed": False}, "failed", False, "unknown"),
        ("deployment_failed", {}, "failed", False, None),
    ],
)
def test_ensure_server_reports_deployment_failures_as_server_errors(
    monkeypatch, fake_deployment, code, details, match, retryable, outcome
):
    from qslib._qslib import ServerDeploymentError

    machine = Machine("instrument", server_port=7500)
    _unavailable_then_ready_server(monkeypatch, machine)
    fake_deployment.error = ServerDeploymentError(code, "it failed", details)

    with pytest.raises(ServerError, match=match) as error:
        machine.ensure_server(binary=b"server", listen="169.254.1.2:7500")

    assert error.value.code == code
    assert error.value.retryable is retryable
    assert error.value.outcome == outcome
    assert isinstance(error.value.__cause__, ServerDeploymentError)
    if code != "deployment_failed":
        assert error.value.details == details


def test_wait_operation_returns_success_and_raises_structured_failures():
    records = {
        "one": iter(
            [{"id": "one", "state": "running"}, {"id": "one", "state": "succeeded", "result": {"key": "123456"}}]
        ),
        "two": iter(
            [
                {
                    "id": "two",
                    "state": "failed",
                    "error": {
                        "status": 409,
                        "code": "working_exists",
                        "message": "already there",
                        "retryable": False,
                        "outcome": "not_started",
                        "details": {"name": "run"},
                    },
                }
            ]
        ),
        "three": iter(
            [
                {
                    "id": "three",
                    "state": "unknown",
                    "error": {"code": "deadline_exceeded", "message": "uncertain", "outcome": "unknown"},
                }
            ]
        ),
    }

    def handler(request):
        name = request.path.rsplit("/", 1)[-1]
        if request.path.startswith("/api/v1/operations/") and name in records:
            return json_reply(next(records[name]))
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted)
        assert client.wait_operation("one", timeout=1)["result"]["key"] == "123456"

        with pytest.raises(ServerError) as failed:
            client.wait_operation("two")
        assert not isinstance(failed.value, ServerOutcomeUnknown)
        assert str(failed.value) == "already there"
        assert failed.value.status == 409
        assert failed.value.code == "working_exists"
        assert failed.value.outcome == "not_started"
        assert failed.value.details == {"name": "run"}

        with pytest.raises(ServerOutcomeUnknown) as unknown:
            client.wait_operation("three")
        assert unknown.value.state_query.endswith("/three")
        assert unknown.value.code == "deadline_exceeded"


def test_wait_operation_retries_transient_poll_failure():
    replies = [
        error_reply(503, "unavailable", "temporarily unavailable", retryable=True),
        json_reply({"id": "transient", "state": "running"}),
        json_reply({"id": "transient", "state": "succeeded", "result": {"value": 1}}),
    ]

    def handler(request):
        if request.path == "/api/v1/operations/transient":
            return replies.pop(0)
        return None

    with ScriptedServer(handler) as scripted:
        started = time.monotonic()
        assert _scripted_client(scripted).wait_operation("transient", timeout=2)["state"] == "succeeded"
        assert time.monotonic() - started >= 0.5
        assert len(scripted.paths()) == 3


@pytest.mark.parametrize("value, expected", [(True, True), (False, False), ("ON", True), ("off", False)])
def test_power_normalization_matches_direct_and_server(monkeypatch, value, expected):
    server_values: list[bool] = []

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["instrument"], "controls": True}

        def set_power(self, enabled):
            server_values.append(enabled)

    server_machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(server_machine), "server", property(lambda _self: FakeServer()))
    server_machine.power = value
    assert server_values == [expected]

    commands: list[str] = []
    direct = Machine("instrument")
    monkeypatch.setattr(direct, "ensured_connection", lambda *_args, **_kwargs: nullcontext(direct))
    monkeypatch.setattr(direct, "run_command", commands.append)
    direct.power = value
    assert commands == [f"POW {'on' if expected else 'off'}"]


@pytest.mark.parametrize("value", [None, 0, 1, "yes", "true", "", object()])
def test_invalid_power_values_fail_before_either_backend(monkeypatch, value):
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(
        "qslib._machine_server.server_for",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("backend must not be selected")),
    )
    with pytest.raises(ValueError, match="Power value"):
        machine.power = value


def test_server_machine_enforces_local_access_cap(monkeypatch):
    calls: list[str] = []

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["instrument"], "controls": True}

        def instrument_status(self):
            calls.append("read")
            return {"power_enabled": True}

        def set_power(self, _enabled):
            calls.append("write")

    fake = FakeServer()
    observer = Machine("instrument", server_port=7500, max_access_level=AccessLevel.Guest, backend="qslib")
    monkeypatch.setattr(type(observer), "server", property(lambda _self: fake))
    with pytest.raises(ValueError, match="above maximum"):
        _ = observer.power

    controller = Machine("instrument", server_port=7500, max_access_level=AccessLevel.Observer, backend="qslib")
    with pytest.raises(ValueError, match="above maximum"):
        controller.power = True
    assert calls == []


def test_server_status_preserves_raw_scpi_state(monkeypatch):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["runs"], "controls": True}

        def current_run(self):
            return {
                "name": "active",
                "stage": 1,
                "stage_name": "PRERUN",
                "num_stages": 2,
                "cycle": 1,
                "num_cycles": 3,
                "step": 1,
                "point": 2,
                "state": "Running",
            }

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    assert machine.run_status().state == "Running"


def test_file_listing_emulates_folders_metadata_globs_and_shadows(server):
    client, root = server
    experiments = root / "experiments"
    folder = experiments / "run_a"
    nested = folder / "nested"
    nested.mkdir(parents=True)
    visible = nested / "result.xml"
    visible.write_text("result")
    (folder / "top.txt").write_text("top")
    (folder / ".secret").write_text("hidden")
    (folder / ".attributes").write_text("[.]\nstate = Completed\nrun = -\ncollected = False\nowner_note = retained\n")
    empty = experiments / "empty"
    empty.mkdir()
    trap = experiments / "trap"
    trap.mkdir()
    (trap / "escape").symlink_to(root.parent, target_is_directory=True)

    shadow = root / "logs" / "shadow"
    shadow.mkdir()
    (shadow / "shadow.txt").write_text("shadow")
    (experiments / ".shadows").write_text("logs:shadow\n")
    (shadow / ".shadows").write_text("experiments:\n")

    immediate = client.list_context_dir("experiments")
    assert [(entry["path"], entry["type"]) for entry in immediate] == [
        ("empty", "folder"),
        ("run_a", "folder"),
        ("shadow.txt", "file"),
        ("trap", "folder"),
    ]
    run_entry = next(entry for entry in immediate if entry["path"] == "run_a")
    assert run_entry["attributes"] == {
        "collected": False,
        "owner_note": "retained",
        "run": "-",
        "state": "Completed",
    }
    assert run_entry["mtime"] == pytest.approx(folder.stat().st_mtime)
    assert client.list_context_dir("experiments", "empty") == []

    # Non-recursive listing must not inspect the nested symlink.
    (trap / "escape").unlink()
    trap.rmdir()

    recursive = client.list_context_dir("experiments", recursive=True)
    assert [entry["path"] for entry in recursive] == [
        "run_a/nested/result.xml",
        "run_a/top.txt",
        "shadow.txt",
    ]
    globbed = client.list_context_dir("experiments", pattern="run_a/*/*.xml")
    assert [entry["path"] for entry in globbed] == ["run_a/nested/result.xml"]

    machine = Machine(client.host, server_port=client.port, server_token=client.token, backend="qslib")
    verbose = machine.list_files("experiments:run_a", verbose=True)
    assert [entry["path"] for entry in verbose] == ["experiments:run_a/nested", "experiments:run_a/top.txt"]
    top = next(entry for entry in verbose if entry["path"].endswith("top.txt"))
    assert top["mtime"].timestamp() == pytest.approx((folder / "top.txt").stat().st_mtime)


def test_directory_listing_rejects_traversal_and_preserves_missing_directory(server):
    client, _root = server
    request = urllib.request.Request(
        f"{client.base_url}/api/v1/directories/experiments/%2E%2E?pattern=*&recursive=false",
        headers={"Authorization": f"Bearer {client.token}"},
    )
    with pytest.raises(urllib.error.HTTPError) as traversal:
        urllib.request.urlopen(request, timeout=5)  # noqa: S310
    assert traversal.value.code in {403, 404}
    with pytest.raises(FileNotFoundError):
        client.list_context_dir("experiments", "missing")
    with pytest.raises(ServerError) as unknown:
        client.list_context_dir("unsupported")
    assert unknown.value.code == "unknown_context"


def test_failed_reads_and_unknown_writes_never_open_scpi(monkeypatch):
    class FakeServer(CapabilityLinks):
        def __init__(self, write_error):
            self.write_error = write_error

        def capabilities(self):
            return {
                "api_version": "v1",
                "resources": ["files"],
                "controls": True,
                "file_writes": True,
            }

        def get_file(self, _path, *, context):
            raise ServerError("read failed", outcome="not_started")

        def put_file(self, _path, _data, *, context):
            raise self.write_error

    machine = Machine("instrument", server_port=7500, backend="qslib")
    fake = FakeServer(ServerOutcomeUnknown("uncertain", "/state"))
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("SCPI fallback was forbidden")),
    )
    with pytest.raises(ServerError, match="read failed"):
        machine.read_file("logs:value")
    with pytest.raises(ServerOutcomeUnknown):
        machine.write_file("logs:value", b"data")


def test_qslib_surfaces_capability_http_failure(monkeypatch):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            raise ServerError("capability request failed")

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("SCPI fallback was forbidden")),
    )
    with pytest.raises(ServerError, match="capability request failed"):
        machine.read_file("logs:value")


@pytest.mark.parametrize("status", [401, 403])
def test_cached_capabilities_cannot_hide_resource_authorization_failure(monkeypatch, status):
    client = ServerClient("instrument")
    capabilities = {
        "api_version": "v1",
        "resources": ["instrument", "files"],
        "controls": True,
        "file_writes": True,
    }

    def denied(*_args, **_kwargs):
        raise ServerError("credentials were revoked", status=status, code="unauthorized", outcome="not_started")

    monkeypatch.setattr(client, "capabilities", lambda: capabilities)
    monkeypatch.setattr(client, "has_link", lambda _rel: True)
    monkeypatch.setattr(client, "allows", lambda _key, **_kwargs: True)
    monkeypatch.setattr(client, "instrument_status", denied)
    monkeypatch.setattr(client, "put_file", denied)
    machine = Machine("instrument", server_port=7500, backend="qslib")
    machine._server = client
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("authorization failure must not open SCPI")),
    )

    with pytest.raises(ServerError, match="credentials were revoked") as read_error:
        machine.machine_status()
    assert read_error.value.status == status

    # Cached capabilities must not hide a later policy rejection.
    with pytest.raises(ServerError, match="credentials were revoked") as write_error:
        machine.write_file("logs:value", b"data")
    assert write_error.value.status == status


@pytest.mark.parametrize("status", [401, 403])
def test_cached_capabilities_protocol_authorization_failure_never_falls_back(monkeypatch, status):
    client = ServerClient("instrument")
    capabilities = {
        "api_version": "v1",
        "resources": ["runs"],
        "controls": True,
    }
    monkeypatch.setattr(client, "capabilities", lambda: capabilities)
    monkeypatch.setattr(client, "has_link", lambda _rel: True)
    monkeypatch.setattr(client, "current_run", lambda: {"name": "active", "state": "running"})

    def denied():
        raise ServerError("protocol access denied", status=status, code="forbidden")

    monkeypatch.setattr(client, "get_running_protocol", denied)
    machine = Machine("instrument", server_port=7500, backend="qslib")
    machine._server = client
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("authorization failure must not open SCPI")),
    )

    with pytest.raises(ServerError, match="protocol access denied") as error:
        machine.get_running_protocol()
    assert error.value.status == status


@pytest.mark.parametrize("error", [ServerUnavailable("offline"), ServerError("Not Found", status=404)])
def test_auto_selects_scpi_once_when_server_is_absent(monkeypatch, error):
    ports = []

    def probe(client):
        ports.append(client.port)
        raise error

    monkeypatch.setattr(ServerClient, "capabilities", probe)
    machine = Machine("instrument", backend="auto")
    monkeypatch.setattr(machine, "ensured_connection", lambda *_args, **_kwargs: nullcontext(machine))
    monkeypatch.setattr(machine, "run_command", lambda _command: "Closed")

    assert machine.backend == "scpi"
    assert machine.drawer_position == "Closed"
    assert machine.drawer_position == "Closed"
    assert ports == [7500]


@pytest.mark.parametrize("status", [401, 403, 503])
def test_auto_surfaces_http_errors(monkeypatch, status):
    def probe(_client):
        raise ServerError("probe failed", status=status)

    monkeypatch.setattr(ServerClient, "capabilities", probe)
    with pytest.raises(ServerError) as error:
        Machine("instrument", backend="auto")
    assert error.value.status == status


def test_auto_rejects_incompatible_api(monkeypatch):
    monkeypatch.setattr(ServerClient, "capabilities", lambda _client: {"api_version": "v2"})
    with pytest.raises(ServerError, match="Unsupported qslib-server API version"):
        Machine("instrument", backend="auto")


def test_auto_uses_selected_http_backend_through_reconnect_and_failure(monkeypatch):
    probes = []

    def probe(client):
        probes.append((client.port, client._probe_timeout))
        return {"api_version": "v1", "resources": ["instrument"]}

    def offline(_client):
        raise ServerUnavailable("offline")

    monkeypatch.setattr(ServerClient, "capabilities", probe)
    monkeypatch.setattr(ServerClient, "has_link", lambda *_args: True)
    monkeypatch.setattr(ServerClient, "instrument_status", offline)
    machine = Machine("instrument", backend="auto", server_port=8765, server_connect_timeout=2)
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: pytest.fail("HTTP backend must never open direct SCPI"),
    )

    assert machine.backend == "qslib"
    for _ in range(2):
        with machine:
            assert machine.connected
            with pytest.raises(ServerUnavailable, match="offline"):
                _ = machine.drawer_position
            with pytest.raises(NotImplementedError, match="SCPI"):
                machine.run_command("DRAW?")
        assert not machine.connected
    assert set(probes) == {(8765, 2)}


def test_explicit_qslib_uses_default_port_without_a_selection_probe(monkeypatch):
    ports = []

    def probe(client):
        ports.append(client.port)
        raise ServerUnavailable("offline")

    monkeypatch.setattr(ServerClient, "capabilities", probe)
    machine = Machine("instrument", backend="qslib")
    assert ports == []
    with pytest.raises(ServerUnavailable, match="offline"):
        machine.connect()
    assert machine.backend == "qslib"
    assert ports == [7500]


def test_write_failures_never_fall_back_to_scpi(monkeypatch):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {
                "api_version": "v1",
                "resources": ["files"],
                "controls": True,
                "file_writes": True,
            }

        def put_file(self, _path, _data, *, context):
            raise ServerError("not submitted", outcome="not_started")

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("server failures must not open SCPI")),
    )
    submitted: list[bytes] = []
    monkeypatch.setattr(machine, "run_command_bytes", submitted.append)

    with pytest.raises(ServerError, match="not submitted"):
        machine.write_file("logs:value", b"data")
    assert submitted == []


def test_context_with_existing_colon_is_normalized_once(monkeypatch):
    paths: list[tuple[str, str]] = []

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["files"], "controls": True}

        def get_file(self, path, *, context):
            paths.append((context, path))
            return b"value"

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    assert machine.read_file("value", context="public_run_complete:") == b"value"
    assert paths == [("public_run_complete", "value")]


def test_nonverbose_recursive_listing_matches_direct_contract(monkeypatch):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["files"], "controls": True}

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    with pytest.raises(NotImplementedError):
        machine.list_files("experiments:", recursive=True)


def test_restart_operation_is_validated(monkeypatch):
    class FakeServer(CapabilityLinks):
        def __init__(self):
            self.fail_restart = False

        def capabilities(self):
            return {"api_version": "v1", "resources": ["instrument"], "controls": True}

        def restart_instrument(self, force=False):
            return {"id": "restart"}

        def wait_operation(self, operation, timeout=120.0):
            if operation["id"] == "restart":
                raise ServerError("restart failed", code="instrument_rejected", outcome="not_started")
            return {"state": "succeeded", "result": {}}

    fake = FakeServer()
    machine = Machine("instrument", server_port=7500, max_access_level=AccessLevel.Administrator, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("failed records must not fall back")),
    )
    with pytest.raises(ServerError, match="restart failed"):
        machine.restart_system()


def test_compile_completed_conflict_uses_direct_exception(monkeypatch):
    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["runs"], "controls": True}

        def run_action(self, _name, _action):
            return {"id": "compile"}

        def wait_operation(self, _operation, timeout=120.0):
            raise ServerError("exists", code="completed_exists", outcome="not_started")

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    with pytest.raises(AlreadyExistsCompleteError):
        machine.compile_eds("completed")


def test_action_race_translates_not_running(monkeypatch):
    status = {
        "name": "server-run",
        "stage_name": "1",
        "num_stages": 1,
        "cycle": 1,
        "num_cycles": 1,
        "step": 1,
        "point": 1,
        "state": "Running",
    }

    class FakeServer(CapabilityLinks):
        def capabilities(self):
            return {"api_version": "v1", "resources": ["runs"], "controls": True}

        def current_run(self):
            return status

        def run_action(self, _name, _action):
            return {"id": "pause"}

        def wait_operation(self, _operation, timeout=120.0):
            raise ServerError(
                "run disappeared",
                code="not_running",
                outcome="not_started",
                details={"current": {**status, "name": "-", "state": "Idle"}},
            )

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: FakeServer()))
    with pytest.raises(NotRunningError):
        Experiment("server-run").pause_now(machine)


class _ExperimentServer(CapabilityLinks):
    def __init__(self):
        self.preflight_error: ServerError | None = None
        self.stage_error: ServerError | None = None
        self.wait_error: ServerError | None = None
        self.delete_error: ServerError | None = None
        self.deleted: list[tuple[str, str]] = []
        self.staged = 0

    def capabilities(self):
        return {
            "api_version": "v1",
            "resources": ["experiments", "runs"],
            "controls": True,
            "file_writes": True,
        }

    def preflight_run(self, _name, *, overwrite=False):
        if self.preflight_error:
            raise self.preflight_error

    def stage_package(self, _name, _package):
        self.staged += 1
        if self.stage_error:
            raise self.stage_error
        return '"etag"'

    def start_run(self, *_args, **_kwargs):
        return {"id": "operation"}

    def wait_operation(self, _operation, timeout=120.0):
        if self.wait_error:
            raise self.wait_error
        return {"state": "succeeded", "result": {}}

    def delete_staged_package(self, name, etag):
        if self.delete_error:
            raise self.delete_error
        self.deleted.append((name, etag))


@pytest.mark.parametrize(
    ("capabilities", "code"),
    [
        ({"file_writes": False}, "forbidden"),
        ({"resources": ["experiments"]}, "unsupported_resource"),
    ],
)
def test_start_requires_server_staging_and_run_endpoints(monkeypatch, capabilities, code):
    class LimitedServer(_ExperimentServer):
        def capabilities(self):
            return super().capabilities() | capabilities

    fake = LimitedServer()
    machine = Machine("instrument", backend="qslib")
    machine._server = fake
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: pytest.fail("a server policy error must not open SCPI"),
    )
    experiment = Experiment("server-run")

    with pytest.raises(ServerError) as error:
        experiment.run(machine)
    assert error.value.code == code
    assert error.value.outcome == "not_started"
    assert experiment.runstate == "INIT"
    assert fake.staged == 0


def test_missing_http_run_folder_never_uses_scpi(server, monkeypatch):
    client, _root = server
    machine = Machine(client.host, backend="qslib", server_port=client.port, server_token=client.token)
    monkeypatch.setattr(machine, "_direct_connection", lambda: pytest.fail("unexpected direct SCPI"))

    with pytest.raises(ValueError, match="Could not find experiment"):
        Experiment.from_uncollected(machine, "missing-run")


@pytest.mark.parametrize(
    "code, exception",
    [
        ("machine_busy", MachineBusyError),
        ("working_exists", AlreadyExistsWorkingError),
        ("uncollected_exists", AlreadyExistsUncollectedError),
        ("completed_exists", AlreadyExistsCompleteError),
    ],
)
def test_run_preflight_translates_without_staging(monkeypatch, code, exception):
    fake = _ExperimentServer()
    details = {
        "current": {
            "name": "other",
            "stage_name": "1",
            "num_stages": 1,
            "cycle": 1,
            "num_cycles": 1,
            "step": 1,
            "point": 1,
            "state": "Running",
        }
    }
    fake.preflight_error = ServerError("preflight", code=code, outcome="not_started", details=details)
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("known preflight errors must not use SCPI")),
    )
    experiment = Experiment("server_run")
    with pytest.raises(exception):
        experiment.run(machine)
    assert experiment.runstate == "INIT"
    assert fake.staged == 0


def test_run_preflight_machine_error_carries_error_log(monkeypatch):
    fake = _ExperimentServer()
    details = {
        "current": {"name": "-", "stage_name": "-", "state": "Error"},
        "errors": [
            {
                "timestamp": 1791905217.121,
                "severity": "Fatal",
                "subsystem": "Optics",
                "id": "0x8106",
                "text": "The motor driver encountered a fault condition.",
                "data": "0x00,0x00,0x00,0x02",
                "line": "Error 1791905217.121 -severity=Fatal -subsystem=Optics -id=0x8106 "
                "-text='The motor driver encountered a fault condition.' -data=0x00,0x00,0x00,0x02",
            }
        ],
    }
    fake.preflight_error = ServerError("preflight", code="machine_error", outcome="not_started", details=details)
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    experiment = Experiment("server_run")
    with pytest.raises(MachineInErrorError) as raised:
        experiment.run(machine)
    assert not isinstance(raised.value, MachineBusyError)
    assert raised.value.current.state == "Error"
    [entry] = raised.value.errors
    assert entry.fatal and entry.id == "0x8106"
    assert "Fatal Optics 0x8106: The motor driver encountered a fault condition." in str(raised.value)
    assert fake.staged == 0


def test_run_preflight_unavailable_surfaces_the_error(monkeypatch):
    fake = _ExperimentServer()
    fake.preflight_error = ServerUnavailable("server unavailable", retryable=True, outcome="not_started")
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(
        machine,
        "ensured_connection",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("preflight failure must not fall back to SCPI")),
    )

    experiment = Experiment("server_run")
    with pytest.raises(ServerUnavailable, match="server unavailable"):
        experiment.run(machine)
    assert experiment.runstate == "INIT"
    assert fake.staged == 0


def test_run_preflight_queue_full_does_not_fall_back_to_scpi(monkeypatch):
    fake = _ExperimentServer()
    preflight_error = ServerError(
        "run queue is full",
        status=503,
        code="queue_full",
        retryable=True,
        outcome="not_started",
    )
    fake.preflight_error = preflight_error
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("queue rejection must not open SCPI")),
    )

    experiment = Experiment("server_run")
    with pytest.raises(ServerError, match="run queue is full") as error:
        experiment.run(machine)
    assert error.value is preflight_error
    assert experiment.runstate == "INIT"
    assert fake.staged == 0


@pytest.mark.parametrize("status", [401, 403])
def test_run_preflight_authorization_failure_does_not_fall_back_to_scpi(monkeypatch, status):
    fake = _ExperimentServer()
    fake.preflight_error = ServerError(
        "run authorization revoked",
        status=status,
        code="unauthorized",
        outcome="not_started",
    )
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(
        machine,
        "_direct_connection",
        lambda: (_ for _ in ()).throw(AssertionError("authorization failure must not open SCPI")),
    )

    experiment = Experiment("server_run")
    with pytest.raises(ServerError, match="run authorization revoked") as error:
        experiment.run(machine)
    assert error.value.status == status
    assert experiment.runstate == "INIT"
    assert fake.staged == 0


def test_run_known_failure_restores_state_and_discards_stage(monkeypatch):
    fake = _ExperimentServer()
    fake.wait_error = ServerError("conflict", code="working_exists", outcome="not_started")
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    experiment = Experiment("server_run")
    with pytest.raises(AlreadyExistsWorkingError):
        experiment.run(machine)
    assert experiment.runstate == "INIT"
    assert experiment.runstarttime is None
    assert fake.deleted == [("server_run", '"etag"')]


def test_run_unknown_start_keeps_running_state_and_stage(monkeypatch):
    fake = _ExperimentServer()
    fake.wait_error = ServerOutcomeUnknown("uncertain", "/api/v1/operations/operation")
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    experiment = Experiment("server_run")
    with pytest.raises(ServerOutcomeUnknown):
        experiment.run(machine)
    assert experiment.runstate == "RUNNING"
    assert experiment.runstarttime is not None
    assert fake.deleted == []


def test_run_success_discards_staged_package(monkeypatch):
    fake = _ExperimentServer()
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    experiment = Experiment("server_run")
    experiment.run(machine)
    assert experiment.runstate == "RUNNING"
    assert fake.deleted == [("server_run", '"etag"')]


def test_run_success_is_not_masked_by_staging_cleanup_failure(monkeypatch):
    fake = _ExperimentServer()
    fake.delete_error = ServerError("token expired", status=401)
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    experiment = Experiment("server_run")

    experiment.run(machine)

    assert experiment.runstate == "RUNNING"


def test_direct_run_success_is_not_masked_by_access_cleanup(monkeypatch):
    machine = Machine("instrument")
    experiment = Experiment("direct_run")
    started: list[str] = []

    @contextmanager
    def connection(*_args, **_kwargs):
        yield machine

    @contextmanager
    def access(*_args, **_kwargs):
        yield machine
        raise RuntimeError("access cleanup failed")

    monkeypatch.setattr(machine, "ensured_connection", connection)
    monkeypatch.setattr(machine, "at_access", access)
    monkeypatch.setattr(machine, "run_status", lambda: SimpleNamespace(state="IDLE"))
    monkeypatch.setattr(machine, "run_command", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(machine, "list_files", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(type(machine), "power", property(lambda _self: True, lambda _self, _value: None))
    monkeypatch.setattr(machine, "drawer_close", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(machine, "define_protocol", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(machine, "run_command_to_ack", started.append)
    monkeypatch.setattr(experiment, "_populate_folder", lambda _machine: None)

    experiment.run(machine)

    assert started and started[0].startswith("RP ")
    assert experiment.runstate == "RUNNING"


def test_direct_run_failure_restores_local_state(monkeypatch):
    machine = Machine("instrument")
    experiment = Experiment("direct_run")

    @contextmanager
    def connected(*_args, **_kwargs):
        yield machine

    monkeypatch.setattr(machine, "ensured_connection", connected)
    monkeypatch.setattr(machine, "at_access", connected)
    monkeypatch.setattr(machine, "run_status", lambda: SimpleNamespace(state="IDLE"))
    monkeypatch.setattr(machine, "run_command", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(machine, "list_files", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(type(machine), "power", property(lambda _self: True, lambda _self, _value: None))
    monkeypatch.setattr(machine, "drawer_close", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(machine, "define_protocol", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        machine,
        "run_command_to_ack",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(ServerError("run rejected")),
    )
    monkeypatch.setattr(experiment, "_populate_folder", lambda _machine: None)

    with pytest.raises(ServerError, match="run rejected"):
        experiment.run(machine)

    assert experiment.runstate == "INIT"
    assert experiment.runstarttime is None


def test_staging_transport_failure_restores_state_and_raises(monkeypatch):
    fake = _ExperimentServer()
    fake.stage_error = ServerOutcomeUnknown("upload uncertain", "/experiment")
    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr(type(machine), "server", property(lambda _self: fake))
    monkeypatch.setattr(
        machine,
        "ensured_connection",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("staging failure must not fall back to SCPI")),
    )
    experiment = Experiment("server_run")
    with pytest.raises(ServerOutcomeUnknown, match="upload uncertain"):
        experiment.run(machine)
    assert experiment.runstate == "INIT"
    assert experiment.runstarttime is None


@pytest.mark.parametrize("change", ["replace", "from_now"])
def test_failed_protocol_update_does_not_change_local_protocol(monkeypatch, change):
    experiment = Experiment("server_run", protocol=Protocol([Stage([Step(30, 25)])], name="local"))
    original = experiment.protocol
    incoming = Protocol([Stage([Step(45, 30)])], name="caller")

    class FakeServer(CapabilityLinks):
        def put_protocol(self, _name, _scpi, display_xml, qsl_xml):
            assert experiment.protocol is original
            assert display_xml == b"<display/>"
            assert qsl_xml == b"<qslib/>"
            raise ServerError("rejected", code="invalid_protocol", outcome="not_started")

    machine = Machine("instrument", server_port=7500, backend="qslib")
    monkeypatch.setattr("qslib._machine_server.server_for", lambda *_args, **_kwargs: FakeServer())
    monkeypatch.setattr(machine, "get_running_protocol", lambda: Protocol([Stage([Step(30, 25)])], name="live"))
    monkeypatch.setattr(machine, "run_status", lambda: SimpleNamespace(cycle=1))
    monkeypatch.setattr(experiment, "_ensure_running", lambda _machine: None)
    monkeypatch.setattr(experiment, "_protocol_xml_pair", lambda _protocol: ("<display/>", "<qslib/>"))

    with pytest.raises(ServerError, match="rejected"):
        if change == "replace":
            experiment.change_protocol(incoming, machine, force=True)
        else:
            experiment.change_protocol_from_now([Stage([Step(45, 30)])], machine)

    assert experiment.protocol is original
    assert incoming.name == "caller"


def test_change_plate_setup_over_server_file_route(server):
    from qslib import PlateSetup

    client, root = server
    run_dir = root / "experiments" / "ps-run"
    sds = run_dir / "apldbio" / "sds"
    sds.mkdir(parents=True)
    existing = PlateSetup({"old": ["P24"]}, plate_type=384).to_xml_string()
    existing = existing.replace("<Plate><Name/>", "<Plate><Name>kept name</Name>", 1)
    (sds / "plate_setup.xml").write_text(existing)
    (run_dir / ".attributes").write_text("[.]\nrun = True\nstate = Completed\n")

    machine = Machine(client.host, server_port=client.port, server_token=client.token, backend="qslib")
    exp = Experiment("ps-run")
    exp.change_plate_setup({"new": ["P1"]}, machine)

    written = (sds / "plate_setup.xml").read_text()
    assert "<Name>kept name</Name>" in written
    assert dict(machine.get_plate_setup("ps-run").sample_wells) == {"new": ["P1"]}
    assert exp._sdspath("plate_setup.xml").read_text() == written

    (run_dir / ".attributes").write_text("[.]\nrun = True\nstate = Completed\ncollected = True\n")
    exp.plate_setup = PlateSetup({"other": ["P2"]}, plate_type=384)
    exp.change_plate_setup(None, machine)
    assert dict(machine.get_plate_setup("ps-run").sample_wells) == {"other": ["P2"]}


# --- Resumable downloads, ranged reads, and image selection ---


def test_download_file_continues_an_interrupted_download_with_if_range(proxied, tmp_path: Path):
    client, root, proxy = proxied
    data = bytes(range(256)) * 40
    (root / "logs" / "big.bin").write_bytes(data)
    dest = tmp_path / "big.bin"
    proxy.cuts["big.bin"] = 1000
    with pytest.raises(ServerError):
        client.download_file("big.bin", dest, context="logs", chunk_size=100)
    part, info = tmp_path / ".big.bin.part", tmp_path / ".big.bin.part.json"
    assert part.stat().st_size == 1000 and not dest.exists()
    etag = json.loads(info.read_text())["etag"]

    seen: list[tuple[str, int, int | None]] = []
    result = client.download_file("big.bin", dest, context="logs", progress=lambda *args: seen.append(args))
    assert dest.read_bytes() == data
    assert result["size"] == len(data) and result["etag"] == etag and result["mtime"] is not None
    assert not part.exists() and not info.exists()
    assert proxy.calls[-1]["headers"]["range"] == "bytes=1000-"
    assert proxy.calls[-1]["headers"]["if-range"] == etag
    assert proxy.calls[-1]["status"] == 206 and proxy.calls[-1]["length"] == len(data) - 1000
    assert seen[0][1] > 1000 and seen[-1] == ("big.bin", len(data), len(data))


def test_download_file_starts_over_when_the_file_changed(proxied, tmp_path: Path):
    client, root, proxy = proxied
    path = root / "logs" / "big.bin"
    path.write_bytes(b"old content " * 50)
    dest = tmp_path / "big.bin"
    proxy.cuts["big.bin"] = 100
    with pytest.raises(ServerError):
        client.download_file("big.bin", dest, context="logs", chunk_size=50)
    data = b"new content " * 100
    path.write_bytes(data)
    client.download_file("big.bin", dest, context="logs")
    assert dest.read_bytes() == data
    assert proxy.calls[-1]["status"] == 200

    # A partial file that is already complete, as if the rename had not
    # happened, is answered with 416.
    etag = client.download_file("big.bin", dest, context="logs")["etag"]
    (tmp_path / ".big.bin.part").write_bytes(data)
    source = f"{client.base_url}/api/v1/files/logs/big.bin"
    (tmp_path / ".big.bin.part.json").write_text(json.dumps({"source": source, "etag": etag}))
    dest.unlink()
    client.download_file("big.bin", dest, context="logs")
    assert dest.read_bytes() == data
    assert [call["status"] for call in proxy.calls[-2:]] == [416, 200]


@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root can write a read-only file")
def test_download_file_restart_interrupted_before_truncation_does_not_mix_versions(proxied, tmp_path: Path):
    client, root, proxy = proxied
    path = root / "logs" / "big.bin"
    path.write_bytes(b"OLD" * 100)
    dest = tmp_path / "big.bin"
    part, info = tmp_path / ".big.bin.part", tmp_path / ".big.bin.part.json"
    proxy.cuts["big.bin"] = 3
    with pytest.raises(ServerError):
        client.download_file("big.bin", dest, context="logs", chunk_size=3)
    assert part.read_bytes() == b"OLD"
    old_etag = json.loads(info.read_text())["etag"]

    data = b"NEWXYZ" * 100
    path.write_bytes(data)
    part.chmod(0o444)
    try:
        with pytest.raises(ServerError):
            client.download_file("big.bin", dest, context="logs")
    finally:
        part.chmod(0o644)
    assert proxy.calls[-1]["status"] == 200
    assert part.read_bytes() == b"OLD"
    assert not info.exists() or json.loads(info.read_text())["etag"] == old_etag

    client.download_file("big.bin", dest, context="logs")
    assert dest.read_bytes() == data
    assert proxy.calls[-1]["status"] == 200


def test_download_file_does_not_continue_partial_data_from_another_file(proxied, tmp_path: Path):
    client, root, proxy = proxied
    a, b = root / "logs" / "a.bin", root / "logs" / "b.bin"
    a.write_bytes(b"AAAAXXXX")
    b.write_bytes(b"BBBBYYYY")
    os.utime(b, ns=(a.stat().st_atime_ns, a.stat().st_mtime_ns))
    dest = tmp_path / "out.bin"
    proxy.cuts["a.bin"] = 4
    with pytest.raises(ServerError):
        client.download_file("a.bin", dest, context="logs", chunk_size=4)
    assert (tmp_path / ".out.bin.part").read_bytes() == b"AAAA"

    client.download_file("b.bin", dest, context="logs")
    assert dest.read_bytes() == b"BBBBYYYY"


def test_download_file_missing_is_file_not_found(server, tmp_path: Path):
    client, _root = server
    with pytest.raises(FileNotFoundError):
        client.download_file("missing.bin", tmp_path / "missing.bin", context="logs")


def test_open_abs_file_reads_ranges_and_detects_changes(server):
    client, root = server
    path = root / "logs" / "big.bin"
    data = bytes(range(256)) * 64
    path.write_bytes(data)
    remote = client.open_abs_file("/data/vendor/IS/logs/big.bin", buffer_size=1024)
    assert remote.read(10) == data[:10]
    remote.seek(-5, os.SEEK_END)
    assert remote.read() == data[-5:]
    remote.seek(8000)
    assert remote.read(3000) == data[8000:11000]

    path.write_bytes(data + b"grown")
    remote.seek(2000)
    with pytest.raises(ServerError, match="changed"):
        remote.read(10)


def _server_machine(client: ServerClient) -> Machine:
    return Machine(client.host, server_port=client.port, server_token=client.token, backend="qslib")


@pytest.mark.parametrize("include_images", [True, False])
def test_stored_eds_images_are_selected_over_http(proxied, include_images):
    client, root, proxy = proxied
    (root / "public_run_complete" / f"{_TIFF_RUN}.eds").write_bytes(_TIFF_EDS.read_bytes())
    machine = _server_machine(client)
    exp = Experiment.from_machine_storage(machine, _TIFF_RUN, include_images=include_images)
    assert (exp._dir_eds / "filterdata.xml").exists()
    reads = [call for call in proxy.calls if call["method"] == "GET" and "/files/" in call["path"]]
    transferred = sum(call["length"] for call in reads)
    if include_images:
        assert len(exp.tiff_images) == 6
        assert transferred == _TIFF_EDS.stat().st_size
    else:
        assert not (exp._dir_eds / "images").exists()
        assert 0 < transferred < _TIFF_EDS.stat().st_size - _IMAGE_BYTES // 2
        assert all("range" in call["headers"] for call in reads)


@pytest.mark.parametrize("include_images", [True, False])
def test_uncollected_images_are_downloaded_uncompressed_over_http(proxied, include_images):
    client, root, proxy = proxied
    run = root / "experiments" / _TIFF_RUN
    with zipfile.ZipFile(_TIFF_EDS) as archive:
        archive.extractall(run)
    machine = _server_machine(client)
    exp = Experiment.from_uncollected(machine, _TIFF_RUN, include_images=include_images)
    assert (exp._dir_eds / "filterdata.xml").exists()
    archives = [call["path"] for call in proxy.calls if "/archives/" in call["path"]]
    assert archives and all("exclude=apldbio%2Fsds%2Fimages" in path for path in archives)
    image_reads = [call for call in proxy.calls if "/files/" in call["path"] and "/images/" in call["path"]]
    if include_images:
        assert len(image_reads) == 6
        assert len(exp.tiff_images) == 6
        for image in (run / "apldbio/sds/images").iterdir():
            assert (exp._dir_eds / "images" / image.name).read_bytes() == image.read_bytes()
    else:
        assert image_reads == []
        assert not (exp._dir_eds / "images").exists()


@pytest.mark.parametrize("manual_connection", [False, True], ids=["automatic", "manual"])
def test_sync_over_http_uses_receipts_and_continues_interrupted_files(proxied, manual_connection):
    client, root, proxy = proxied
    run = root / "experiments" / _TIFF_RUN
    with zipfile.ZipFile(_TIFF_EDS) as archive:
        archive.extractall(run)
    machine = _server_machine(client)
    if manual_connection:
        machine.connect()
    exp = Experiment(_create_xml=False)
    exp.name = _TIFF_RUN

    proxy.calls.clear()
    seen: list[tuple[str, int, int | None]] = []
    exp.sync_from_machine(machine, progress=lambda *args: seen.append(args))
    fetched = [call["path"] for call in proxy.calls if "/files/" in call["path"]]
    assert fetched and all(path.endswith("/apldbio/sds/messages.log") for path in fetched)
    archives = [call for call in proxy.calls if call["path"].startswith("/api/v1/archives/")]
    assert [(call["method"], call["path"]) for call in archives] == [("POST", "/api/v1/archives/experiments")]
    assert seen[-1][1] == seen[-1][2]
    receipt = json.loads((exp._dir_base / ".qslib-transfer.json").read_text())
    log_entry = receipt["files"]["apldbio/sds/messages.log"]
    assert log_entry["size"] == (run / "apldbio/sds/messages.log").stat().st_size

    proxy.calls.clear()
    exp.sync_from_machine(machine)
    assert [call for call in proxy.calls if "/files/" in call["path"]] == []

    # Interrupt one image, then let the next sync finish it.
    image = "S01_C001_T01_P0001_M4_X1_E1.tiff"
    proxy.cuts[image] = 100_000
    with pytest.raises(SyncIncompleteError) as raised:
        exp.sync_from_machine(machine, include_images=True)
    assert list(raised.value.failures) == [f"experiments:{_TIFF_RUN}/apldbio/sds/images/{image}"]
    local = exp._dir_eds / "images" / image
    assert not local.exists()
    assert (local.parent / f".{image}.part").exists()
    assert len(list(local.parent.glob("*.tiff"))) == 5

    proxy.calls.clear()
    exp.sync_from_machine(machine, include_images=True)
    assert local.read_bytes() == (run / "apldbio/sds/images" / image).read_bytes()
    image_calls = [call for call in proxy.calls if "/files/" in call["path"]]
    assert len(image_calls) == 1 and image_calls[0]["headers"]["range"] == "bytes=100000-"
    assert len(exp.tiff_images) == 6
    receipt = json.loads((exp._dir_base / ".qslib-transfer.json").read_text())
    assert receipt["files"][f"apldbio/sds/images/{image}"]["size"] == local.stat().st_size


@pytest.mark.parametrize("moved", [False, True], ids=["deleted", "moved"])
def test_sync_over_http_treats_a_file_left_out_of_the_archive_as_deleted(server, monkeypatch, caplog, moved):
    client, root = server
    run = root / "experiments" / _TIFF_RUN
    with zipfile.ZipFile(_TIFF_EDS) as archive:
        archive.extractall(run)
    machine = _server_machine(client)
    dropped = "apldbio/sds/plate_setup.xml"
    read_context_files = ServerClient.read_context_files

    def vanishing(self, context, paths):
        files = read_context_files(self, context, paths)
        del files[f"{_TIFF_RUN}/{dropped}"]
        if moved:
            shutil.rmtree(run)
            (root / "public_run_complete" / f"{_TIFF_RUN}.eds").write_bytes(_TIFF_EDS.read_bytes())
        return files

    monkeypatch.setattr(ServerClient, "read_context_files", vanishing)
    exp = Experiment(_create_xml=False)
    exp.name = _TIFF_RUN
    with caplog.at_level("WARNING"):
        exp.sync_from_machine(machine)
    deleted = f"experiments:{_TIFF_RUN}/{dropped} was deleted before it could be copied"
    if moved:
        assert deleted not in caplog.messages
        assert (exp._dir_base / dropped).exists()
        assert not (exp._dir_base / ".qslib-transfer.json").exists()
    else:
        assert deleted in caplog.messages
        assert not (exp._dir_base / dropped).exists()
        receipt = json.loads((exp._dir_base / ".qslib-transfer.json").read_text())
        assert dropped not in receipt["files"]
        assert "apldbio/sds/experiment.xml" in receipt["files"]


def test_wait_operation_gives_up_on_a_permanent_poll_failure():
    def handler(request):
        if request.path == "/api/v1/operations/gone":
            return error_reply(404, "not_found", "no such operation", outcome="not_started")
        return None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerOutcomeUnknown, match="could not determine outcome") as unknown:
            _scripted_client(scripted).wait_operation("gone", timeout=2)
    assert unknown.value.status == 404
    assert unknown.value.code == "not_found"
    assert unknown.value.state_query == "/api/v1/operations/gone"


def test_downloads_are_limited_by_stalls_not_by_their_total_time():
    data = bytes(range(256)) * 64

    def handler(request):
        if request.path == "/api/v1/runs/slow/eds":
            # About 1.6 s in all, but never more than 0.1 s without data.
            return Reply(200, data, {"Content-Type": "application/zip"}, pace=(1024, 0.1))
        if request.path == "/api/v1/experiments/slow/package":
            return Reply(200, data, {"Content-Type": "application/zip", "ETag": '"p"'}, pace=(1024, 0.1))
        if request.path == "/api/v1/runs/stalled/eds":
            return Reply(
                raw=b"HTTP/1.1 200 OK\r\nContent-Type: application/zip\r\nContent-Length: 100\r\n\r\nPK",
                hold=3.0,
            )
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted, timeout=0.5)
        started = time.monotonic()
        assert client.get_eds("slow") == data
        assert client.get_package("slow") == (data, '"p"')
        assert time.monotonic() - started > 2 * 0.5

        started = time.monotonic()
        with pytest.raises(ServerUnavailable, match="500ms") as stalled:
            client.get_eds("stalled")
        assert time.monotonic() - started < 2
        assert stalled.value.outcome == "not_started"


def test_timeouts_report_the_limit_that_applied():
    def handler(request):
        if request.path == "/health":
            return Reply(raw=b"", hold=3.0)
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted, timeout=30)
        client._probe_timeout = 0.3
        with pytest.raises(ServerUnavailable, match="300ms"):
            client.health()


def test_wait_operation_timeout_keeps_the_last_poll_error():
    def handler(request):
        if request.path == "/api/v1/operations/busy":
            reply = error_reply(503, "unavailable", "still restarting", retryable=True)
            reply.headers["X-Request-ID"] = "req-503"
            return reply
        return None

    with ScriptedServer(handler) as scripted:
        with pytest.raises(ServerOutcomeUnknown, match="still restarting") as unknown:
            _scripted_client(scripted).wait_operation("busy", timeout=0.6)
    assert unknown.value.status == 503
    assert unknown.value.code == "unavailable"
    assert unknown.value.request_id == "req-503"
    assert unknown.value.state_query == "/api/v1/operations/busy"


def _interrupt_after(seconds: float) -> threading.Timer:
    timer = threading.Timer(seconds, _thread.interrupt_main)
    timer.start()
    return timer


def test_ctrl_c_interrupts_a_waiting_call():
    def handler(request):
        return Reply(raw=b"", hold=5.0) if request.path == "/health" else None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted, timeout=30)
        started = time.monotonic()
        timer = _interrupt_after(0.3)
        with pytest.raises(KeyboardInterrupt):
            client.health()
        timer.join()
        assert time.monotonic() - started < 2


def test_ctrl_c_during_events_and_the_next_call_resumes_from_the_last_cursor():
    streams = 0

    def handler(request):
        nonlocal streams
        if request.path != "/api/v1/events":
            return None
        streams += 1
        if streams == 1:
            return Reply(
                raw=b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
                b'id: epoch:1\nevent: run\ndata: {"n": 1}\n\n',
                hold=5.0,
            )
        return _event_reply(b'id: epoch:2\nevent: run\ndata: {"n": 2}\n\n')

    with ScriptedServer(handler) as scripted:
        events = _scripted_client(scripted, timeout=30).events()
        assert next(events)["id"] == "epoch:1"
        timer = _interrupt_after(0.3)
        with pytest.raises(KeyboardInterrupt):
            next(events)
        timer.join()
        assert next(events)["id"] == "epoch:2"
        assert scripted.requests[-1].headers["last-event-id"] == "epoch:1"


def _archive_server(body: bytes) -> ScriptedServer:
    def handler(request):
        if request.path.startswith("/api/v1/archives/"):
            return Reply(200, body, {"Content-Type": "application/zip"})
        return None

    return ScriptedServer(handler)


@pytest.fixture
def proxied(server):
    """The server fixture's client and root, reached through a RecordingProxy."""
    client, root = server
    with RecordingProxy(client.host, client.port) as proxy:
        yield ServerClient(proxy.host, port=proxy.port, token=client.token, timeout=client.timeout), root, proxy


def test_get_file_writes_paths_atomically_and_streams(server, tmp_path: Path):
    client, root = server
    data = bytes(range(256)) * 10
    (root / "logs" / "big.bin").write_bytes(data)
    local = tmp_path / "local"
    local.mkdir()
    dest = local / "big.bin"
    dest.write_bytes(b"previous")
    assert client.get_file("big.bin", dest, context="logs") is None
    assert dest.read_bytes() == data
    assert sorted(path.name for path in local.iterdir()) == ["big.bin"]

    stream = io.BytesIO()
    assert client.get_abs_file("/data/vendor/IS/logs/big.bin", stream, range_start=10) is None
    assert stream.getvalue() == data[10:]

    class Failing(io.RawIOBase):
        def write(self, _data):
            raise RuntimeError("stream closed")

    with pytest.raises(RuntimeError, match="stream closed"):
        client.get_file("big.bin", Failing(), context="logs")
    with pytest.raises(FileNotFoundError):
        client.get_file("missing.bin", local / "missing.bin", context="logs")
    assert sorted(path.name for path in local.iterdir()) == ["big.bin"]


def test_file_downloads_are_limited_by_stalls_not_by_their_total_time(tmp_path: Path):
    data = bytes(range(256)) * 64

    def handler(request):
        if request.path == "/api/v1/files/logs/slow.bin":
            # About 1.6 s in all, but never more than 0.1 s without data.
            return Reply(200, data, {"ETag": '"s"'}, pace=(1024, 0.1))
        return None

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted, timeout=0.5)
        started = time.monotonic()
        assert client.download_file("slow.bin", tmp_path / "slow.bin", context="logs")["size"] == len(data)
        client.get_file("slow.bin", tmp_path / "copy.bin", context="logs")
        assert client.get_file("slow.bin", context="logs") == data
        assert time.monotonic() - started > 3 * 0.5
    assert (tmp_path / "slow.bin").read_bytes() == data
    assert (tmp_path / "copy.bin").read_bytes() == data


def test_requests_report_an_unavailable_entry_document():
    entry_replies = [error_reply(503, "unavailable", "starting", retryable=True), None]

    def handler(request):
        if request.path == "/api/v1":
            return entry_replies.pop(0)
        return json_reply({})

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted)
        with pytest.raises(ServerError, match="starting") as error:
            client.instrument_status()
        assert error.value.status == 503
        client.instrument_status()
        assert [request.target for request in scripted.requests] == [
            "/api/v1",
            "/api/v1",
            "/api/v1/instrument/status",
        ]


def test_entry_document_auth_failures_are_reported():
    def handler(request):
        if request.path == "/api/v1":
            return error_reply(401, "unauthorized", "invalid token")
        return json_reply({})

    with ScriptedServer(handler) as scripted:
        client = _scripted_client(scripted)
        for _ in range(2):
            with pytest.raises(ServerError, match="invalid token") as error:
                client.instrument_status()
            assert error.value.status == 401
        with pytest.raises(ServerError, match="invalid token"):
            client.has_link("instrument-status")
        assert [request.target for request in scripted.requests] == ["/api/v1"] * 3


def test_health_needs_no_entry_document():
    def handler(request):
        if request.path == "/health":
            return json_reply({"name": "qslib-server", "ready": True})
        return error_reply(401, "unauthorized", "invalid token")

    with ScriptedServer(handler) as scripted:
        assert _scripted_client(scripted, token="outdated").health()["ready"] is True
        assert [request.target for request in scripted.requests] == ["/health"]


def test_file_listing_of_a_file_lists_that_file(server):
    client, root = server
    stored = root / "public_run_complete"
    (stored / "run1.eds").write_text("eds")
    (stored / "run1.eds.bak").write_text("backup")
    (stored / "run12.eds").write_text("other")

    machine = Machine(client.host, server_port=client.port, server_token=client.token, backend="qslib")
    assert machine.list_files("public_run_complete:run1.eds") == ["public_run_complete:run1.eds"]
    verbose = machine.list_files("public_run_complete:run1.eds", verbose=True)
    assert [(entry["path"], entry["size"]) for entry in verbose] == [("public_run_complete:run1.eds", 3)]
    assert machine.list_runs_in_storage("run1") == ["run1"]
    assert sorted(machine.list_runs_in_storage("run1*")) == ["run1", "run12"]
    assert machine.list_runs_in_storage("missing") == []


def test_file_listing_of_a_file_recursive_lists_only_that_file(server):
    client, root = server
    stored = root / "public_run_complete"
    (stored / "run1.eds").write_text("eds")
    (stored / "sub").mkdir()
    (stored / "sub" / "run1.eds").write_text("nested")

    machine = Machine(client.host, server_port=client.port, server_token=client.token, backend="qslib")
    listed = machine.list_files("public_run_complete:run1.eds", verbose=True, recursive=True)
    assert [(entry["path"], entry["size"]) for entry in listed] == [("public_run_complete:run1.eds", 3)]
