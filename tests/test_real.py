# SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

import asyncio
import hashlib
import io
import json
import logging
import os
import socket
import time
import uuid
import zipfile
from pathlib import Path
from typing import Literal

import pytest
from click.testing import CliRunner

import qslib.cli

from qslib import AccessLevel, Experiment, Machine, PlateSetup, Protocol, RunStatus, Stage, Step
from qslib._qslib import CommandError, ServerDeployment
from qslib.experiment import (
    AlreadyExistsUncollectedError,
    AlreadyExistsWorkingError,
    MachineBusyError,
    MachineInErrorError,
    RunBeingCollectedError,
    SyncIncompleteError,
)
from qslib.machine import AlreadyCollectedError
from qslib.scpi_commands import SCPICommand
from qslib.server import ServerClient, ServerError, ServerUnavailable

from _scripted_server import RecordingProxy


# Machine configuration from environment variables
TEST_MACHINE = os.environ.get("QSLIB_TEST_MACHINE", "localhost")
TEST_PORT = int(os.environ.get("QSLIB_TEST_PORT", "7443"))
TEST_PASSWORD = os.environ.get("QSLIB_TEST_PASSWORD", "")
TEST_SSL = os.environ.get("QSLIB_TEST_SSL", "true").lower() in ("true", "1", "yes")

# qslib-server is deployed onto the machine so that it shares the machine's
# filesystem; without that, the file and experiment resources would read a
# different tree than SCPI does.
TEST_SERVER_BINARY = os.environ.get("QSLIB_TEST_SERVER_BINARY")
TEST_SERVER_PORT = os.environ.get("QSLIB_TEST_SERVER_PORT")
TEST_SERVER_TOKEN = os.environ.get("QSLIB_TEST_SERVER_TOKEN")
TEST_SERVER_FILE_ROOT = os.environ.get("QSLIB_TEST_SERVER_FILE_ROOT", "/data/vendor/IS")
TEST_SERVER_REMOTE_PATH = "/data/qslib-server"
TEST_SERVER_SCPI_TARGET = os.environ.get("QSLIB_TEST_SERVER_SCPI_TARGET", "127.0.0.1:7000")

requires_machine = pytest.mark.skipif(
    os.environ.get("QSLIB_TEST_MACHINE") is None, reason="No test machine configured (set QSLIB_TEST_MACHINE env var)"
)


def _machine(*, backend: Literal["scpi", "qslib"] = "scpi", configure_server: bool = False) -> Machine:
    kwargs = {}
    if configure_server:
        kwargs["server_port"] = int(TEST_SERVER_PORT)
        kwargs["server_token"] = TEST_SERVER_TOKEN
    return Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL, backend=backend, **kwargs)


def _retire_stale_server(m: Machine, expected_sha: str) -> None:
    """Stop a deployed qslib-server that is not the binary under test.

    ensure_server refuses to redeploy over anything answering /health, so a
    server left by an earlier run would otherwise be reused silently, or fail
    the run outright if it holds a different token.
    """
    client = m.server
    assert client is not None
    try:
        health = client.health()
        # A server that never reaches ready (e.g. launched against the wrong
        # SCPI target) is useless but still answers /health, which is enough
        # to make ensure_server refuse to replace it. Retire it too.
        if health.get("executable_sha256") == expected_sha and health.get("ready") is True:
            return
    except ServerUnavailable:
        return  # nothing listening; ensure_server will deploy
    except ServerError:
        pass  # answering but unusable (e.g. a stale token); replace it

    # The shared deployment's stop path signals the PID recorded at launch
    # only if that process is still the server started from this path.
    with m.ensured_connection(AccessLevel.Controller):
        ServerDeployment.stop(m.connection, TEST_SERVER_REMOTE_PATH)

    # A stopped server can stay as a zombie when nothing reaps it (as on the
    # simulator), so only /health is checked.
    last: object = None
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            last = client.health()
        except ServerUnavailable:
            return
        except ServerError as error:
            last = error
        time.sleep(0.2)
    raise RuntimeError(f"stale qslib-server still answered 10 s after it was stopped; last /health result: {last!r}")


@pytest.fixture(scope="session")
def deployed_server() -> Machine:
    """Deploy qslib-server onto the machine and return a Machine using it.

    Deployment is the first assertion: it exercises the shared Rust
    deployment (upload, lock, launch and health check) end to end, which the
    unit tests replace with a stand-in.
    """
    if TEST_SERVER_BINARY is None or TEST_SERVER_PORT is None:
        pytest.skip("no qslib-server configured (set QSLIB_TEST_SERVER_BINARY and QSLIB_TEST_SERVER_PORT)")
    if not TEST_SERVER_TOKEN:
        pytest.skip("QSLIB_TEST_SERVER_TOKEN is required: a token bootstrap is what enables writes and controls")

    m = _machine(configure_server=True)
    expected_sha = hashlib.sha256(Path(TEST_SERVER_BINARY).read_bytes()).hexdigest()
    _retire_stale_server(m, expected_sha)
    m.ensure_server(
        binary=TEST_SERVER_BINARY,
        listen=f"0.0.0.0:{TEST_SERVER_PORT}",
        remote_path=TEST_SERVER_REMOTE_PATH,
        file_root=TEST_SERVER_FILE_ROOT,
        unauthenticated_role="observer",
        extra_args=(
            "--enable-raw-scpi",
            "--enable-scpi-tunnel",
            "--max-access",
            "Administrator",
            "--scpi-target",
            TEST_SERVER_SCPI_TARGET,
        ),
    )

    client = m.server
    assert client is not None
    health = client.health()
    assert health["ready"] is True
    assert health["executable_sha256"] == expected_sha, "a different qslib-server build answered after deployment"

    assert not m.connected, "deployment left a SCPI connection open"
    return _machine(backend="qslib", configure_server=True)


class _ScpiSpy:
    """Counts the direct SCPI connections a Machine opens."""

    def __init__(self, original):
        self.original = original
        self.count = 0

    def __call__(self, *args, **kwargs):
        self.count += 1
        return self.original(*args, **kwargs)


def _install_spy(m: Machine) -> _ScpiSpy:
    """Wrap ``m._direct_connection`` with a counter, once per Machine."""
    spy = getattr(m, "_test_scpi_spy", None)
    if spy is None:
        spy = _ScpiSpy(m._direct_connection)
        m._direct_connection = spy
        m._test_scpi_spy = spy
    return spy


@pytest.fixture(params=["direct", "server"])
def machine(request) -> Machine:
    """A Machine reaching the instrument directly over SCPI, or via qslib-server."""
    if request.param == "server":
        m = request.getfixturevalue("deployed_server")
    else:
        m = _machine()
    _install_spy(m).count = 0
    m._test_transport = request.param
    return m


def reset_scpi_count(m: Machine) -> None:
    """Restart the SCPI counter, to scope assert_no_scpi to part of a test."""
    spy = getattr(m, "_test_scpi_spy", None)
    if spy is not None:
        spy.count = 0


def assert_no_scpi(m: Machine) -> None:
    """Verify that an HTTP operation opened no direct SCPI connections."""
    if getattr(m, "_test_transport", None) != "server":
        return
    count = m._test_scpi_spy.count
    assert count == 0, f"operation opened {count} direct SCPI connection(s) instead of using qslib-server"


@requires_machine
@pytest.mark.asyncio
async def test_real_insufficientaccess():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        with pytest.raises(Exception):
            m.run_command("MACRO USER?")


@requires_machine
@pytest.mark.asyncio
async def test_real_accesslevelexceeded():
    m = Machine(TEST_MACHINE, port=TEST_PORT, max_access_level="Full", password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        with pytest.raises(Exception):
            m.set_access_level(AccessLevel.Full)


@requires_machine
def test_above_self_access_limit():
    m = Machine(TEST_MACHINE, port=TEST_PORT, max_access_level="Observer", password=TEST_PASSWORD, ssl=TEST_SSL)
    with pytest.raises(ValueError):
        m.set_access_level(AccessLevel.Controller)
    with m:
        assert m.access_level == AccessLevel.Observer


@requires_machine
@pytest.mark.asyncio
async def test_real_autherror():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password="aninvalidpassword", ssl=TEST_SSL)
    with pytest.raises(Exception):
        with m:
            m.run_command("HELP?")


@requires_machine
def test_real_invocationerror():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        with pytest.raises(Exception):
            m.run_command("HELP? A B")


@requires_machine
@pytest.mark.parametrize("encoding", ["base64", "plain"])
def test_file_read_write_default(machine, encoding):
    m = machine
    m.write_file("public_run_complete:test.txt", "Hello, world!")

    assert "public_run_complete:test.txt" in m.list_files("public_run_complete:")

    data = m.read_file("public_run_complete:test.txt", encoding=encoding)
    assert data == b"Hello, world!"

    assert data == m.read_file("test.txt", context="public_run_complete", encoding=encoding)
    assert data == m.read_file("test.txt", context="public_run_complete:", encoding=encoding)

    assert_no_scpi(m)

    direct = _machine()
    with direct.ensured_connection(AccessLevel.Controller):
        direct.run_command("FILE:REMOVE public_run_complete:test.txt")

    assert "public_run_complete:test.txt" not in m.list_files("public_run_complete:")


@requires_machine
def test_file_written_over_scpi_is_readable_over_http(deployed_server):
    """The deployed server must see the same filesystem the vendor server does."""
    m = deployed_server
    name = f"crosstransport-{uuid.uuid4().hex[:8]}.txt"
    payload = b"shared filesystem check"

    direct = _machine()
    with direct:
        with direct.at_access(AccessLevel.Controller):
            direct.write_file(f"public_run_complete:{name}", payload)

    spy = _install_spy(m)
    try:
        spy.count = 0
        assert m.read_file(f"public_run_complete:{name}") == payload
        assert spy.count == 0, "read fell back to SCPI; the server may not share the filesystem"
    finally:
        with direct:
            with direct.at_access(AccessLevel.Controller):
                direct.run_command(f"FILE:REMOVE public_run_complete:{name}")


# Acquisition images that the instrument deletes while building an archive
# are stood in for by a dangling symlink: the folder walk lists it, and
# reading it then fails just as for a deleted file.
EXPERIMENTS_DIR = f"{TEST_SERVER_FILE_ROOT}/experiments"
IMAGE = "apldbio/sds/images/S01_C001_T01_P0001_M1_X1_E1.tiff"
VANISHED_IMAGE = "apldbio/sds/images/S01_C002_T01_P0001_M1_X1_E1.tiff"


def test_raw_scpi_follows_the_token_role(deployed_server):
    """The deployed token is a Controller, which may use up to --max-access;
    requests without it are Observers."""
    controller = deployed_server.server
    observer = ServerClient(TEST_MACHINE, port=int(TEST_SERVER_PORT))

    assert observer.scpi("ACC?") == "-stealth=False -exclusive=False Observer"
    with pytest.raises(ServerError) as error:
        observer.scpi("ACC?", access="Controller")
    assert error.value.status == 403
    # The session runs at Observer, so the instrument itself refuses a
    # Controller command.
    with pytest.raises(ServerError) as error:
        observer.scpi("POW ON")
    assert error.value.status == 422
    assert "InsufficientAccess" in str(error.value)

    assert "Controller" in controller.scpi("ACC?", access="Controller")
    assert "Administrator" in controller.scpi("ACC?", access="Administrator")
    assert controller.scpi("ACC Observer") == ""
    with pytest.raises(ServerError) as error:
        controller.scpi("ACC?", access="Full")
    assert error.value.status == 403


def test_raw_scpi_refuses_lines_the_instrument_would_continue(deployed_server):
    """A trailing backslash or an unclosed quotation would make the instrument
    wait for another line, so the server refuses them before sending."""
    controller = deployed_server.server
    for command in ["POW? \\", "FILE:WRITE public_run_complete:x.txt <quote>a"]:
        with pytest.raises(ServerError) as error:
            controller.scpi(command)
        assert error.value.status == 400, command
    assert controller.scpi("POW?") in {"ON", "OFF"}


def test_controller_token_uses_the_tunnel(deployed_server):
    """A Controller token is enough for the SCPI tunnel."""
    with socket.create_connection((TEST_MACHINE, int(TEST_SERVER_PORT)), timeout=10) as tunnel:
        tunnel.sendall(
            (
                f"GET /api/v1/scpi/tunnel HTTP/1.1\r\nHost: {TEST_MACHINE}\r\n"
                f"Authorization: Bearer {TEST_SERVER_TOKEN}\r\n"
                "Connection: Upgrade\r\nUpgrade: qslib-scpi\r\n\r\n"
            ).encode()
        )
        reply = b""
        while b"\r\n\r\n" not in reply:
            data = tunnel.recv(4096)
            assert data, reply
            reply += data
        head, _, reply = reply.partition(b"\r\n\r\n")
        assert head.startswith(b"HTTP/1.1 101"), head
        tunnel.sendall(b"ACC?\n")
        while b"OK ACC?" not in reply:
            data = tunnel.recv(4096)
            assert data, reply
            reply += data


def _shell(command: str) -> None:
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL, max_access_level="Controller")
    with m:
        with m.at_access(AccessLevel.Controller):
            m.run_command(SCPICommand("SYST:EXEC", command))


def _add_images(run: str, *, vanished: bool = True) -> None:
    folder = f"{EXPERIMENTS_DIR}/{run}"
    command = f"mkdir -p {folder}/apldbio/sds/images && head -c 300000 /dev/urandom > {folder}/{IMAGE}"
    if vanished:
        command += f" && ln -sf {folder}/apldbio/sds/images/missing {folder}/{VANISHED_IMAGE}"
    _shell(command)


def _scratch_run_folder() -> str:
    run = f"qslib-test-images-{uuid.uuid4().hex[:8]}"
    folder = f"{EXPERIMENTS_DIR}/{run}/apldbio/sds"
    _shell(
        f"mkdir -p {folder}/filter && printf '<experiment/>' > {folder}/experiment.xml"
        f" && printf '<filter/>' > {folder}/filter/S01_C001_T01_P0001_M1_X1_filterdata.xml"
    )
    _add_images(run)
    return run


@requires_machine
def test_read_dir_files_leaves_out_files_that_vanish():
    run = _scratch_run_folder()
    other = [
        "apldbio/sds/experiment.xml",
        "apldbio/sds/filter/S01_C001_T01_P0001_M1_X1_filterdata.xml",
    ]
    m = _machine()
    try:
        with m:
            with pytest.raises(CommandError, match="No such file or directory"):
                m.read_dir_as_zip(run, leaf="EXP")
            files = m.read_dir_files(run, leaf="EXP")
            assert sorted(files) == [*other, IMAGE]
            assert len(files[IMAGE]) == 300000
            assert files["apldbio/sds/experiment.xml"] == b"<experiment/>"
            assert sorted(m.read_dir_files(run, leaf="EXP", include_images=False)) == other
            with pytest.raises(FileNotFoundError):
                m.read_dir_files(f"{run}-missing", leaf="EXP")
            with pytest.raises(FileNotFoundError):
                m.read_dir_as_zip(f"{run}-missing", leaf="EXP")
    finally:
        _shell(f"rm -rf {EXPERIMENTS_DIR}/{run}")


@requires_machine
def test_read_files_leaves_out_missing_files(machine):
    run = _scratch_run_folder()
    paths = [
        f"{run}/apldbio/sds/experiment.xml",
        f"{run}/{IMAGE}",
        f"{run}/{VANISHED_IMAGE}",
        f"{run}/missing.txt",
    ]
    try:
        failures: dict[str, Exception] = {}
        with machine.ensured_connection(AccessLevel.Observer):
            files = machine.read_files(paths, leaf="EXP", failures=failures)
        assert failures == {}
        assert sorted(files) == sorted(paths[:2])
        assert files[paths[0]] == b"<experiment/>"
        assert len(files[paths[1]]) == 300000
    finally:
        _shell(f"rm -rf {EXPERIMENTS_DIR}/{run}")


@requires_machine
def test_read_dir_as_zip_dangling_file_named_like_the_folder():
    run = f"qslib-test-dangling-{uuid.uuid4().hex[:8]}"
    folder = f"{EXPERIMENTS_DIR}/{run}"
    _shell(f"mkdir -p {folder}/x && ln -sf {folder}/missing {folder}/x/{run}")
    m = _machine()
    try:
        with m:
            with pytest.raises(CommandError, match="No such file or directory"):
                m.read_dir_as_zip(run, leaf="EXP")
    finally:
        _shell(f"rm -rf {folder}")


@requires_machine
def test_read_files_reads_more_files_than_one_group():
    run = f"qslib-test-many-{uuid.uuid4().hex[:8]}"
    folder = f"{EXPERIMENTS_DIR}/{run}"
    _shell(f"mkdir -p {folder} && cd {folder} && seq 1 150 | xargs -I N sh -c 'echo file-N > fN.txt'")
    m = _machine()
    try:
        with m:
            files = m.read_dir_files(run, leaf="EXP")
        assert files == {f"f{i}.txt": f"file-{i}\n".encode() for i in range(1, 151)}
    finally:
        _shell(f"rm -rf {folder}")


@requires_machine
def test_get_exp_file_and_plate_setup_of_a_folder_without_one(machine):
    run = f"qslib-test-noplate-{uuid.uuid4().hex[:8]}"
    folder = f"{EXPERIMENTS_DIR}/{run}/apldbio/sds"
    _shell(f"mkdir -p {folder} && printf '<experiment/>' > {folder}/experiment.xml")
    try:
        path = f"{run}/apldbio/sds/experiment.xml"
        with machine.ensured_connection(AccessLevel.Observer):
            assert machine.get_exp_file(path) == b"<experiment/>"
            assert machine.get_exp_file(path, encoding="plain") == b"<experiment/>"
        with pytest.raises(FileNotFoundError):
            machine.get_plate_setup(run)
        assert_no_scpi(machine)
    finally:
        _shell(f"rm -rf {EXPERIMENTS_DIR}/{run}")


@requires_machine
def test_get_timing_profile_zone_count():
    m = _machine()
    with m:
        profile = m.get_timing_profile(Protocol([Stage([Step(30, 60)])]))
        assert profile.zone_count == m.get_zone_count()


@requires_machine
def test_download_dir_skips_vanished_files_and_can_leave_out_images(deployed_server, tmp_path: Path):
    m = deployed_server
    run = _scratch_run_folder()
    try:
        reset_scpi_count(m)
        assert m.download_dir(run, tmp_path / "all", leaf="EXP")
        assert (tmp_path / "all" / IMAGE).stat().st_size == 300000
        assert not (tmp_path / "all" / VANISHED_IMAGE).exists()

        assert m.download_dir(run, tmp_path / "some", leaf="EXP", include_images=False)
        assert (tmp_path / "some" / "apldbio" / "sds" / "experiment.xml").exists()
        assert not (tmp_path / "some" / "apldbio" / "sds" / "images").exists()
        assert_no_scpi(m)
    finally:
        _shell(f"rm -rf {EXPERIMENTS_DIR}/{run}")


class _StallingConnection:
    """Passes commands to the connection, but has the reply to one
    ``READ?`` time out, as a stalled reply would."""

    def __init__(self, connection, stalled: str):
        self._connection = connection
        self.stalled = stalled
        self.reads: list[str] = []

    def __getattr__(self, name):
        return getattr(self._connection, name)

    def run_command(self, command: str):
        response = self._connection.run_command(command)
        if "READ?" not in command:
            return response
        path = command.split()[-1]
        self.reads.append(path)
        if path.endswith(self.stalled) and self.reads.count(path) == 1:
            return _TimedOutResponse()
        return response


class _TimedOutResponse:
    def get_response_bytes(self) -> bytes:
        raise TimeoutError("Timed out waiting for response")


@requires_machine
def test_sync_keeps_going_past_failed_files(monkeypatch):
    run = f"qslib-test-sync-{uuid.uuid4().hex[:8]}"
    folder = f"{EXPERIMENTS_DIR}/{run}"
    names = [f"f{i:03}.txt" for i in range(1, 101)]
    _shell(
        f"mkdir -p {folder} && cd {folder} && seq -w 1 100 | xargs -I N sh -c 'echo file-N > fN.txt'"
        " && echo locked > locked.txt && chmod 000 locked.txt && echo gone > vanishing.txt"
    )
    # The scratch folder is not a complete run.
    monkeypatch.setattr(Experiment, "_update_from_files", lambda self: None)
    m = _machine()
    locked = f"experiments:{run}/locked.txt"
    try:
        with m:
            list_files = m.list_files

            def list_then_delete(*args, **kwargs):
                listed = list_files(*args, **kwargs)
                _shell(f"rm -f {folder}/vanishing.txt")
                return listed

            exp = Experiment(_create_xml=False)
            exp.name = run
            monkeypatch.setattr(m, "list_files", list_then_delete)
            with pytest.raises(SyncIncompleteError) as raised:
                exp.sync_from_machine(m)
            monkeypatch.setattr(m, "list_files", list_files)
            assert list(raised.value.failures) == [locked]
            assert "Permission denied" in str(raised.value)
            for name in names:
                assert (Path(exp._dir_base) / name).read_text() == f"file-{name[1:4]}\n"
            assert not (Path(exp._dir_base) / "locked.txt").exists()
            assert not (Path(exp._dir_base) / "vanishing.txt").exists()
            receipt = json.loads((Path(exp._dir_base) / ".qslib-transfer.json").read_text())
            assert set(receipt["files"]) == set(names)

            # A reply that times out stops the batch; the files after it are
            # read one at a time over the same session.
            stalling = _StallingConnection(m.connection, names[70])
            monkeypatch.setattr(m, "_connection", stalling)
            other = Experiment(_create_xml=False)
            other.name = run
            with pytest.raises(SyncIncompleteError):
                other.sync_from_machine(m)
            for name in names:
                assert (Path(other._dir_base) / name).read_text() == f"file-{name[1:4]}\n"
            counts = {name: sum(read.endswith("/" + name) for read in stalling.reads) for name in names}
            assert all(counts[name] == 1 for name in names[:70])
            assert all(counts[name] == 2 for name in names[70:])
            monkeypatch.setattr(m, "_connection", stalling._connection)

            _shell(f"chmod 644 {folder}/locked.txt")
            exp.sync_from_machine(m)
            assert (Path(exp._dir_base) / "locked.txt").read_text() == "locked\n"
            receipt = json.loads((Path(exp._dir_base) / ".qslib-transfer.json").read_text())
            assert set(receipt["files"]) == {*names, "locked.txt"}
    finally:
        _shell(f"rm -rf {folder}")


@requires_machine
@pytest.mark.parametrize("method", ["zip", "files"])
def test_from_uncollected_reports_a_missing_run(machine, method):
    name = f"qslib-test-missing-{uuid.uuid4().hex[:8]}"
    with pytest.raises(ValueError, match="Could not find experiment"):
        Experiment.from_uncollected(machine, name, method=method)
    assert_no_scpi(machine)


@requires_machine
@pytest.mark.parametrize("method", ["zip", "files"])
def test_from_uncollected_tries_the_name_as_given(machine, monkeypatch, method):
    name = f"qslib test spaced {uuid.uuid4().hex[:8]}"
    folder = f"'{EXPERIMENTS_DIR}/{name}'"
    _shell(
        f"mkdir -p {folder}/apldbio/sds/sub && printf '<experiment/>' > {folder}/apldbio/sds/experiment.xml"
        f" && printf 'inner' > {folder}/apldbio/sds/sub/inner.txt"
    )
    # The scratch folder is not a complete run.
    monkeypatch.setattr(Experiment, "_update_from_files", lambda self: None)
    try:
        exp = Experiment.from_uncollected(machine, name, method=method)
        assert (Path(exp._dir_base) / "apldbio/sds/sub/inner.txt").read_bytes() == b"inner"
        assert (Path(exp._dir_base) / "apldbio/sds/experiment.xml").read_bytes() == b"<experiment/>"
        assert_no_scpi(machine)
    finally:
        _shell(f"rm -rf {folder}")


@requires_machine
def test_from_machine_storage_tries_each_name(machine, monkeypatch):
    name = f"qslib-test-stored-{uuid.uuid4().hex[:8]}"
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("apldbio/sds/experiment.xml", "<experiment/>")
    direct = _machine()
    with direct:
        with direct.at_access(AccessLevel.Controller):
            direct.write_file(f"public_run_complete:{name}", archive.getvalue())
    monkeypatch.setattr(Experiment, "_update_from_files", lambda self: None)
    try:
        exp = Experiment.from_machine_storage(machine, name)
        assert (Path(exp._dir_base) / "apldbio/sds/experiment.xml").read_bytes() == b"<experiment/>"
        with pytest.raises(FileNotFoundError, match="Could not find"):
            Experiment.from_machine_storage(machine, f"{name}-missing")
        assert_no_scpi(machine)
    finally:
        with direct:
            with direct.at_access(AccessLevel.Controller):
                direct.run_command(f"FILE:REMOVE public_run_complete:{name}")


@requires_machine
@pytest.mark.parametrize("method", ["run_command", "run_command_to_bytes"])
def test_command_timeout_leaves_the_connection_usable(method):
    run = f"qslib-test-timeout-{uuid.uuid4().hex[:8]}"
    _shell(f"mkdir -p {EXPERIMENTS_DIR}/{run} && head -c 8000000 /dev/urandom > {EXPERIMENTS_DIR}/{run}/data.bin")
    m = _machine()
    try:
        with m:
            with pytest.raises(TimeoutError):
                getattr(m, method)(f'EXP:ZIPREAD? "{run}"', timeout=0.001)
            assert m.read_dir_as_zip(run, leaf="EXP", timeout=120).namelist() == ["data.bin"]
            assert m.run_command("ACC?")
    finally:
        _shell(f"rm -rf {EXPERIMENTS_DIR}/{run}")


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(1800)
async def test_running_and_uncollected_downloads_with_and_without_images(machine):
    # The run is controlled over SCPI so that the server variant tests only the
    # downloads.
    m = machine
    control = _machine()
    proto = Protocol([Stage.stepped_ramp(50, 55, 120, n_steps=4, collect=True)], filters=["x1-m4"])
    exp = Experiment(uuid.uuid1().hex, proto, PlateSetup({"s": "A1"}))
    exp.run(control, require_drawer_check=False)
    await _wait_until_started(control)
    exp.pause_now(control)
    run = exp.runtitle_safe
    _add_images(run)
    image_dir = Path("apldbio", "sds", "images")

    reset_scpi_count(m)
    running = Experiment.from_running(m)
    assert_no_scpi(m)
    assert running.name == exp.name
    assert not (Path(running._dir_base) / image_dir).exists()

    running = Experiment.from_running(m, include_images=True)
    assert (Path(running._dir_base) / IMAGE).stat().st_size == 300000
    assert not (Path(running._dir_base) / VANISHED_IMAGE).exists()

    _shell(f"rm -f {EXPERIMENTS_DIR}/{run}/{VANISHED_IMAGE}")
    running = Experiment.from_running(m, method="zip", include_images=True)
    assert (Path(running._dir_base) / IMAGE).stat().st_size == 300000

    exp.resume(control)
    await _wait_until_idle(control)

    # Without images, the instrument does not open them, so an unreadable
    # image, which would make a ZIPREAD? of the whole folder fail, does no harm.
    _add_images(run)
    for method in ("zip", "files"):
        uncollected = Experiment.from_uncollected(m, run, method=method)
        assert uncollected.name == exp.name
        assert not (Path(uncollected._dir_base) / image_dir).exists()
    _shell(f"rm -f {EXPERIMENTS_DIR}/{run}/{VANISHED_IMAGE}")
    for method in ("zip", "files"):
        uncollected = Experiment.from_uncollected(m, run, method=method, include_images=True)
        assert (Path(uncollected._dir_base) / IMAGE).stat().st_size == 300000

    with control:
        with control.at_access("Controller"):
            control.compile_eds(run)


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(1800)
async def test_sync_and_stored_runs_with_and_without_images(machine, tmp_path: Path, monkeypatch, caplog):
    m = machine
    control = _machine()
    proto = Protocol([Stage.stepped_ramp(50, 55, 120, n_steps=4, collect=True)], filters=["x1-m4"])
    exp = Experiment(uuid.uuid1().hex, proto, PlateSetup({"s": "A1"}))
    exp.run(control, require_drawer_check=False)
    await _wait_until_started(control)
    exp.pause_now(control)
    run = exp.runtitle_safe
    _add_images(run, vanished=False)
    receipt_path = Path(exp._dir_base) / ".qslib-transfer.json"

    # Force a transfer before checking the receipt for this file.
    (Path(exp._dir_base) / "apldbio/sds/experiment.xml").unlink(missing_ok=True)
    exp.sync_from_machine(m)
    receipt = json.loads(receipt_path.read_text())
    assert receipt["run"] == run and "apldbio/sds/experiment.xml" in receipt["files"]
    assert IMAGE not in receipt["files"]
    assert not (Path(exp._dir_base) / IMAGE).exists()

    # A second sync copies only files the machine now lists as changed.
    seen: list = []
    exp.sync_from_machine(m, progress=lambda *args: seen.append(args))
    after = json.loads(receipt_path.read_text())["files"]
    for path in {args[0] for args in seen}:
        relative = path.split("/", 1)[1]
        assert (
            relative not in receipt["files"]
            or after[relative]["remote_mtime"] != receipt["files"][relative]["remote_mtime"]
        )
    assert "apldbio/sds/experiment.xml" not in {args[0].split("/", 1)[1] for args in seen}
    seen.clear()

    proxy = None
    if m._test_transport == "server":
        # Cut the image download part way; the next sync continues it.
        server = m.server
        proxy = RecordingProxy(server.host, server.port)
        monkeypatch.setattr(m, "_server", ServerClient(proxy.host, proxy.port, server.token, server.timeout))
        proxy.cuts[IMAGE.rsplit("/", 1)[-1]] = 100_000
        with pytest.raises(SyncIncompleteError) as raised:
            exp.sync_from_machine(m, include_images=True)
        assert list(raised.value.failures) == [f"experiments:{run}/{IMAGE}"]
        assert not (Path(exp._dir_base) / IMAGE).exists()
        proxy.calls.clear()

    exp.sync_from_machine(m, include_images=True, progress=lambda *args: seen.append(args))
    if proxy is not None:
        image_name = IMAGE.rsplit("/", 1)[-1]
        ranges = [call["headers"].get("range") for call in proxy.calls if call["path"].endswith(image_name)]
        assert ranges == ["bytes=100000-"]
        m._server = server
        proxy.close()
    assert (Path(exp._dir_base) / IMAGE).stat().st_size == 300000
    assert seen and seen[-1][1] == seen[-1][2]
    assert json.loads(receipt_path.read_text())["files"][IMAGE]["size"] == 300000

    exp.resume(control)
    await _wait_until_idle(control)

    # A local log longer than the instrument's is replaced by the instrument's.
    log_path = Path(exp._dir_base) / "apldbio/sds/messages.log"
    exp.sync_from_machine(m)
    complete = log_path.read_bytes()
    log_path.write_bytes(complete + b"x" * 100)
    reset_scpi_count(m)
    exp.sync_from_machine(m)
    assert_no_scpi(m)
    assert log_path.read_bytes() == complete

    with control:
        with control.at_access("Controller"):
            control.compile_eds(run)

    stored = Experiment.from_machine_storage(m, run)
    assert (Path(stored._dir_base) / IMAGE).stat().st_size == 300000

    # Once the run's folder has gone from experiments:, as when the instrument
    # collects a run itself, a sync updates from the stored EDS file.
    _shell(f"rm -rf {EXPERIMENTS_DIR}/{run}")
    log_path.write_bytes(log_path.read_bytes()[:100])
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="qslib"):
        exp.sync_from_machine(m)
    assert not caplog.records
    assert not receipt_path.exists()
    assert log_path.read_bytes() == (Path(stored._dir_base) / "apldbio/sds/messages.log").read_bytes()
    stored = Experiment.from_machine_storage(m, run, include_images=False)
    assert not (Path(stored._dir_base) / "apldbio" / "sds" / "images").exists()
    assert (Path(stored._dir_base) / "apldbio" / "sds" / "experiment.xml").exists()
    stored = m.load_run_from_storage(run, include_images=False)
    assert not (Path(stored._dir_base) / "apldbio" / "sds" / "images").exists()

    monkeypatch.setattr(qslib.cli, "Machine", lambda *_args, **_kwargs: m)
    for flag, expected in (("--images", True), ("--no-images", False)):
        output = tmp_path / f"copy{flag}.eds"
        result = CliRunner().invoke(qslib.cli.cli, ["copy", TEST_MACHINE, run, "-o", str(output), flag])
        assert result.exit_code == 0, result.output
        with zipfile.ZipFile(output) as saved:
            assert (IMAGE in saved.namelist()) is expected


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(900)
@pytest.mark.parametrize("eds", ["missing", "partial"])
@pytest.mark.parametrize("collected", ["during", "before"])
async def test_sync_while_the_instrument_collects_the_run(machine, monkeypatch, caplog, collected, eds):
    """The instrument's own software may collect a run as soon as it ends: it
    moves the run folder into storage, then writes the EDS file there in
    place.  A sync that meets this, partway or once the folder has moved,
    raises RunBeingCollectedError and leaves the local copy; a sync after
    the EDS file is written ends with its data."""
    m = machine
    control = _machine()
    proto = Protocol([Stage.stepped_ramp(50, 55, 60, n_steps=3, collect=True)], filters=["x1-m4"])
    exp = Experiment(uuid.uuid1().hex, proto, PlateSetup({"s": "A1"}))
    exp.run(control, require_drawer_check=False)
    await _wait_until_idle(control)
    run = exp.runtitle_safe
    moved = []

    def collect():
        with _machine() as c, c.at_access(AccessLevel.Controller):
            c.run_command(f"FIL:MOV EXPERIMENTS:{run} PUBLIC_RUN_COMPLETE:{run}")
            if eds == "partial":
                # The start of an EDS file, as while the instrument is writing it.
                c.write_file(f"public_run_complete:{run}.eds", b"PK\x03\x04" + bytes(1000))
        moved.append(True)

    if collected == "before":
        collect()
    else:
        # Collect the run once the sync has listed the run folder.
        for name in ("read_files", "download_file"):

            def collect_first(*args, _original=getattr(m, name), **kwargs):
                if not moved:
                    collect()
                return _original(*args, **kwargs)

            monkeypatch.setattr(m, name, collect_first)

    local = Path(exp._dir_base)
    before = {path: path.read_bytes() for path in local.rglob("*") if path.is_file()}
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="qslib"):
        with pytest.raises(RunBeingCollectedError, match="sync again later"):
            exp.sync_from_machine(m)
    assert moved
    assert not caplog.records
    assert {path: path.read_bytes() for path in local.rglob("*") if path.is_file()} == before
    monkeypatch.undo()

    with _machine() as z, z.at_access(AccessLevel.Controller):
        z.run_command(f"FIL:ZIP PUBLIC_RUN_COMPLETE:{run}.eds PUBLIC_RUN_COMPLETE:{run}", timeout=120)
    with caplog.at_level(logging.WARNING, logger="qslib"):
        exp.sync_from_machine(m)
    assert not caplog.records

    stored = Experiment.from_machine_storage(m, run, include_images=False)
    files = [path for path in Path(stored._dir_base).rglob("*") if path.is_file()]
    assert files
    for path in files:
        assert (local / path.relative_to(stored._dir_base)).read_bytes() == path.read_bytes()


@requires_machine
def test_sync_of_a_run_in_neither_place_fails_at_once(machine):
    exp = Experiment(uuid.uuid1().hex, Protocol([Stage.hold_at(50, 60)]), PlateSetup({"s": "A1"}))
    start = time.monotonic()
    with pytest.raises(FileNotFoundError):
        exp.sync_from_machine(machine)
    assert time.monotonic() - start < 10


# @pytest.mark.asyncio
# async def test_real_fakeexperiment():
#     exp = Experiment.from_file("tests/test.eds")
#     # We need better sample arrangements:
#     exp.sample_wells["Sample 1"] = ["A7", "A8"]
#     exp.sample_wells["Sample 2"] = ["A9", "A10"]
#     exp.sample_wells["othersample"] = ["B7"]

#     with Machine(TEST_MACHINE) as m:
#         with m.at_access("Controller"):
#             exp._populate_folder(m)


def _wait_for_run_cleanup(timeout: float = 120.0) -> None:
    """The run title clears before the instrument closes its run log."""
    deadline = time.monotonic() + timeout
    with _machine() as m:
        while "experiment" in m.run_command("LOGGer:LIST*").split():
            if time.monotonic() > deadline:
                pytest.fail("The instrument did not close the previous run's log")
            time.sleep(0.5)


async def _wait_until_idle(m: Machine, timeout: float = 1500.0) -> RunStatus:
    """Wait for the machine's run to end, failing rather than waiting forever."""
    deadline = time.monotonic() + timeout
    rs = m.run_status()
    while rs.name != "-":
        if time.monotonic() > deadline:
            pytest.fail(f"Run did not end within {timeout:g} s. Last status: {rs}")
        await asyncio.sleep(1)
        rs = m.run_status()
    _wait_for_run_cleanup()
    return rs


async def _wait_until_started(m: Machine, timeout: float = 300.0) -> None:
    """Wait for the run to reach its first stage; the simulator can stall
    when a run is paused during its pre-run steps."""
    deadline = time.monotonic() + timeout
    while (rs := m.run_status()).stage < 1 or rs.point < 1:
        if time.monotonic() > deadline:
            pytest.fail(f"Run did not start within {timeout:g} s.")
        await asyncio.sleep(0.5)


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(1800)
async def test_real_experiment(machine, caplog):
    proto = Protocol(
        [Stage.stepped_ramp(50, [30, 31, 32, 33, 34, 35], 240, n_steps=10, collect=True)],
        filters=["x1-m4", "x3-m5"],
    )

    exp = Experiment(uuid.uuid1().hex, proto, PlateSetup({"s": "A1"}))

    m = machine

    exp.run(m, require_drawer_check=False)
    await _wait_until_started(m)

    exp.pause_now()

    with pytest.raises(MachineBusyError, match=rf"Machine {TEST_MACHINE}:[^ ]+ is currently busy: .*"):
        exp.run(m)

    exp.sync_from_machine(m)
    assert m.run_status().state == "Paused"

    proto2 = Protocol(
        [
            Stage.stepped_ramp(50, [30, 31, 32, 33, 34, 35], 240, n_steps=10, collect=True),
            Stage.stepped_ramp(30, 50, 120, n_steps=5, collect=True),
        ],
        filters=["x1-m4", "x3-m5"],
    )

    assert proto != proto2
    assert proto != 5

    exp.change_protocol(proto2)

    exp2 = Experiment.from_running(m)

    # assert exp.protocol == exp2.protocol
    assert exp.name == exp2.name

    exp.resume()

    # qslib-server provides a running experiment's status; check it did not fall back.
    reset_scpi_count(m)
    exp.get_status()
    assert_no_scpi(m)

    exp.sync_from_machine(m)

    rs = await _wait_until_idle(m)

    # With no run in progress, the live protocol is not read, and nothing is
    # logged about it.
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="qslib"):
        exp.sync_from_machine(m)
    assert not caplog.records

    exp3 = Experiment.from_machine(m, exp.name)

    assert exp2.name == exp3.name

    rs = m.run_status()

    assert rs.name == "-"

    # The instrument may already have collected the run.
    if exp.runtitle_safe not in m.list_runs_in_storage():
        with m:
            with m.at_access("Controller"):
                m.compile_eds(exp.name)

    exp_from_eds = Experiment.from_machine(m, exp.name)
    assert exp_from_eds.name == exp.name

    with pytest.raises(AlreadyCollectedError):
        m.compile_eds(exp.name)


def _eds_plate_setup(m: Machine, name: str) -> PlateSetup:
    data = m.read_file(f"{name}.eds", context="public_run_complete")
    return PlateSetup.from_xml_string(zipfile.ZipFile(io.BytesIO(data)).read("apldbio/sds/plate_setup.xml"))


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(600)
async def test_real_change_plate_setup(machine):
    m = machine
    proto = Protocol([Stage([Step(60, 50, collect=True)], repeat=2)], filters=["x1-m4"])
    exp = Experiment(uuid.uuid1().hex, proto, PlateSetup({"start": "A1"}))
    # For about 20 s after an earlier run reports idle, the instrument still
    # holds that run's log and refuses to start another (LogExists).
    deadline = time.monotonic() + 120
    while True:
        try:
            exp.run(m, require_drawer_check=False)
            break
        except CommandError as error:
            if "LogExists" not in str(error) or time.monotonic() > deadline:
                raise
            await asyncio.sleep(2)
    name = exp.runtitle_safe
    path = f"experiments:{name}/apldbio/sds/plate_setup.xml"

    direct = _machine()
    with direct.ensured_connection(AccessLevel.Controller):
        direct.run_command(f"FILE:REMOVE {path}")
    with pytest.raises(FileNotFoundError):
        m.get_plate_setup(name)

    # During the run, with no file on the machine: a new document is written.
    exp.change_plate_setup({"running": ["B1", "B2"]}, m)
    assert dict(m.get_plate_setup(name).sample_wells) == {"running": ["B1", "B2"]}
    assert dict(m.get_plate_setup().sample_wells) == {"running": ["B1", "B2"]}
    during = m.read_file(path)
    assert exp._sdspath("plate_setup.xml").read_bytes() == during

    await _wait_until_idle(m, timeout=500)
    # The instrument does not rewrite the file when the run ends.
    assert m.read_file(path) == during

    # Finished, not yet collected: writes the experiment's own plate setup.
    exp.plate_setup = PlateSetup({"finished": ["C1"]})
    exp.change_plate_setup(None, m)
    finished = m.read_file(path)
    assert dict(PlateSetup.from_xml_string(finished).sample_wells) == {"finished": ["C1"]}

    with m:
        with m.at_access(AccessLevel.Controller):
            m.compile_eds(name)
    # Compiling neither rewrites the file nor changes what goes into the EDS.
    assert m.read_file(path) == finished
    assert dict(_eds_plate_setup(m, name).sample_wells) == {"finished": ["C1"]}

    # Collected: the run's folder is still there and is written, but the EDS is not changed.
    exp.change_plate_setup({"collected": ["D1"]}, m)
    assert dict(m.get_plate_setup(name).sample_wells) == {"collected": ["D1"]}
    assert dict(_eds_plate_setup(m, name).sample_wells) == {"finished": ["C1"]}


@requires_machine
def test_change_plate_setup_without_run_folder(machine):
    exp = Experiment(f"absent-{uuid.uuid4().hex[:8]}", plate_setup=PlateSetup({"a": "A1"}))
    if machine._test_transport == "server":
        reset_scpi_count(machine)
        exp.change_plate_setup(None, machine)
        assert dict(machine.get_plate_setup(exp.runtitle_safe).sample_wells) == {"a": ["A1"]}
        assert dict(exp.plate_setup.sample_wells) == {"a": ["A1"]}
        assert_no_scpi(machine)
        return
    before = exp._sdspath("plate_setup.xml").read_bytes()
    with pytest.raises((CommandError, ServerError, OSError)):
        exp.change_plate_setup(None, machine)
    assert exp._sdspath("plate_setup.xml").read_bytes() == before


@requires_machine
def test_block_temp(machine):
    assert machine.block == (False, 25.0)
    assert_no_scpi(machine)


@requires_machine
def test_run_status_idle(machine):
    # The protocol variables the status command asks about do not exist when no
    # run is in progress, and an empty field vanishes from the machine's reply
    # rather than arriving as an empty token, so check every field of the idle
    # status, not just the name.
    rs = machine.run_status()
    assert rs.name == "-"
    assert rs.stage_name == "-1"
    assert rs.stage == -1
    assert rs.cycle == -1
    assert rs.step == -1
    # The machine keeps the last point of the previous run rather than
    # clearing it; with no run title, qslib discards it.
    assert rs.point == -1
    assert rs.state.upper() == "IDLE"
    assert_no_scpi(machine)


@requires_machine
def test_machine_status(machine):
    ms = machine.machine_status()
    assert hasattr(ms, "drawer")
    assert hasattr(ms, "sample_temperatures")
    assert_no_scpi(machine)


@requires_machine
def test_get_running_protocol_no_run(machine):
    with pytest.raises(ValueError, match="Nothing is currently running"):
        machine.get_running_protocol()
    assert_no_scpi(machine)


@requires_machine
def test_get_zone_count(machine):
    z = machine.get_zone_count()
    assert z >= 1
    assert_no_scpi(machine)


@requires_machine
def test_list_runs_in_storage(machine):
    runs = machine.list_runs_in_storage()
    assert isinstance(runs, list)
    assert_no_scpi(machine)


@requires_machine
def test_list_runs_in_storage_exact_name(machine):
    name = "qslibtest-stored-" + uuid.uuid4().hex[:8]
    path = f"public_run_complete:{name}.eds"
    control = _machine()
    with control.ensured_connection(AccessLevel.Controller):
        control.write_file(path, b"placeholder")
    try:
        reset_scpi_count(machine)
        assert machine.list_runs_in_storage(name) == [name]
        assert machine.list_runs_in_storage(f"{name}.eds") == [name]
        assert machine.list_runs_in_storage(f"{name}*") == [name]
        assert machine.list_files(path) == [path]
        assert [entry["path"] for entry in machine.list_files(path, verbose=True, recursive=True)] == [path]
        assert machine.list_runs_in_storage(f"{name}-missing") == []
        assert_no_scpi(machine)
    finally:
        with control.ensured_connection(AccessLevel.Controller):
            control.run_command(f"FILE:REMove -ignoreMissing {path}")


@requires_machine
def test_list_runs_in_storage_verbose(machine):
    runs = machine.list_runs_in_storage(verbose=True)
    assert isinstance(runs, list)
    assert_no_scpi(machine)


@requires_machine
def test_power_status(machine):
    p = machine.power
    assert isinstance(p, bool)
    assert_no_scpi(machine)


@requires_machine
def test_drawer_position(machine):
    d = machine.drawer_position
    assert d in ("Open", "Closed", "Unknown")
    assert_no_scpi(machine)


@requires_machine
def test_block_temperature(machine):
    b = machine.block
    assert isinstance(b, tuple) and len(b) == 2
    assert_no_scpi(machine)


@requires_machine
def test_run_command_help():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        result = m.run_command("HELP?")
        assert isinstance(result, str) and len(result) > 0


_ERROR_REPLIES = [
    ("NOSUCHCMDX?", "UnknownCommand"),
    ("RET $[1+]", "ParseError"),
    ("RET $(NOSUCHCMDX?)", "ParseError"),
]


@requires_machine
@pytest.mark.parametrize(("command", "error"), _ERROR_REPLIES)
def test_error_reply_reaches_its_command(command, error):
    m = _machine()
    with m:
        assert m.run_command("RET first") == "first"
        with pytest.raises(CommandError, match=error):
            m.run_command(command, timeout=10)
        assert m.run_command("RET after") == "after"


@requires_machine
@pytest.mark.parametrize(("command", "error"), _ERROR_REPLIES)
def test_error_reply_reaches_its_command_through_the_server(deployed_server, command, error):
    server = deployed_server.server
    with pytest.raises(ServerError, match=error):
        server.scpi(command, timeout_ms=10000)
    assert server.scpi("RET after") == "after"


@requires_machine
def test_cover_position(machine):
    pos = machine.cover_position
    assert pos in ("Up", "Down", "Unknown", "")
    assert_no_scpi(machine)


@requires_machine
def test_drawer_open_close():
    # Direct only: qslib-server verifies the drawer reaches Open, while the
    # SCPI path's drawer_open() is a bare OPEN with no check.
    m = _machine()
    with m:
        m.drawer_open()
        m.drawer_close(lower_cover=False, check=False)


@requires_machine
def test_cover_lower(machine):
    # Close drawer first, then lower cover
    machine.drawer_close(lower_cover=False, check=False)
    machine.cover_lower(check=False)
    assert_no_scpi(machine)


@requires_machine
def test_run_command_to_bytes():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        result = m.run_command_to_bytes("HELP?")
        assert isinstance(result, bytes) and len(result) > 0


@requires_machine
def test_run_command_bytes_raw():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        result = m.run_command_bytes(b"HELP?")
        assert isinstance(result, bytes) and len(result) > 0


@requires_machine
def test_define_protocol():
    proto = Protocol(
        [Stage.stepped_ramp(50, 60, 120, n_steps=3, collect=True)],
        filters=["x1-m4"],
        name="TestProto",
    )
    m = Machine(
        TEST_MACHINE,
        port=TEST_PORT,
        max_access_level="Controller",
        password=TEST_PASSWORD,
        ssl=TEST_SSL,
    )
    with m:
        m.define_protocol(proto)


@requires_machine
def test_list_files_verbose():
    # list_files is @_ensure_connection-decorated and has no HTTP path,
    # so there is nothing for the server parametrisation to exercise.
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        result = m.list_files("public_run_complete:", verbose=True)
        assert isinstance(result, list)
        # Each entry should be a dict with at least 'path'
        for entry in result:
            assert isinstance(entry, dict)
            assert "path" in entry


@requires_machine
def test_current_run_name_no_run(machine):
    name = machine.current_run_name
    assert name is None
    assert_no_scpi(machine)


@requires_machine
def test_at_access_context_manager():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        initial = m.access_level
        with m.at_access("Controller"):
            assert m.get_access_level()[0] == AccessLevel.Controller
        # After exiting context, should restore previous level
        restored = m.get_access_level()[0]
        assert restored == initial


@requires_machine
def test_closed_session_after_internal_error_leaves_exclusive_access_free():
    """InstrumentServer keeps a session that had an internal error after it is
    closed, until its garbage collector runs; it must not keep Controller."""
    m = _machine()
    with m.ensured_connection(AccessLevel.Controller):
        # FILTer? splits its inputs with the delimiter, and an empty one
        # raises an exception that InstrumentServer reports as an internal error.
        with pytest.raises(CommandError, match="Internal error"):
            m.run_command('FILTer? -delimiter="" -mask=a -inputs=a')
    other = _machine()
    with other.ensured_connection(AccessLevel.Observer):
        with other.at_access(AccessLevel.Controller, exclusive=True):
            assert other.get_access_level()[:2] == (AccessLevel.Controller, True)


@requires_machine
def test_block_setter_off(machine):
    machine.block = False
    on, temp = machine.block
    assert on is False
    assert_no_scpi(machine)


@requires_machine
def test_block_setter_tuple(machine):
    machine.block = (True, 30.0)
    on, temp = machine.block
    assert on is True
    assert abs(temp - 30.0) < 1.0
    # Clean up: turn block off
    machine.block = False
    assert_no_scpi(machine)


@requires_machine
def test_power_cycle(machine):
    original = machine.power
    machine.power = True
    assert machine.power is True
    machine.power = False
    assert machine.power is False
    # Restore
    machine.power = original
    assert_no_scpi(machine)


@requires_machine
def test_get_expfile_list():
    m = Machine(TEST_MACHINE, port=TEST_PORT, password=TEST_PASSWORD, ssl=TEST_SSL)
    with m:
        # This may return an empty list or a list of files
        try:
            result = m.get_expfile_list("*", allow_nomatch=True)
            assert isinstance(result, list)
        except Exception:
            pass  # May fail if no experiment is running


# Names the instrument cannot run, with the step that fails.  The protocol
# definition stores the protocol in variables named after it, which allow only
# letters, digits, "_" and "-"; RP reads number-like and boolean-like arguments
# as numbers and booleans, so the run either finds no protocol or reports the
# protocol under a different name.
UNRUNNABLE_PROTOCOL_NAMES = {
    "my protocol": "define",
    "a.b": "define",
    ".hidden": "define",
    "dollar$x": "define",
    "a(1)": "define",
    "-dash": "define",
    "0123": "run",
    "1e5": "run",
    "infinity": "run",
    "yes": "run",
    "off": "run",
    "INF": "read back",
    "nan": "read back",
    "True": "read back",
}
RUNNABLE_PROTOCOL_NAMES = ["1step", "123", "a-b_c", "été"]


def _short_protocol(name: str) -> Protocol:
    return Protocol([Stage.hold_for(50, 600, 1)], filters=["x1-m4"], name=name)


def _wait_for_first_stage(m: Machine, run_name: str) -> None:
    deadline = time.monotonic() + 60
    while (status := m.run_status()).name != run_name or status.stage < 1:
        if time.monotonic() > deadline:
            pytest.fail(f"Run did not reach stage 1. Last status: {status}")
        time.sleep(1)


def _abort_and_wait_idle(m: Machine, run_name: str, timeout: float = 300.0) -> None:
    """Abort the run once, if it is still running, and wait for its title to clear.

    The abort names the run, so that it cannot reach a later run, and is not
    repeated.  The title stays set while the run thread finishes, which for a
    run that has reached its end includes a wait of up to 180 s for
    acquisitions to complete.
    """
    with m.ensured_connection(AccessLevel.Controller):
        if m.run_status().name == run_name:
            try:
                # Accepts the replies AbortRun can give after aborting the
                # run, as Machine.abort_current_run does.
                m._abort_run(run_name, cleanup_timeout=timeout)
            except CommandError as error:
                # The run is already stopping, and its flag is gone.
                if "NotRunning" not in str(error):
                    raise
        deadline = time.monotonic() + timeout
        while m.current_run_name == run_name:
            if time.monotonic() > deadline:
                pytest.fail(f"Run {run_name} did not finish cleaning up after AbortRun")
            time.sleep(1)
    _wait_for_run_cleanup()


@requires_machine
@pytest.mark.asyncio
async def test_experiment_abort_waits_for_instrument_confirmation(machine):
    control = _machine()
    exp = Experiment("abort" + uuid.uuid4().hex[:8], _short_protocol("abort_confirmation"), PlateSetup({"s": "A1"}))
    exp.run(control, require_drawer_check=False)
    try:
        _wait_for_first_stage(control, exp.runtitle_safe)
        reset_scpi_count(machine)
        exp.abort(machine)
        assert_no_scpi(machine)
        await _wait_until_idle(control, timeout=60)
    finally:
        if control.run_status().name == exp.runtitle_safe:
            _abort_and_wait_idle(control, exp.runtitle_safe)


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(900)
async def test_experiment_stop_returns_before_the_cycle_ends(machine):
    """The instrument replies to StopRun only when the run stops, at the end
    of its current cycle; stopping returns once the stop is requested."""
    control = _machine()
    proto = Protocol([Stage.hold_at(50, 600, 300)], name="stop_long_cycle")
    exp = Experiment("stop" + uuid.uuid4().hex[:8], proto, PlateSetup({"s": "A1"}))
    exp.run(control, require_drawer_check=False)
    try:
        _wait_for_first_stage(control, exp.runtitle_safe)
        reset_scpi_count(machine)
        start = time.monotonic()
        exp.stop(machine)
        assert time.monotonic() - start < 20
        assert_no_scpi(machine)
        with control.ensured_connection(AccessLevel.Observer):
            assert control.run_status().name == exp.runtitle_safe
            assert control.run_command("RET ${RunControl:--}") == "Stopped"
        await _wait_until_idle(control, timeout=700)
    finally:
        if control.run_status().name == exp.runtitle_safe:
            _abort_and_wait_idle(control, exp.runtitle_safe)


@requires_machine
@pytest.mark.timeout(900)
def test_run_overwrites_an_incomplete_run(machine):
    """An aborted run leaves an uncollected folder, which EXP:DELETE refuses
    to remove; overwrite=True must remove it and start the new run."""
    control = _machine()
    name = "ovr" + uuid.uuid4().hex[:8]
    first = Experiment(name, _short_protocol("overwrite_first"), PlateSetup({"s": "A1"}))
    first.run(control, require_drawer_check=False)
    try:
        _wait_for_first_stage(control, name)
    finally:
        _abort_and_wait_idle(control, name)
    try:
        with control.ensured_connection(AccessLevel.Observer):
            assert f"{name}/" in control.run_command("EXP:LIST? -collected=False").split()
        with pytest.raises(AlreadyExistsWorkingError):
            Experiment(name, _short_protocol("overwrite_refused"), PlateSetup({"s": "A1"})).run(
                machine, require_drawer_check=False
            )
        second = Experiment(name, _short_protocol("overwrite_second"), PlateSetup({"s": "A1"}))
        second.run(machine, overwrite=True, require_drawer_check=False)
        _wait_for_first_stage(control, name)
        assert control.get_running_protocol().name == "overwrite_second"
    finally:
        _abort_and_wait_idle(control, name)
        with control.ensured_connection(AccessLevel.Controller):
            control.run_command(f"EXP:REMove -recursive -ignoreMissing <quote>{name}</quote>")


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(900)
async def test_incomplete_overwrite_refuses_a_completed_uncollected_run(machine):
    """A run that completed leaves its folder uncollected in experiments: until
    something collects it; overwrite="incomplete" must keep it, and True removes it."""
    control = _machine()
    name = "ovc" + uuid.uuid4().hex[:8]
    Experiment(
        name, Protocol([Stage.hold_for(50, 5, 1)], filters=["x1-m4"], name="ovc_first"), PlateSetup({"s": "A1"})
    ).run(control, require_drawer_check=False)
    await _wait_until_idle(control)
    try:
        with control.ensured_connection(AccessLevel.Observer):
            [info] = [f for f in control.list_files("", leaf="EXP", verbose=True) if f["path"] == name]
        assert (info["state"], info["collected"]) == ("Completed", False)
        with pytest.raises(AlreadyExistsUncollectedError):
            Experiment(name, _short_protocol("overwrite_refused"), PlateSetup({"s": "A1"})).run(
                machine, overwrite="incomplete", require_drawer_check=False
            )
        with control.ensured_connection(AccessLevel.Observer):
            assert f"{name}/" in control.run_command("EXP:LIST?").split()
        second = Experiment(name, _short_protocol("overwrite_second"), PlateSetup({"s": "A1"}))
        second.run(machine, overwrite=True, require_drawer_check=False)
        _wait_for_first_stage(control, name)
        assert control.get_running_protocol().name == "overwrite_second"
    finally:
        _abort_and_wait_idle(control, name)
        with control.ensured_connection(AccessLevel.Controller):
            control.run_command(f"EXP:REMove -recursive -ignoreMissing <quote>{name}</quote>")


@requires_machine
def test_restart_system_is_refused_during_a_run(machine):
    control = _machine()
    exp = Experiment("rsrun" + uuid.uuid4().hex[:8], _short_protocol("restart_refused"), PlateSetup({"s": "A1"}))
    exp.run(control, require_drawer_check=False)
    try:
        _wait_for_first_stage(control, exp.runtitle_safe)
        with pytest.raises((RuntimeError, ServerError), match="active"):
            machine.restart_system()
        assert control.run_status().name == exp.runtitle_safe
    finally:
        _abort_and_wait_idle(control, exp.runtitle_safe)


@requires_machine
@pytest.mark.asyncio
async def test_experiment_abort_in_the_error_state(machine):
    """With the instrument's error count above zero, its state with no run is
    Error rather than Idle, and an abort still succeeds."""
    control = _machine()
    exp = Experiment("aberr" + uuid.uuid4().hex[:8], _short_protocol("abort_error_state"), PlateSetup({"s": "A1"}))
    exp.run(control, require_drawer_check=False)
    try:
        _wait_for_first_stage(control, exp.runtitle_safe)
        with control.ensured_connection(AccessLevel.Controller):
            control.run_command("ADDValue ErrorCount 1")
        exp.abort(machine)
        await _wait_until_idle(control, timeout=60)
        assert control.run_status().state == "Error"
    finally:
        with control.ensured_connection(AccessLevel.Controller):
            control.run_command("VAR ErrorCount 0")
        if control.run_status().name == exp.runtitle_safe:
            _abort_and_wait_idle(control, exp.runtitle_safe)


@requires_machine
@pytest.mark.timeout(300)
def test_define_protocol_right_after_abort_is_kept():
    """The run title clears before the run deletes its protocol, so a protocol
    of the same name defined at that moment was deleted with it."""
    m = _machine()
    proto = _short_protocol("after_abort")
    run_name = "afterabort" + uuid.uuid4().hex[:8]
    with m.ensured_connection(AccessLevel.Controller):
        m.define_protocol(proto)
        m.run_command_to_ack(f"RP -samplevolume=50 -runmode=standard {proto.name} {run_name}")
        try:
            _wait_for_first_stage(m, run_name)
            m.abort_current_run()
            deadline = time.monotonic() + 60
            while m.current_run_name is not None:
                if time.monotonic() > deadline:
                    pytest.fail("The run title did not clear after AbortRun")
                time.sleep(0.02)
            m.define_protocol(proto)
        finally:
            if m.run_status().name == run_name:
                _abort_and_wait_idle(m, run_name)
        _wait_for_run_cleanup()
        assert proto.name in m.run_command("PROT*").strip('"').split()


@requires_machine
@pytest.mark.timeout(300)
@pytest.mark.parametrize("name,failing_step", UNRUNNABLE_PROTOCOL_NAMES.items())
def test_unrunnable_protocol_name_fails_on_instrument(name, failing_step):
    proto = _short_protocol(name)
    m = _machine()
    with pytest.raises(ValueError, match="cannot be used to run"):
        m.define_protocol(proto)

    # Bypass the check, to confirm the instrument cannot run the name.
    run_name = "names" + uuid.uuid4().hex[:8]
    with m.ensured_connection(AccessLevel.Controller):
        if failing_step == "define":
            with pytest.raises(CommandError):
                m.run_command(proto.to_scpi_string())
            return
        m.run_command(proto.to_scpi_string())
        try:
            rp = f"RP -samplevolume=50 -runmode=standard {name} {run_name}"
            if failing_step == "run":
                with pytest.raises(CommandError, match="NoSuchProtocol"):
                    m.run_command_to_ack(rp)
            else:
                m.run_command_to_ack(rp)
                # Aborting during prerun can interrupt drawer motion and leave it pending.
                _wait_for_first_stage(m, run_name)
                running_name = m.run_command("RET ${Protocol}")
                assert running_name != name
                assert running_name.lower() == name.lower()
        finally:
            if m.run_status().name == run_name:
                _abort_and_wait_idle(m, run_name)


@requires_machine
@pytest.mark.timeout(400)
@pytest.mark.parametrize("name", RUNNABLE_PROTOCOL_NAMES)
def test_runnable_protocol_name_runs_and_reads_back(name):
    m = _machine()
    exp = Experiment("names" + uuid.uuid4().hex[:8], _short_protocol(name), PlateSetup({"s": "A1"}))
    exp.run(m, require_drawer_check=False)
    try:
        with m.ensured_connection(AccessLevel.Observer):
            _wait_for_first_stage(m, exp.runtitle_safe)
            assert m.get_running_protocol().name == name
            assert m.connection.get_running_protocol().name == name
            assert Experiment.from_running(m).protocol.name == name

            # messages.log starts after the RP command, so it has no NEXT RP line.
            msglog = m.read_file(f"experiments:{exp.runtitle_safe}/apldbio/sds/messages.log")
            assert b"NEXT RP" not in msglog
    finally:
        _abort_and_wait_idle(m, exp.runtitle_safe)


@requires_machine
@pytest.mark.asyncio
@pytest.mark.timeout(400)
async def test_ramp_rate_and_stage_label_run_and_read_back(machine):
    m = machine
    stage = Stage([Step(600, 50, ramp_rate=40), Step(30, 50)])
    stage.instrument_label = "Hold (slow) 1"
    proto = Protocol([stage], filters=["x1-m4"], name="ramp_label")
    assert "40% ramp rate" in str(proto)
    exp = Experiment("ramplabel" + uuid.uuid4().hex[:8], proto, PlateSetup({"s": "A1"}))
    # For about 20 s after an earlier run reports idle, the instrument still
    # holds that run's log and refuses to start another (LogExists).
    deadline = time.monotonic() + 120
    while True:
        try:
            exp.run(m, require_drawer_check=False)
            break
        except CommandError as error:
            if "LogExists" not in str(error) or time.monotonic() > deadline:
                raise
            await asyncio.sleep(2)
    try:
        _wait_for_first_stage(m, exp.runtitle_safe)
        running = m.get_running_protocol()
        assert running.stages[0].instrument_label == "Hold (slow) 1"
        assert [step.ramp_rate for step in running.stages[0].steps] == [40, 100]
        assert "40% ramp rate" in str(running)
    finally:
        _abort_and_wait_idle(_machine(), exp.runtitle_safe)


@requires_machine
def test_real_error_state(machine, monkeypatch):
    """An instrument in the Error state refuses runs with MachineInErrorError,
    listing its error log.  The Error state is set the way the instrument's
    own error handlers set it, by publishing a Fatal entry on the Error topic
    and counting it in ErrorCount, and is cleared by resetting the count.
    Many warnings follow it, so that it is not among the last 100 entries.
    The entries, marked as a qslib test, stay in the instrument's
    errorhistory.log, which keeps entries for a year."""
    text = f"qslib test {uuid.uuid1().hex}: simulated fault"
    warnings = 150
    direct = _machine()
    with direct, direct.at_access(AccessLevel.Controller):
        direct.run_command(f'PUBLish Error "-severity=Fatal -subsystem=Systems -id=0x0000" "-text=\'{text}\'"')
        direct.run_command("ADDValue ErrorCount 1")
        for i in range(warnings):
            direct.run_command(
                f'PUBLish Error "-severity=Warning -subsystem=Systems -id=0x0001" "-text=\'qslib test warning {i}\'"'
            )
    try:
        with direct:
            assert direct.run_status().state == "Error"

        reset_scpi_count(machine)
        recent = machine.errors()
        assert len(recent) == 100 and not any(e.fatal for e in recent[-warnings:])
        assert recent[-1].text == f"qslib test warning {warnings - 1}"
        entry = [e for e in machine.errors(limit=None) if e.text == text][-1]
        assert entry.fatal and entry.subsystem == "Systems" and entry.timestamp is not None

        if machine.backend == "qslib":
            status = machine.server.instrument_status()
            assert status["error_count"] >= 1
            assert 1 <= len(status["fatal_errors"]) <= 10
            assert all(e["severity"] == "Fatal" for e in status["fatal_errors"])
            assert status["fatal_errors"][-1]["text"] == text
            assert len(json.dumps(status)) < 20_000

        exp = Experiment(uuid.uuid1().hex, Protocol([Stage.hold_at(50, 60)]), PlateSetup({"s": "A1"}))
        with pytest.raises(MachineInErrorError, match="is in the Error state") as raised:
            exp.run(machine, require_drawer_check=False)
        assert not isinstance(raised.value, MachineBusyError)
        assert raised.value.current.state == "Error"
        assert any(e.fatal and e.text == text for e in raised.value.errors)
        assert text in str(raised.value)
        assert exp.runstate == "INIT"
        assert_no_scpi(machine)

        if machine.backend == "scpi":
            monkeypatch.setattr(qslib.cli, "Machine", lambda *_args, **_kwargs: _machine())
            result = CliRunner().invoke(qslib.cli.cli, ["machine-status", TEST_MACHINE])
            assert result.exit_code == 0, result.output
            assert "is Error." in result.output
            assert text in result.output
            assert "Run -." not in result.output
    finally:
        with direct, direct.at_access(AccessLevel.Controller):
            direct.run_command("VAR ErrorCount 0")
    with direct:
        assert direct.run_status().state == "Idle"
    if machine.backend == "qslib":
        status = machine.server.instrument_status()
        assert status["error_count"] == 0 and status["fatal_errors"] == []
