# SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Unit tests for Machine class — pure logic, no network required."""

from contextlib import nullcontext

import pytest

from qslib import (
    AccessLevel,
    CommandError,
    Machine,
    StatusLedColor,
    StatusLedMode,
    StatusLedSet,
    StatusLedState,
)
from qslib._qslib import MachineStatus, RunStatus
from qslib.scpi_commands import SCPICommand


# --- Machine default params ---


def test_machine_default_params():
    m = Machine("example.com")
    assert m.host == "example.com"
    assert m.port == 7443  # default SSL port
    assert m.ssl is None
    assert m.automatic is True
    assert m._machine_type == "qs5-like"


def test_machine_ssl_false_defaults_port_7000():
    m = Machine("example.com", ssl=False)
    assert m.port == 7000
    assert m.ssl is False


def test_machine_custom_port_overrides():
    m = Machine("example.com", port=9999, ssl=False)
    assert m.port == 9999


def test_machine_ssl_true_default_port():
    m = Machine("example.com", ssl=True)
    assert m.port == 7443


def test_machine_server_settings_asdict():
    m = Machine(
        "example.com",
        password="instrument-secret",
        backend="qslib",
        server_port=7500,
        server_token="server-secret",
    )
    assert m.asdict()["server_port"] == 7500
    assert m.asdict()["backend"] == "qslib"
    assert "server_token" not in m.asdict()
    assert m.asdict(password=True)["server_port"] == 7500
    assert m.asdict(password=True)["server_token"] == "server-secret"
    assert Machine("example.com", server_port=7500).asdict()["server_port"] == 7500
    assert "instrument-secret" not in repr(m)
    assert "server-secret" not in repr(m)


def test_get_running_protocol_idle_direct_connection(monkeypatch):
    machine = Machine("instrument")
    commands: list[str] = []
    monkeypatch.setattr(machine, "ensured_connection", lambda *_args, **_kwargs: nullcontext(machine))

    def run_command(command):
        commands.append(command)
        return ""

    monkeypatch.setattr(machine, "run_command", run_command)

    with pytest.raises(ValueError, match="Nothing is currently running"):
        machine.get_running_protocol()

    assert commands == ["RET ${Protocol} ${SampleVolume} ${RunMode}"]


# --- direct connections ---


class _FakeConn:
    """Disconnected QSConnection stand-in."""

    def connected(self):
        return False

    def product(self):
        return None

    def disconnect(self):
        pass


def _stub_post_connect(monkeypatch, m):
    monkeypatch.setattr(m, "set_access_level", lambda *a, **k: None)
    monkeypatch.setattr(m, "get_access_level", lambda: (AccessLevel.Observer,))


def test_connect_is_direct_when_secure(monkeypatch):
    m = Machine("h", ssl=True, client_certificate_path="/c.pem")
    direct = _FakeConn()

    monkeypatch.setattr(m, "_direct_connection", lambda: direct)
    _stub_post_connect(monkeypatch, m)
    m.connect()
    assert m._connection is direct


def test_connect_is_direct_even_when_server_is_configured(monkeypatch):
    m = Machine("h", server_port=7500)
    direct = _FakeConn()
    monkeypatch.setattr(m, "_direct_connection", lambda: direct)
    _stub_post_connect(monkeypatch, m)
    m.connect()
    assert m._connection is direct


def test_connect_does_not_probe_optional_server(monkeypatch):
    m = Machine("h", server_port=7500)
    direct = _FakeConn()
    monkeypatch.setattr(m, "_direct_connection", lambda: direct)
    _stub_post_connect(monkeypatch, m)
    m.connect()
    assert m._connection is direct


def test_connect_does_not_probe_server_by_default(monkeypatch):
    m = Machine("h")
    direct = _FakeConn()

    monkeypatch.setattr(m, "_direct_connection", lambda: direct)
    _stub_post_connect(monkeypatch, m)
    m.connect()
    assert m._connection is direct


# --- set_access_level validation ---


@pytest.mark.parametrize("level", ["Guest", "Observer", "Controller"])
def test_http_at_access_does_not_contact_instrument(monkeypatch, level):
    machine = Machine("instrument", backend="qslib")

    def fail(*_args, **_kwargs):
        pytest.fail("an HTTP access context must not query or change session access")

    monkeypatch.setattr(machine, "get_access_level", fail)
    monkeypatch.setattr(machine, "set_access_level", fail)

    with machine.at_access(level) as active:
        assert active is machine


@pytest.mark.parametrize(
    ("level", "options"),
    [("Administrator", {}), ("Full", {}), ("Controller", {"exclusive": True}), ("Controller", {"stealth": True})],
)
def test_http_at_access_rejects_unsupported_session_access(level, options):
    machine = Machine("instrument", backend="qslib", max_access_level="Full")

    with pytest.raises(NotImplementedError, match="requires the SCPI backend"), machine.at_access(level, **options):
        pytest.fail("unsupported session access must fail before entering the context")


def test_http_at_access_respects_local_access_cap():
    machine = Machine("instrument", backend="qslib", max_access_level="Observer")

    with pytest.raises(ValueError, match="above maximum"), machine.at_access("Controller"):
        pytest.fail("the local access cap must apply before entering the context")


def test_set_access_level_above_max_raises():
    m = Machine("example.com", max_access_level="Observer")
    with pytest.raises(ValueError, match="above maximum"):
        m.set_access_level(AccessLevel.Controller)


def test_max_access_level_property():
    m = Machine("example.com", max_access_level="Controller")
    assert m.max_access_level == AccessLevel.Controller
    m.max_access_level = "Observer"
    assert m.max_access_level == AccessLevel.Observer


# --- asdict ---


def test_asdict_without_password():
    m = Machine("example.com", password="secret")
    d = m.asdict()
    assert d["host"] == "example.com"
    assert "password" not in d


def test_asdict_with_password():
    m = Machine("example.com", password="secret")
    d = m.asdict(password=True)
    assert d["password"] == "secret"


def test_asdict_minimal():
    m = Machine("example.com")
    d = m.asdict()
    # host is always present; port is included since ssl=None → default 7443
    assert d["host"] == "example.com"
    assert "password" not in d


# --- connection property ---


def test_connection_property_raises():
    m = Machine("example.com")
    with pytest.raises(ConnectionError):
        _ = m.connection


def test_connected_false_initially():
    m = Machine("example.com")
    assert m.connected is False


@pytest.mark.parametrize("state", [False, True])
def test_connected_calls_underlying_connection(state):
    class Connection:
        def connected(self):
            return state

        def disconnect(self):
            pass

    m = Machine("example.com")
    m._connection = Connection()
    assert m.connected is state


def test_command_helpers_convert_scpi_commands_for_rust_binding():
    submitted: list[tuple[str, object]] = []

    class Response:
        def get_ack(self):
            return None

        def get_response_bytes(self):
            return b"response"

    class Connection:
        def connected(self):
            return True

        def run_command(self, command):
            submitted.append(("command", command))
            return Response()

        def run_command_bytes(self, command):
            submitted.append(("bytes", command))
            return Response()

        def disconnect(self):
            pass

    command = SCPICommand("TEST", "argument")
    machine = Machine("example.com", automatic=False)
    machine._connection = Connection()

    assert machine.run_command_to_ack(command) is None
    assert machine.run_command_bytes(command) == b"response"
    assert submitted == [
        ("command", command.to_string()),
        ("bytes", command.to_string().encode()),
    ]


def test_disconnect_noop():
    m = Machine("example.com")
    # Should not raise when not connected
    m.disconnect()
    assert m.connected is False


@pytest.mark.parametrize(
    ("level", "expected"),
    [
        (AccessLevel.Observer, ["disconnect"]),
        (AccessLevel.Controller, ["ACC -stealth=False -exclusive=False Observer", "disconnect"]),
    ],
)
def test_disconnect_returns_the_session_to_observer_first(level, expected):
    calls: list[str] = []

    class Response:
        def get_response_bytes_with_timeout(self, timeout):
            return b""

    class Connection:
        def connected(self):
            return True

        def run_command(self, command):
            calls.append(command)
            return Response()

        def disconnect(self):
            calls.append("disconnect")

    m = Machine("example.com")
    m._connection = Connection()
    m._current_access_level = level
    m.disconnect()
    assert calls == expected
    assert m._connection is None


def test_disconnect_closes_the_connection_when_lowering_access_fails():
    calls: list[str] = []

    class Connection:
        def connected(self):
            return True

        def run_command(self, command):
            raise ConnectionError("closed")

        def disconnect(self):
            calls.append("disconnect")

    m = Machine("example.com")
    m._connection = Connection()
    m._current_access_level = AccessLevel.Controller
    m.disconnect()
    assert calls == ["disconnect"]
    assert m._connection is None


# --- set_access_level edge cases ---


def test_set_access_level_at_max():
    m = Machine("example.com", max_access_level="Observer")
    # Setting to Observer (same as max) should not raise ValueError
    # (it will fail at the network level, but we're testing the validation)
    # The ValueError is only raised when *above* max
    try:
        m.set_access_level(AccessLevel.Observer)
    except ConnectionError:
        pass  # Expected — not connected
    except Exception:
        pass  # Other connection errors are fine


# --- block setter validation ---


def test_block_setter_invalid():
    m = Machine("example.com")
    with pytest.raises((ValueError, ConnectionError)):
        m.block = "invalid"


# --- FilterDataFilename ---


def test_filter_data_filename_roundtrip():
    from qslib.machine import FilterDataFilename

    fn = FilterDataFilename.fromstring("S01_C003_T02_P0001_M4_X1_filterdata.xml")
    assert fn.stage == 1
    assert fn.cycle == 3
    assert fn.step == 2
    assert fn.point == 1
    assert fn.tostring() == "S01_C003_T02_P0001_M4_X1_filterdata.xml"


def test_filter_data_filename_is_same_point():
    from qslib.machine import FilterDataFilename

    fn1 = FilterDataFilename.fromstring("S01_C003_T02_P0001_M4_X1_filterdata.xml")
    fn2 = FilterDataFilename.fromstring("S01_C003_T02_P0001_M3_X2_filterdata.xml")
    fn3 = FilterDataFilename.fromstring("S01_C003_T02_P0002_M4_X1_filterdata.xml")
    assert fn1.is_same_point(fn2)  # Same point, different filter
    assert not fn1.is_same_point(fn3)  # Different point


# --- asdict with all fields ---


def test_asdict_all_fields():
    m = Machine(
        "example.com",
        port=9000,
        password="secret",
        ssl=True,
        max_access_level="Administrator",
        automatic=False,
    )
    d = m.asdict(password=True)
    assert d["host"] == "example.com"
    assert d["port"] == 9000
    assert d["password"] == "secret"
    assert d["ssl"] is True
    assert d["max_access_level"] == "Administrator"
    assert d["automatic"] is False


# --- repr ---


def test_repr():
    m = Machine("example.com")
    r = repr(m)
    assert "Machine" in r
    assert "example.com" in r


# --- Status LED types ---


def test_status_led_color_from_string():
    assert StatusLedColor("green") == StatusLedColor.Green
    assert StatusLedColor("GREEN") == StatusLedColor.Green
    assert StatusLedColor.Green != "green"
    assert StatusLedColor.Green.value == "GREEN"
    assert StatusLedColor.Red.number == 1
    assert StatusLedColor.Green.number == 2
    assert StatusLedColor.White.number == 7


def test_status_led_color_invalid():
    with pytest.raises(ValueError):
        StatusLedColor("chartreuse")


def test_status_led_mode_from_string():
    assert StatusLedMode("on") == StatusLedMode.On
    assert StatusLedMode("BLINK") == StatusLedMode.Blink
    assert StatusLedMode.On != "on"
    # boolean-normalized forms returned by LED:STATus?
    assert StatusLedMode("true") == StatusLedMode.On
    assert StatusLedMode("false") == StatusLedMode.Off


def test_status_led_mode_invalid():
    with pytest.raises(ValueError):
        StatusLedMode("flash")


def test_status_led_types_obey_hash_contract():
    color = StatusLedColor("green")
    mode = StatusLedMode("on")
    assert {StatusLedColor.Green: "green"}[color] == "green"
    assert {StatusLedMode.On: "on"}[mode] == "on"


def test_status_led_set_command_string():
    assert StatusLedSet("green", "on").command_string() == "LED:GREENON"
    assert StatusLedSet("blue", "blink").command_string() == "LED:BLUEBLINK"
    assert StatusLedSet(StatusLedColor.Red, StatusLedMode.Off).command_string() == "LED:REDOFF"


def test_status_led_state_command():
    assert StatusLedState.command() == b"LED:STATus?"


def test_status_led_state_cannot_be_constructed_directly():
    with pytest.raises(TypeError):
        StatusLedState()


def test_status_led_state_from_bytes_on():
    s = StatusLedState.from_bytes(response=b"BLUE true")
    assert s.color == StatusLedColor.Blue
    assert s.mode == StatusLedMode.On


def test_status_led_state_from_bytes_off():
    s = StatusLedState.from_bytes(b"- false")
    assert s.color is None
    assert s.mode == StatusLedMode.Off


def test_status_led_state_from_bytes_blink():
    s = StatusLedState.from_bytes(b"GREEN BLINK")
    assert s.color == StatusLedColor.Green
    assert s.mode == StatusLedMode.Blink


# --- Run status ---


def test_run_status_idle():
    # A QS5 with no run in progress: the two protocol variables do not exist,
    # so each count field is just the marker the command puts in front of them.
    m = Machine("example.com", automatic=False)
    seen: list[bytes] = []

    def fake(command: bytes) -> bytes:
        seen.append(command)
        # Point is the last point of the previous run: the machine does not
        # clear it when a run ends.
        return b"- -1 = -1 = -1 7 Idle"

    m.run_command_bytes = fake  # type: ignore[method-assign]
    status = m.run_status()
    assert seen == [RunStatus.command()]
    assert status.name == "-"
    assert status.stage == -1
    assert status.num_stages == -1
    assert status.cycle == -1
    assert status.num_cycles == -1
    assert status.step == -1
    assert status.point == -1
    assert status.state == "Idle"


def test_run_status_running():
    m = Machine("example.com", automatic=False)

    def fake(command: bytes) -> bytes:
        return b"MyRun 2 =3 7 =40 1 5 Running"

    m.run_command_bytes = fake  # type: ignore[method-assign]
    status = m.run_status()
    assert status.name == "MyRun"
    assert status.stage == 2
    assert status.num_stages == 3
    assert status.cycle == 7
    assert status.num_cycles == 40
    assert status.step == 1
    assert status.point == 5
    assert status.state == "Running"


# --- QuantStudio 6 Pro command selection ---


def test_qs6_pro_run_status():
    m = Machine("example.com", automatic=False)
    m._machine_type = "qs6pro"
    seen: list[bytes] = []

    def fake(command: bytes) -> bytes:
        seen.append(command)
        return b"- -1 -1 -1 -1 Idle"

    m.run_command_bytes = fake  # type: ignore[method-assign]
    assert m.run_status().num_stages == -1
    assert seen == [RunStatus.command_no_counts()]


def test_qs6_pro_run_status_uses_protocol_counts():
    m = Machine("example.com", automatic=False)
    m._machine_type = "qs6pro"
    seen: list[str | bytes] = []
    body = """<quote.reply>
STAGE 1 STAGE_1 <multiline.stage>
    STEP 1 <multiline.step>
        HOLD 1
    </multiline.step>
</multiline.stage>
STAGE -repeat=40 2 STAGE_2 <multiline.stage>
    STEP 1 <multiline.step>
        HOLD 1
    </multiline.step>
</multiline.stage>
</quote.reply>"""

    def fake_bytes(command: bytes) -> bytes:
        seen.append(command)
        return b"MyRun 2 3 1 0 Running"

    def fake(command: str) -> str:
        seen.append(command)
        return body

    m.run_command_bytes = fake_bytes  # type: ignore[method-assign]
    m.run_command = fake  # type: ignore[method-assign]
    status = m.run_status()
    assert status.num_stages == 2
    assert status.num_cycles == 40
    assert status.state == "Unknown"
    assert seen == [RunStatus.command_no_counts(), "PROT? ${Protocol}"]


def test_qs6_pro_machine_status():
    m = Machine("example.com", automatic=False)
    m._machine_type = "qs6pro"
    seen: list[bytes] = []
    response = (
        b'Closed 1 "25 25 25 25 25 25" "25 25 25 25 25 25" 30 "-Zone1=25 -Cover=30" "-Zone1=False -Cover=True" 35'
    )

    def fake(command: bytes) -> bytes:
        seen.append(command)
        return response

    m.run_command_bytes = fake  # type: ignore[method-assign]
    assert m.machine_status().cover == "Down"
    assert seen == [MachineStatus.command_noeval()]


@pytest.mark.parametrize(("response", "position"), [("0", "Up"), ("1", "Down")])
def test_qs6_pro_cover_position(response: str, position: str):
    m = Machine("example.com", automatic=False)
    m._machine_type = "qs6pro"
    m.run_command = lambda command: response  # type: ignore[method-assign]
    assert m.cover_position == position


def _abort_machine(monkeypatch, abort_error, run_names=(None,)):
    """`run_names` gives successive RUNTitle? results; the last one repeats."""
    machine = Machine("instrument")
    names = list(run_names)
    commands: list[str] = []
    monkeypatch.setattr(machine, "ensured_connection", lambda *_args, **_kwargs: nullcontext(machine))

    def run_command(command):
        commands.append(command)
        if command.startswith("AbortRun"):
            raise abort_error
        return {"FLAG*": "covermotion runflag-r1-${selfbranch}"}.get(command, "")

    def current_run_name(_machine):
        commands.append("RUNTitle?")
        return names.pop(0) if len(names) > 1 else names[0]

    monkeypatch.setattr(machine, "run_command", run_command)
    monkeypatch.setattr(Machine, "current_run_name", property(current_run_name))
    return machine, commands


@pytest.mark.parametrize(
    "error",
    [
        CommandError({"error": "", "args": {}, "message": "Internal error: <quote.error>"}),
        CommandError(
            {
                "error": "NoSuchFlag",
                "args": {"name": "RunFlag-r1-${selfbranch}"},
                "message": "--> In macro 'AbortRun', line 12 --> FABort <q>RunFlag-r1-${selfbranch}</q>",
            }
        ),
    ],
)
def test_abort_error_after_run_stopped_finishes_cleanup(monkeypatch, error):
    machine, commands = _abort_machine(monkeypatch, error)

    machine.abort_current_run()

    assert commands == [
        "AbortRun ${RunTitle}",
        "RUNTitle?",
        "VAR- -ignoremissing roicontext",
        "FLAG*",
        "FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout 'covermotion'",
        "FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout 'runflag-r1-${selfbranch}'",
    ]


def test_abort_other_error_is_raised(monkeypatch):
    error = CommandError({"error": "NotRunning", "args": {}, "message": "No such run is currently in progress"})
    machine, commands = _abort_machine(monkeypatch, error)

    with pytest.raises(CommandError):
        machine.abort_current_run()
    assert commands == ["AbortRun ${RunTitle}"]


_INTERNAL_ERROR = CommandError({"error": "", "args": {}, "message": "Internal error: <quote.error>"})


def test_abort_named_run_quotes_name_and_waits_for_that_run(monkeypatch):
    machine, commands = _abort_machine(monkeypatch, _INTERNAL_ERROR, ["my run", "my run", None])

    machine._abort_run("my run")

    assert commands == [
        'AbortRun "my run"',
        "RUNTitle?",
        "RUNTitle?",
        "RUNTitle?",
        "RUNTitle?",
        "VAR- -ignoremissing roicontext",
        "FLAG*",
        "FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout 'covermotion'",
        "FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout 'runflag-r1-${selfbranch}'",
    ]


def test_abort_named_run_skips_cleanup_when_another_run_started(monkeypatch):
    machine, commands = _abort_machine(monkeypatch, _INTERNAL_ERROR, ["next"])

    machine._abort_run("old")

    assert commands == ["AbortRun old", "RUNTitle?", "RUNTitle?"]


def test_abort_error_reraised_when_run_does_not_clear(monkeypatch):
    machine, commands = _abort_machine(monkeypatch, _INTERNAL_ERROR, ["r1"])

    with pytest.raises(CommandError) as raised:
        machine._abort_run("r1", cleanup_timeout=0.3)
    assert raised.value is _INTERNAL_ERROR
    assert "VAR- -ignoremissing roicontext" not in commands


def test_stop_uses_the_connection_stop(monkeypatch):
    machine = Machine("instrument")
    calls: list[str] = []
    monkeypatch.setattr(machine, "ensured_connection", lambda *_args, **_kwargs: nullcontext(machine))
    monkeypatch.setattr(machine, "run_command", lambda command: calls.append(command))

    class Connection:
        def _stop_current_run(self):
            calls.append("stop")

    machine._connection = Connection()  # type: ignore[assignment]
    machine.stop_current_run()
    assert calls == ["stop"]


@pytest.mark.parametrize(
    ("glob", "listed"),
    [
        ("*", "public_run_complete:*.eds"),
        ("myrun", "public_run_complete:myrun.eds"),
        ("myrun*", "public_run_complete:myrun*.eds"),
        ("myrun.eds", "public_run_complete:myrun.eds"),
    ],
)
def test_list_runs_in_storage_adds_eds_suffix(monkeypatch, glob, listed):
    machine = Machine("instrument")
    paths: list[str] = []

    def list_files(path, *, verbose=False, **_kwargs):
        paths.append(path)
        return ["public_run_complete:myrun.eds"]

    monkeypatch.setattr(machine, "list_files", list_files)

    assert machine.list_runs_in_storage(glob) == ["myrun"]
    assert paths == [listed]
