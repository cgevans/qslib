# SPDX-FileCopyrightText: 2021 - 2023 Constantine Evans <qslib@mb.costi.net>
#
# SPDX-License-Identifier: EUPL-1.2

from __future__ import annotations

import base64
import io
import logging
import random
import re
import shlex
import time
import zipfile
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import wraps
from math import isfinite
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Callable, Generator, Literal, Mapping, Sequence, TypedDict, cast, overload

from . import _machine_server, _server_deployment, _transfer
from ._qslib import (
    QSConnection,
    CommandError,
    CommandResponseError,
    DisconnectedBeforeResponse,
    ErrorLogEntry,
    MachineStatus,
    RunStatus,
    StatusLedColor,
    StatusLedMode,
    StatusLedSet,
    StatusLedState,
)
from ._util import ACQUISITION_IMAGE_DIR, _unwrap_tags, in_folder
from .data import FilterSet
from .protocol import Protocol, check_runnable_protocol_name
from .scpi_commands import (
    AccessLevel,
    ArgList,
    NoMatch,
    SCPICommand,
    quote_string_if_needed,
    specialize_command_error,
)
from .server import DEFAULT_SERVER_PORT, ProgressCallback, ServerClient, ServerError, ServerUnavailable

if TYPE_CHECKING:
    DrawerPosition = Literal["Open", "Closed", "Unknown"]
    CoverPosition = Literal["Up", "Down", "Unknown", ""]
    from .plate_setup import PlateSetup
    from .timing import TimingProfile
else:
    # At runtime these are plain ``str``. The precise ``Literal`` types above are
    # only for static checkers: resolving a live ``Literal`` return annotation
    # crashes jedi (IPython's completer), which breaks tab-completion on
    # ``Machine`` instances entirely.
    DrawerPosition = str
    CoverPosition = str


class FileListInfo(TypedDict, total=False):
    """Information about a file when verbose=True"""

    path: str
    type: str
    size: int
    mtime: datetime
    atime: datetime
    ctime: datetime
    state: str
    collected: bool


def _parse_access_level(response: str) -> tuple[AccessLevel, bool, bool]:
    """Parse an ``ACC?`` response."""
    args = ArgList.from_string(response)
    opts = args.opts

    if "level" in opts:
        level = AccessLevel(str(opts["level"]))
    elif len(args.args) == 1:
        level = AccessLevel(str(args.args[0]))
    else:
        raise ValueError(response)
    exclusive = str(opts.get("exclusive", False)).lower() == "true"
    stealth = str(opts.get("stealth", False)).lower() == "true"
    return level, exclusive, stealth


class AlreadyCollectedError(Exception): ...


class RunNotFinishedError(Exception): ...


@dataclass(frozen=True, order=True, eq=True)
class FilterDataFilename:
    filterset: FilterSet
    stage: int
    cycle: int
    step: int
    point: int

    @classmethod
    def fromstring(cls, x: str) -> FilterDataFilename:
        s = re.search(r"S(\d+)_C(\d+)_T(\d+)_P(\d+)_M(\d)_X(\d)_filterdata.xml$", x)
        if s is None:
            raise ValueError
        return cls(
            FilterSet.fromstring(f"x{s[6]}-m{s[5]}"),
            int(s[1]),
            int(s[2]),
            int(s[3]),
            int(s[4]),
        )

    def tostring(self) -> str:
        return (
            f"S{self.stage:02}_C{self.cycle:03}_T{self.step:02}_P{self.point:04}"
            f"_M{self.filterset.em}_X{self.filterset.ex}_filterdata.xml"
        )

    def is_same_point(self, other: FilterDataFilename) -> bool:
        return (
            (self.stage == other.stage)
            and (self.cycle == other.cycle)
            and (self.step == other.step)
            and (self.point == other.point)
        )


log = logging.getLogger(__name__)

#: Default wait in seconds for one ``ZIPREAD?`` reply.  The instrument builds
#: the whole archive before it replies.
ZIPREAD_TIMEOUT = 600.0

#: Most file names that experiment downloads put in one ``ZIPREAD?``.  The
#: instrument compares every file in the folder with every name, and writes
#: each command, names and all, into the log of a run in progress.
ZIPREAD_MAX_NAMES = 1000

#: Number of ``READ?`` commands that :meth:`Machine.read_files` sends before
#: collecting their replies.  Several hundred sent at once have timed out.
READ_GROUP_SIZE = 64

# qslib-server allows each instrument command of a control request 30 s, and
# one request may run several.
_SERVER_REQUEST_TIMEOUT = 120.0


if TYPE_CHECKING:  # pragma: no cover
    import matplotlib.pyplot as plt  # noqa: F401

    from .experiment import Experiment


def _missing_filename(error: CommandError) -> str | None:
    """The path that an instrument error reports as not existing, if any.

    *LLM-written.*
    """
    info = error.args[0] if error.args and isinstance(error.args[0], dict) else {}
    args = info.get("args")
    if info.get("error") != "IOError" or not isinstance(args, dict):
        return None
    if args.get("message") != "No such file or directory":
        return None
    return str(args.get("filename", ""))


def _is_missing_directory(error: CommandError, path: str) -> bool:
    """Check whether the missing path in a ``ZIPREAD?`` error ends with the directory path.

    *LLM-written.*
    """
    filename = _missing_filename(error)
    if filename is None:
        return False
    name = path.rstrip("/").rsplit(":", 1)[-1].lstrip("/")
    return filename.rstrip("/").endswith("/" + name)


def _unquote_reply(reply: bytes, encoding: Literal["base64", "plain"] = "base64") -> bytes:
    """Unwrap a ``READ?`` reply and decode its contents if base64 was requested.

    *LLM-written.*
    """
    if not reply.startswith(b"<quote>\n") or not reply.endswith(b"</quote>"):
        raise ValueError("Unexpected reply format: expected <quote>...</quote>")
    content = reply[8:-8]
    return base64.decodebytes(content) if encoding == "base64" else content


def _files_in_listing(
    listing: Sequence[FileListInfo], path: str, *, include_images: bool
) -> list[tuple[FileListInfo, str]]:
    """Pair each file with its slash-separated path relative to the directory.

    *LLM-written.*

    Skip acquisition images if ``include_images`` is false.
    """
    prefix = path.strip('"').rstrip("/") + "/"
    files = []
    for entry in listing:
        if entry.get("type") == "folder" or not entry["path"].startswith(prefix):
            continue
        relative = entry["path"][len(prefix) :]
        if ".." in relative.split("/") or (not include_images and in_folder(relative, ACQUISITION_IMAGE_DIR)):
            continue
        files.append((entry, relative))
    return files


def _quoted_path(path: str) -> str:
    if path.startswith('"') and path.endswith('"'):
        return path
    return quote_string_if_needed(path)


_SAFE_LOG_NAME = re.compile(r"^[A-Za-z0-9_ \-\.()]+$")


def _checked_log_name(name: str | bytes) -> str:
    if isinstance(name, bytes):
        name = name.decode()

    if not _SAFE_LOG_NAME.match(name):
        raise ValueError(
            f"Experiment name {name!r} contains characters not safe for remote eval. "
            f"Only alphanumeric, spaces, hyphens, underscores, dots, and parentheses are allowed."
        )
    return name


def _ensure_connection(level: AccessLevel = AccessLevel.Observer, *, http: Callable[..., Any] | None = None) -> Any:
    def wrap(func):
        @wraps(func)
        def wrapped(m: Machine, *args: Any, **kwargs: Any) -> Any:
            if m.backend == "qslib":
                if http is None:
                    raise NotImplementedError(f"{func.__name__} requires the SCPI backend")
                m._require_access_cap(level)
                return http(m, *args, **kwargs)
            if m.automatic:
                with m.ensured_connection(level):
                    return func(m, *args, **kwargs)
            return func(m, *args, **kwargs)

        return wrapped

    return wrap


@dataclass(init=False)
class Machine:
    """A QuantStudio connection.

    *Partly LLM-written.*

    See :ref:`transports` for backend, port, and TLS settings. The TLS options
    below apply only to direct SCPI, not to qslib-server's HTTP connection.

    Parameters
    ----------
    host
        Machine host name or IP address.
    password : str or None, optional
        InstrumentServer password for direct SCPI.
    automatic
        Open and close connections and manage access levels around calls.
    max_access_level: "Observer", "Controller", "Administrator", or "Full"
        Maximum direct-SCPI access; the initial level is Observer.
    port : int or None, optional
        Direct-SCPI port. The default is 7443 unless ``ssl=False``.
    ssl : bool or None, optional
        Force TLS or plaintext. ``None`` selects from the port number.
    client_certificate_path
        PEM client certificate for direct TLS.
    client_key_path
        PEM client key, if separate from the certificate.
    server_ca_file
        CA bundle used to verify direct TLS.
    tls_server_name
        Expected direct-TLS certificate name.
    server_port : int or None, optional
        qslib-server HTTP port, including when accessed through :attr:`server`
        on a SCPI machine. The default is 7500.
    server_token : str or None, optional
        qslib-server bearer token. It is omitted from :meth:`asdict` unless
        passwords are requested.
    server_connect_timeout
        Seconds to wait for qslib-server capability and health checks, 3 by
        default. Other requests use their own timeouts.
    backend : {'scpi', 'qslib', 'auto'}, optional
        Use direct SCPI (``"scpi"``, the default) or HTTP through qslib-server
        (``"qslib"``). With ``"auto"``, check server capabilities once at
        construction. Use SCPI if the server cannot be reached or returns
        HTTP 404 without a qslib-server error code. Later calls never switch
        backends. For HTTP operations, ``max_access_level`` is a local limit,
        not a grant of server permissions.
    """

    host: str
    password: str | None = field(default=None, repr=False)
    automatic: bool = True
    _max_access_level: AccessLevel = AccessLevel.Controller
    port: int | None = None
    ssl: bool | None = None
    _initial_access_level: AccessLevel = AccessLevel.Observer
    _current_access_level: AccessLevel = AccessLevel.Guest
    _connection: QSConnection | None = None
    server_port: int | None = None
    server_token: str | None = field(default=None, repr=False)
    _server: ServerClient | None = None
    _backend: Literal["qslib", "scpi"] = "scpi"
    _server_connected: bool = False
    _machine_type: Literal["qs5-like", "qs6pro"] = "qs5-like"

    def asdict(self, password: bool = False) -> dict[str, str | int | None]:
        """Return the settings needed to recreate this machine, omitting defaults.

        *LLM-written.*

        Parameters
        ----------
        password : bool, optional
            Include the password and qslib-server bearer token.  The default is ``False``.
        """
        d: dict[str, str | int | None] = {"host": self.host}
        if self.password and password:
            d["password"] = self.password
        if self.max_access_level != Machine._max_access_level:
            d["max_access_level"] = self.max_access_level.value
        if self.port != Machine.port:
            d["port"] = self.port
        if self.ssl != Machine.ssl:
            d["ssl"] = self.ssl
        if self.automatic != Machine.automatic:
            d["automatic"] = self.automatic
        if self.backend != "scpi" or self.server_port is not None:
            d["backend"] = self.backend
        if self.server_port != Machine.server_port:
            d["server_port"] = self.server_port
        if self.server_token and password:
            d["server_token"] = self.server_token

        return d

    @property
    def connection(self) -> QSConnection:
        """The :class:`QSConnection` for the connection, or a :class:`ConnectionError`."""
        if self._connection is None:
            raise ConnectionError
        else:
            return self._connection

    @connection.setter
    def connection(self, v: QSConnection | None) -> None:
        self._connection = v

    @property
    def max_access_level(self) -> AccessLevel:
        return self._max_access_level

    @max_access_level.setter
    def max_access_level(self, v: AccessLevel | str) -> None:
        if not isinstance(v, AccessLevel):
            self._max_access_level = AccessLevel(v)
        else:
            self._max_access_level = v

    def __init__(
        self,
        host: str,
        password: str | None = None,
        automatic: bool = True,
        max_access_level: AccessLevel | str = AccessLevel.Controller,
        port: int | None = None,
        ssl: bool | None = None,
        client_certificate_path: str | None = None,
        client_key_path: str | None = None,
        server_ca_file: str | None = None,
        tls_server_name: str | None = None,
        server_port: int | None = None,
        server_token: str | None = None,
        server_connect_timeout: int = 3,
        _initial_access_level: AccessLevel | str = AccessLevel.Observer,
        *,
        backend: Literal["scpi", "qslib", "auto"] = "scpi",
    ):
        self.host = host
        self.ssl = ssl
        # Determine port based on ssl if not provided
        if port is not None:
            self.port = port
        else:
            if self.ssl is False:
                self.port = 7000
            else:
                self.port = 7443
        self.password = password
        self.automatic = automatic
        self.max_access_level = AccessLevel(max_access_level)
        self._initial_access_level = AccessLevel(_initial_access_level)
        self._connection = None
        self._machine_type = "qs5-like"
        self.client_certificate_path = client_certificate_path
        self.client_key_path = client_key_path
        self.server_ca_file = server_ca_file
        self.tls_server_name = tls_server_name
        self.server_port = server_port
        self.server_token = server_token
        self.server_connect_timeout = server_connect_timeout
        self._server = None
        self._server_connected = False
        if backend == "auto":
            self._backend = self._probe_backend()
        elif backend in ("scpi", "qslib"):
            self._backend = backend
        else:
            raise ValueError(f"Unknown backend: {backend!r}")

    @property
    def backend(self) -> Literal["qslib", "scpi"]:
        """The backend in use, ``"scpi"`` or ``"qslib"``, even with ``backend="auto"``.

        *LLM-written.*
        """
        return self._backend

    def _probe_backend(self) -> Literal["qslib", "scpi"]:
        try:
            capabilities = self.server.capabilities()
        except ServerUnavailable:
            return "scpi"
        except ServerError as error:
            if error.status == 404 and not error.code:
                return "scpi"
            raise
        version = capabilities.get("api_version")
        if version != "v1":
            raise ServerError(f"Unsupported qslib-server API version: {version!r}")
        return "qslib"

    def connect(self) -> None:
        """Open a SCPI connection or check qslib-server capabilities.

        *LLM-written.*

        With direct SCPI, authenticate if a password was supplied and set the
        initial access level (Observer by default). With qslib-server, mark
        this machine as connected without opening a SCPI session.
        """
        if self.backend == "qslib":
            self.server.capabilities()
            self._server_connected = True
            return
        conn = self._direct_connection()
        self.connection = conn
        self._machine_type = "qs6pro" if conn.product() == "QS6Pro" else "qs5-like"
        if self.password is not None:
            self.authenticate(self.password)
        if self._initial_access_level is not None:
            try:
                self.set_access_level(self._initial_access_level)
            except CommandError as e:
                from .scpi_commands import InsufficientAccess

                se = specialize_command_error(e)
                if isinstance(se, InsufficientAccess):
                    raise InsufficientAccess(
                        "Authentication required for remote connections. Provide a password to the Machine constructor."
                    ) from e
                raise
        self._current_access_level = self.get_access_level()[0]

    def _direct_connection(self) -> QSConnection:
        """Open a direct SCPI connection."""
        if self.backend != "scpi":
            raise NotImplementedError("A direct connection requires the SCPI backend")
        if self.ssl is True:
            connection_type = "SSL"
        elif self.ssl is False:
            connection_type = "TCP"
        else:
            connection_type = "Auto"
        assert self.port is not None
        return QSConnection(
            host=self.host,
            port=self.port,
            connection_type=connection_type,
            client_cert_path=self.client_certificate_path,
            client_key_path=self.client_key_path,
            server_ca_path=self.server_ca_file,
            tls_server_name=self.tls_server_name,
        )

    @property
    def connected(self) -> bool:
        """Whether or not there is a current connection to the machine.

        Note that when using automatic connections, this will usually be False,
        because connections will only be active when running a command.
        """
        if self.backend == "qslib":
            return self._server_connected
        if (not hasattr(self, "_connection")) or (self._connection is None):
            return False
        else:
            return self.connection.connected()

    def __enter__(self) -> Machine:
        try:
            self.connect()
        except Exception as e:
            self.disconnect()
            raise e
        return self

    @_ensure_connection(AccessLevel.Guest)
    def run_command(self, command: str | SCPICommand, *, timeout: float | None = None) -> str:
        """Run a SCPI command, and return the response as a string.
        Waits for OK, not just NEXT.

        *Partly LLM-written.*

        Parameters
        ----------
        command : str
            command to run
        timeout : float or None, optional
            Maximum wait for the final reply in seconds. ``None`` uses the
            connection's command-specific timeouts.

        Returns
        -------
        str
            Response message (after "OK", not including it)

        Raises
        ------
        CommandError
            Received an Error response.
        """
        match command:
            case str():
                pass
            case SCPICommand():
                command = command.to_string()
            case _:
                raise ValueError(f"Invalid command: {command}")
        response = self.connection.run_command(command)
        if timeout is None:
            return str(response.get_response())
        return response.get_response_bytes_with_timeout(timeout).decode()

    @_ensure_connection(AccessLevel.Guest)
    def run_command_to_bytes(self, command: str | SCPICommand, *, timeout: float | None = None) -> bytes:
        """Run an SCPI command, and return the response as bytes (undecoded).
        Waits for OK, not just NEXT.

        *Partly LLM-written.*

        Parameters
        ----------
        command
            command to run
        timeout : float or None, optional
            Maximum wait for the final reply in seconds. With ``None``, the
            default is 30 seconds for the first reply and 10 minutes after
            ``NEXT``. ``AbortRun`` allows two minutes for its first reply.

        Returns
        -------
        bytes
            Response body without the ``OK`` or ``WARNing`` marker.

        Raises
        ------
        CommandError
            The instrument returned an error.
        TimeoutError
            The final reply did not arrive in time.
        NotImplementedError
            The machine uses the qslib-server backend.
        """
        match command:
            case str():
                pass
            case SCPICommand():
                command = command.to_string()
            case _:
                raise ValueError(f"Invalid command: {command}")
        response = self.connection.run_command(command)
        if timeout is None:
            return response.get_response_bytes()
        return response.get_response_bytes_with_timeout(timeout)

    @_ensure_connection(AccessLevel.Guest)
    def run_command_to_ack(self, command: str | SCPICommand) -> None:
        """Run an SCPI command and wait for its acknowledgement.

        *Partly LLM-written.*

        This direct SCPI method waits for ``NEXT`` and returns ``None``
        without waiting for the command to finish. To wait for the final
        reply, including for synchronous commands such as ``AbortRun``,
        use :meth:`run_command`.

        Parameters
        ----------
        command : str or SCPICommand
            command to run

        Raises
        ------
        CommandError
            Received an Error response.
        """
        if self.connection is None:
            raise ConnectionError(f"Not connected to {self.host}")
        if isinstance(command, SCPICommand):
            command = command.to_string()
        try:
            self.connection.run_command(command).get_ack()
        except ValueError as e:  # FIXME
            e.__traceback__ = None
            raise e

    @_ensure_connection(AccessLevel.Guest)
    def run_command_bytes(self, command: str | bytes | SCPICommand) -> bytes:
        """Run an SCPI command, and return the response as bytes (undecoded).
        Returns after the command is processed (OK or NEXT), but potentially
        before it has completed (NEXT).

        Parameters
        ----------
        command
            command to run

        Returns
        -------
        bytes
            Response message (after "OK" or "NEXT", likely "" in latter case)

        Raises
        ------
        CommandError
            Received
        """
        if self.connection is None:
            raise ConnectionError(f"Not connected to {self.host}.")
        if isinstance(command, SCPICommand):
            command = command.to_string().encode()
        elif isinstance(command, str):
            command = command.encode()
        return self.connection.run_command_bytes(command).get_response_bytes()

    @_ensure_connection(AccessLevel.Controller)
    def define_protocol(self, protocol: Protocol) -> None:
        """Send a protocol to the machine. This *is not related* to a particular
        experiment.  The name on the machine is set by the protocol.

        *Partly LLM-written.*

        Parameters
        ----------
        protocol
            protocol to send

        Raises
        ------
        ValueError
            The instrument cannot run a protocol with this name. See
            :func:`~qslib.protocol.check_runnable_protocol_name` for naming rules.
        NotImplementedError
            The machine uses the qslib-server backend.
        """
        check_runnable_protocol_name(protocol.name)
        protocol.validate()
        self._wait_for_run_cleanup()
        self.run_command(protocol.to_scpi_string())

    def _wait_for_run_cleanup(self, timeout: float = 30.0) -> None:
        """Give the previous run time to remove its protocol.

        *LLM-written.*

        The run title clears before InstrumentServer removes the protocol.
        During that gap, a new definition can fail or be deleted if it uses
        the same name. Poll ``LOGGer:LIST*`` until the ``experiment`` log
        closes. If it is still open after ``timeout`` seconds, log a warning
        and proceed anyway.
        """
        deadline = time.monotonic() + timeout
        while self.current_run_name is None and "experiment" in self.run_command("LOGGer:LIST*").split():
            if time.monotonic() > deadline:
                log.warning("The previous run's log was still open after %g s; defining the protocol anyway", timeout)
                return
            time.sleep(0.05)

    @_ensure_connection(AccessLevel.Observer)
    def read_dir_as_zip(
        self,
        path: str,
        leaf: str = "FILE",
        *,
        files: Sequence[str] | None = None,
        timeout: float = ZIPREAD_TIMEOUT,
    ) -> zipfile.ZipFile:
        """Read an instrument directory as a ZIP archive over direct SCPI.

        *Partly LLM-written.*

        The instrument builds the entire archive before replying to
        ``ZIPREAD?``. If a file disappears while the archive is being built,
        the read can fail. Use :meth:`read_dir_files` for a running experiment.

        Parameters
        ----------
        path : str
            path on the machine
        leaf : str, optional
            leaf to use, by default "FILE"
        files : sequence of str or None, optional
            Slash-separated paths relative to the directory. If ``None``,
            read the whole directory. Unmatched names are ignored. An empty
            sequence returns an empty archive without checking the directory.
        timeout : float, optional
            Seconds to wait for the archive. The default is 600.

        Returns
        -------
        zipfile.ZipFile
            the returned zip file

        Raises
        ------
        FileNotFoundError
            The directory does not exist.
        CommandError
            The instrument rejects the read, for example if a file disappears
            while it is building the archive.
        NotImplementedError
            The machine uses the qslib-server backend.
        """
        if files is not None and not files:
            # With no names, ZIPREAD? would read every file.
            buffer = io.BytesIO()
            zipfile.ZipFile(buffer, "w").close()
            return zipfile.ZipFile(buffer)
        if (path[0] != '"') and (path[-1] != '"'):
            path = '"' + path + '"'
        command = " ".join([f"{leaf}:ZIPREAD? {path}", *(quote_string_if_needed(name) for name in files or ())])
        try:
            reply = self.run_command_to_bytes(command, timeout=timeout)
        except CommandError as error:
            # A file inside the folder can have a path ending in the folder's
            # name, so check that the folder itself is missing.
            if _is_missing_directory(error, path.strip('"')):
                try:
                    self.run_command(f"{leaf}:LIST? {path}")
                except CommandError as list_error:
                    if isinstance(specialize_command_error(list_error), NoMatch):
                        raise FileNotFoundError(path.strip('"')) from error
            raise
        return zipfile.ZipFile(io.BytesIO(base64.decodebytes(reply[7:-8])))

    def read_files(
        self,
        paths: Sequence[str],
        *,
        leaf: str = "FILE",
        failures: dict[str, Exception] | None = None,
    ) -> dict[str, bytes]:
        """Read several instrument files into memory.

        *LLM-written.*

        Over qslib-server, request one archive per file context. If the
        server does not support or refuses the archive request, read those
        files individually.

        With SCPI, send a group of ``READ?`` requests before collecting their
        replies. If a reply times out or the connection drops, stop reading
        and record that error for each remaining path. Errors opening the
        SCPI session or setting its access level are raised directly.

        Parameters
        ----------
        paths : sequence of str
            Instrument paths, including any context prefix, as in
            :meth:`read_file`.
        leaf : str, optional
            File command prefix, as in :meth:`read_file`. Defaults to ``"FILE"``.
        failures : dict or None, optional
            If supplied, add read errors to this dictionary by path and
            return the files that were read. Otherwise raise the first read
            error other than a missing file.

        Returns
        -------
        dict
            Contents keyed by the paths supplied in ``paths``, omitting
            missing files.
        """
        contents: dict[str, bytes] = {}
        errors: dict[str, Exception] = {} if failures is None else failures
        if self.backend == "qslib":
            try:
                contents, unread = _machine_server.read_files(self, paths, leaf=leaf, failures=failures)
            except Exception as error:
                if failures is None:
                    raise
                errors.update(dict.fromkeys(paths, error))
                return {}
            for path in unread:
                try:
                    contents[path] = self.read_file(path, leaf=leaf)
                except FileNotFoundError:
                    pass
                except Exception as error:
                    if failures is None:
                        raise
                    errors[path] = error
            return {path: contents[path] for path in dict.fromkeys(paths) if path in contents}
        with self.ensured_connection(AccessLevel.Observer):
            for start in range(0, len(paths), READ_GROUP_SIZE):
                group = paths[start : start + READ_GROUP_SIZE]
                stopped = False
                try:
                    responses = [
                        self.connection.run_command(SCPICommand(f"{leaf}:READ?", path, encoding="base64").to_string())
                        for path in group
                    ]
                except (OSError, CommandResponseError) as error:
                    errors.update(dict.fromkeys(paths[start:], error))
                    break
                for index, (path, response) in enumerate(zip(group, responses)):
                    try:
                        reply = response.get_response_bytes()
                    except (TimeoutError, DisconnectedBeforeResponse) as error:
                        errors.update(dict.fromkeys(paths[start + index :], error))
                        stopped = True
                        break
                    except CommandResponseError as error:
                        if not isinstance(error, CommandError) or _missing_filename(error) is None:
                            errors[path] = error
                        continue
                    try:
                        contents[path] = _unquote_reply(reply)
                    except ValueError as error:
                        errors[path] = error
                if stopped:
                    break
        if failures is None and errors:
            raise next(iter(errors.values()))
        return contents

    def read_dir_files(self, path: str, leaf: str = "FILE", *, include_images: bool = True) -> dict[str, bytes]:
        """Read the files in a directory and its subdirectories into memory.

        *Partly LLM-written.*

        Use a directory archive over qslib-server when available. Otherwise,
        list the directory and read the listed files with :meth:`read_files`.

        Parameters
        ----------
        path : str
            path on the machine
        leaf : str, optional
            leaf to use, by default "FILE"
        include_images : bool, optional
            Include acquisition images in ``apldbio/sds/images`` by default.
            Set to ``False`` to skip them.

        Returns
        -------
        dict
            Contents keyed by paths relative to the directory. Files omitted
            from the listing (such as hidden files) or deleted before they
            could be read are left out.

        Raises
        ------
        FileNotFoundError
            The directory does not exist.
        """
        if self.backend == "qslib":
            files = _machine_server.read_dir_files(self, path, leaf=leaf, include_images=include_images)
            if files is not None:
                return files
        names = self._dir_file_names(path, leaf, include_images=include_images)
        contents = self.read_files(list(names), leaf=leaf)
        return {names[full]: data for full, data in contents.items()}

    def _dir_file_names(self, path: str, leaf: str, *, include_images: bool) -> dict[str, str]:
        """Map listed file paths to paths relative to the directory.

        *LLM-written.*

        Raise :class:`FileNotFoundError` if the directory is missing.
        """
        try:
            listing = self.list_files(path, leaf=leaf, verbose=True, recursive=True)
        except CommandError as error:
            if isinstance(specialize_command_error(error), NoMatch):
                raise FileNotFoundError(path) from error
            raise
        names = {
            entry["path"]: relative
            for entry, relative in _files_in_listing(listing, path, include_images=include_images)
        }
        return names

    def download_dir(
        self,
        remote_dir: str,
        dest_dir: str | Path,
        *,
        leaf: str = "FILE",
        include_images: bool = True,
    ) -> bool:
        """Download an instrument directory to disk through qslib-server.

        *LLM-written.*

        The downloaded archive is extracted before replacing the destination.
        If the destination exists, its contents are replaced, not merged.

        Parameters
        ----------
        remote_dir : str
            Instrument directory to download, including any context prefix.
        dest_dir : str or pathlib.Path
            Local directory to write.
        leaf : str, optional
            File command prefix, as in :meth:`read_file`. Defaults to ``"FILE"``.
        include_images : bool, optional
            Include acquisition images in ``apldbio/sds/images`` by default.
            Set to ``False`` to skip them.

        Returns
        -------
        bool
            ``True`` on success.

        Raises
        ------
        FileNotFoundError
            The instrument directory does not exist.
        NotImplementedError
            The machine does not use qslib-server.
        """
        if self.backend != "qslib":
            raise NotImplementedError("download_dir requires the qslib backend")
        _machine_server.download_dir(self, remote_dir, dest_dir, leaf=leaf, include_images=include_images)
        return True

    def download_file(
        self,
        path: str,
        dest: str | Path,
        *,
        context: str | None = None,
        progress: ProgressCallback | None = None,
    ) -> dict[str, Any]:
        """Download an instrument file to a local path.

        *LLM-written.*

        Replace the destination only after the whole file has arrived. Over
        qslib-server, resume an earlier download where possible, as in
        :meth:`qslib.server.ServerClient.download_file`. Over SCPI, read the
        entire file into memory before writing it.

        Parameters
        ----------
        path : str
            Instrument file path, as in :meth:`read_file`.
        dest : str or pathlib.Path
            Local file to write.
        context : str or None, optional
            File context, as in :meth:`read_file`.
        progress : callable, optional
            Called as ``progress(path, received, total)``. ``received`` is
            the number of bytes received, including any resumed bytes, and
            ``total`` is the file size in bytes or ``None`` if unknown. Over
            HTTP, ``path`` is relative to the file context. Over SCPI, the
            callback gets the original path and is called once after writing.

        Returns
        -------
        dict
            ``size`` in bytes, ``etag``, and ``mtime`` in seconds since the
            Unix epoch. ``etag`` and ``mtime`` are ``None`` when unavailable,
            including over SCPI.

        Raises
        ------
        FileNotFoundError
            The file is missing (qslib-server).
        CommandError
            The instrument rejects the read, including for a missing file
            over direct SCPI.
        """
        if self.backend == "qslib":
            return _machine_server.download_file(self, path, dest, context=context, progress=progress)
        data = self.read_file(path, context=context)
        _transfer.write_file_atomically(Path(dest), data)
        if progress is not None:
            progress(path, len(data), len(data))
        return {"size": len(data), "etag": None, "mtime": None}

    @overload
    def list_files(
        self,
        path: str,
        *,
        leaf: str = "FILE",
        verbose: Literal[True],
        recursive: bool = False,
    ) -> list[FileListInfo]: ...

    @overload
    def list_files(
        self,
        path: str,
        *,
        leaf: str = "FILE",
        verbose: Literal[False] = False,
        recursive: bool = False,
    ) -> list[str]: ...

    @overload
    def list_files(
        self,
        path: str,
        *,
        leaf: str = "FILE",
        verbose: bool = False,
        recursive: bool = False,
    ) -> list[str] | list[FileListInfo]: ...

    @_ensure_connection(AccessLevel.Observer, http=_machine_server.list_files)
    def list_files(
        self,
        path: str,
        *,
        leaf: str = "FILE",
        verbose: bool = False,
        recursive: bool = False,
    ) -> list[str] | list[FileListInfo]:
        path = _quoted_path(path)
        if not verbose:
            if recursive:
                raise NotImplementedError
            return (self.run_command(f"{leaf}:LIST? {path}")).split("\n")[1:-1]
        else:
            v = (self.run_command(f"{leaf}:LIST? -verbose {path}")).split("\n")[1:-1]
            ret: list[FileListInfo] = []
            for x in v:
                rm = re.match(
                    r'"([^"]+)" -type=(\S+) -size=(\S+) -mtime=(\S+) -atime=(\S+) -ctime=(\S+)(?: (.*))?$',
                    x,
                )
                if rm is None:
                    ag = ArgList.from_string(x)
                    d: dict[str, Any] = {}
                    d["path"] = cast(str, ag.args[0])
                    d |= ag.opts
                else:
                    d = {}
                    d["path"] = rm.group(1)
                    d["type"] = rm.group(2)
                    d["size"] = int(rm.group(3))
                    d["mtime"] = datetime.fromtimestamp(float(rm.group(4)), tz=timezone.utc)
                    d["atime"] = datetime.fromtimestamp(float(rm.group(5)), tz=timezone.utc)
                    d["ctime"] = datetime.fromtimestamp(float(rm.group(6)), tz=timezone.utc)
                    # Parse any extra -key=value options (e.g. -collected, -state, -run)
                    if rm.group(7):
                        for om in re.finditer(r"-(\w+)=(\S+)", rm.group(7)):
                            val: Any = om.group(2)
                            if val.lower() in ("true", "false"):
                                val = val.lower() == "true"
                            d[om.group(1)] = val
                if d["type"] == "folder" and recursive:
                    ret += self.list_files(cast(str, d["path"]), leaf=leaf, verbose=True, recursive=True)
                else:
                    ret.append(cast(FileListInfo, d))
            return ret

    @_ensure_connection(AccessLevel.Observer, http=_machine_server.read_file)
    def read_file(
        self,
        path: str,
        context: str | None = None,
        leaf: str = "FILE",
        encoding: Literal["base64", "plain"] = "base64",
    ) -> bytes:
        """Read an instrument file into memory.

        *LLM-written.*

        Parameters
        ----------
        path : str
            Instrument file path. To specify a file context here, use
            ``context:filename`` and leave ``context`` unset.
        context : str or None, optional
            File context for an unprefixed path, such as ``"experiments"``.
        leaf : str, optional
            SCPI command prefix. Without a context, ``"FILE"`` (the default)
            reads from the default file context and ``"EXP"`` reads from
            experiments storage. qslib-server supports only these two prefixes.
        encoding : {'base64', 'plain'}, optional
            SCPI transfer encoding. ``"base64"`` (the default) decodes the
            reply; ``"plain"`` leaves its contents as received. This option
            has no effect on HTTP reads.

        Returns
        -------
        bytes
            File contents, regardless of transfer encoding.

        Raises
        ------
        FileNotFoundError
            The file is missing (qslib-server).
        CommandError
            The instrument rejects the read, including for a missing file
            over direct SCPI.
        NotImplementedError
            The HTTP backend does not support the requested command prefix
            or SCPI variable substitution in the path.
        """
        if not context:
            contexts = ""
        elif context[-1] == ":":
            contexts = context
        else:
            contexts = context + ":"

        reply = self.run_command_to_bytes(SCPICommand(f"{leaf}:READ?", contexts + path, encoding=encoding))
        return _unquote_reply(reply, encoding)

    @property
    def server(self) -> ServerClient:
        """The qslib-server client, available even on a direct SCPI machine.

        *LLM-written.*
        """
        if self._server is None:
            self._server = ServerClient(
                self.host,
                port=DEFAULT_SERVER_PORT if self.server_port is None else self.server_port,
                token=self.server_token,
                timeout=_SERVER_REQUEST_TIMEOUT,
            )
            self._server._probe_timeout = float(self.server_connect_timeout)
        return self._server

    def _require_access_cap(self, access_level: AccessLevel) -> None:
        if access_level > AccessLevel(self.max_access_level):
            raise ValueError(
                f"Access level {access_level} is above maximum {self.max_access_level}."
                " Change max_access level to continue."
            )

    def ensure_server(
        self,
        binary: str | bytes | None = None,
        *,
        listen: str,
        remote_path: str = "/data/qslib-server",
        file_root: str = "/data/vendor/IS",
        unauthenticated_role: Literal["observer"] | None = None,
        extra_args: tuple[str, ...] = (),
        timeout: float = 5.0,
    ) -> ServerClient:
        """Get a ready qslib-server, installing it if needed.

        *LLM-written.*

        Call this on a machine using direct SCPI. Installation needs
        Controller access. It does not change this machine's backend.

        Parameters
        ----------
        binary : str or bytes or None, optional
            Local path to an ARMv7 server executable, or its contents as
            bytes. If omitted, use an existing server without installing one.
        listen : str
            IP address and port for the new server to listen on. The client
            still connects to this machine's host and ``server_port``.
        remote_path : str, optional
            Path to the executable on the instrument. Defaults to
            ``"/data/qslib-server"``.
        file_root : str, optional
            Root for the server's file contexts on the instrument. Defaults
            to ``"/data/vendor/IS"``. Both paths must be normalized absolute
            paths using only ASCII letters, digits, or ``/._:-``.
        unauthenticated_role : {'observer', None}, optional
            With a token configured, set to ``"observer"`` to also allow
            read-only access without a token. The default is ``None``.
        extra_args : tuple of str, optional
            Additional command-line arguments for the new server.
        timeout : float, optional
            Seconds to allow an existing server to become ready or a new one
            to start, not the total time for installation. Defaults to 5.
            Individual health checks during installation allow up to 4 seconds.

        Returns
        -------
        ServerClient
            Client for the ready qslib-server.

        Raises
        ------
        ValueError
            This machine is not using direct SCPI.
        qslib.server.ServerError
            The server is unavailable and no binary was supplied, the server
            does not become ready, or installation fails.

        Notes
        -----
        The new server grants ``server_token`` the Controller role. Without
        a token it starts in read-only mode by default. The server uses
        unencrypted HTTP; see :doc:`/server`. If set, the machine's
        ``password`` goes in the server's environment so it can request SCPI
        access.

        A process running from ``remote_path`` that does not answer is not
        replaced. Installation replaces ``<remote_path>.auth.toml`` (or
        removes it if no token is configured) and removes a legacy
        ``<remote_path>.token``. If startup fails, the installer attempts to
        restore the previous files. Ctrl-C does not cancel installation once
        it is underway.
        """
        return _server_deployment.ensure_server(
            self,
            binary,
            listen=listen,
            remote_path=remote_path,
            file_root=file_root,
            unauthenticated_role=unauthenticated_role,
            extra_args=extra_args,
            timeout=timeout,
        )

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.write_file)
    def write_file(self, path: str, data: str | bytes) -> None:
        """Write a file to the instrument.

        *LLM-written.*

        Requires Controller access. When using qslib-server, the server must
        also allow file writes for the caller's role.

        Parameters
        ----------
        path : str
            Instrument file path, optionally prefixed by ``context:``.
        data : str or bytes
            Contents to write. Text is encoded as UTF-8.
        """
        if isinstance(data, str):
            data = data.encode()

        self.run_command_bytes(
            b"FILE:WRITE " + path.encode() + b" <quote.base64>\n" + base64.encodebytes(data) + b"\n</quote.base64>"
        )

    @overload
    def list_runs_in_storage(self, glob: str = "*", *, verbose: Literal[True]) -> list[FileListInfo]: ...

    @overload
    def list_runs_in_storage(self, glob: str = "*", *, verbose: Literal[False] = False) -> list[str]: ...

    @overload
    def list_runs_in_storage(self, glob: str = "*", *, verbose: bool = False) -> list[str] | list[FileListInfo]: ...

    def list_runs_in_storage(self, glob: str = "*", *, verbose: bool = False) -> list[str] | list[FileListInfo]:
        """List runs in machine storage.

        *Partly LLM-written.*

        Parameters
        ----------
        glob : str, optional
            Run name or shell-style pattern with ``*``, ``?``, and ``[...]``
            wildcards. The default matches all runs. A ``.eds`` suffix is
            added to the search if needed.
        verbose : bool, optional
            When ``False`` (the default), return run names without ``.eds``.
            When ``True``, return :class:`FileListInfo` dictionaries instead,
            with the same run names in their ``path`` fields.

        Returns
        -------
        list of str
            run filenames.  Retrieve with load_run_from_storage
            (to open as an :class:`~qslib.Experiment`) or :meth:`save_run_from_storage`
            (to download and save it without opening.)
        """
        if not glob.endswith(".eds"):
            glob = f"{glob}.eds"
        try:
            filelist = self.list_files(f"public_run_complete:{glob}", verbose=verbose)
        except FileNotFoundError:
            return []
        except CommandError as error:
            se = specialize_command_error(error)
            if isinstance(se, NoMatch):
                return []
            raise se from error
        if not verbose:
            paths = cast(list[str], filelist)
            return [re.sub("^public_run_complete:", "", path)[:-4] for path in paths]
        else:
            entries = cast(list[FileListInfo], filelist)
            for entry in entries:
                entry["path"] = re.sub("^public_run_complete:", "", entry["path"])[:-4]
            return entries

    def load_run_from_storage(self, path: str, *, include_images: bool = True) -> "Experiment":  # type: ignore
        """Load a run from machine storage as an Experiment.

        *LLM-written.*

        Parameters
        ----------
        path : str
            Name of the stored run, with or without the ``.eds`` suffix.
        include_images : bool, optional
            Include acquisition images by default. With ``False``,
            qslib-server reads only selected files from the archive. Direct
            SCPI still reads the whole archive and skips images locally.

        Returns
        -------
        Experiment
            A local copy of the stored run.

        Raises
        ------
        FileNotFoundError
            The stored run could not be found.
        """
        from .experiment import Experiment

        return Experiment.from_machine_storage(self, path, include_images=include_images)

    def save_run_from_storage(self, machine_path: str, download_path: str | IO[bytes], overwrite: bool = False) -> None:
        """Download a file from run storage on the machine.

        Parameters
        ----------
        machine_path : str
            filename on the machine
        download_path : str or :term:`file object`
            filename to download to, or an open file
        overwrite : bool, optional
            if False and provided a filename rather than an
            open file, will not overwrite existing filies; by default
            False
        """
        fdata = self.read_file(machine_path, context="public_run_complete")

        if not isinstance(download_path, str):
            file = download_path
            file.write(fdata)
        else:
            if overwrite:
                file = open(download_path, "wb")
            else:
                file = open(download_path, "xb")
            try:
                file.write(fdata)
            finally:
                file.close()

    @_ensure_connection(AccessLevel.Observer, http=_machine_server._get_log_from_byte)
    def _get_log_from_byte(self, name: str | bytes, byte: int) -> bytes:
        name = _checked_log_name(name)

        # Generate a random u32 for the log transfer command
        log_ident = random.randint(0, 2**32 - 1)

        log_responder = self.connection.expect_ident(log_ident)

        # Use run_command_bytes to bypass SCPI argument parsing, which would
        # corrupt the embedded Python code (single quotes, backslashes, etc.)
        logcommand = self.connection.run_command_bytes(
            f"eval? session.writeQueue.put(('OK {log_ident} \\<quote.base64\\>\\\\n'"
            f" + (lambda x: [x.seek({byte}), __import__('base64').encodestring(x.read())][1])"
            f"(open('/data/vendor/IS/experiments/{name}/apldbio/sds/messages.log')) +"
            " '\\</quote.base64\\>\\\\n', None))".encode(),
        )

        logcommand.get_response()

        logres = log_responder.get_response()

        return base64.decodebytes(logres[15:-16].encode())  # FIXME: don't encode/decode, and make this more robust

    @_ensure_connection(AccessLevel.Observer, http=_machine_server.run_status)
    def run_status(self) -> RunStatus:
        """Return information on the status of any run.

        *Partly LLM-written.*

        Returns
        -------
        RunStatus
            ``state`` is the state of the machine, such as ``"Idle"``,
            ``"Running"`` or ``"Paused"``. During a run, ``name`` is the run
            name, and ``stage``, ``cycle``, ``step`` and ``point`` give the
            current position in the protocol. On a QuantStudio 6 Pro, a run
            in progress has the state ``"Unknown"``, as qslib cannot yet tell
            a pause apart from running there.
        """
        if self._machine_type == "qs6pro":
            status = RunStatus.from_bytes_no_counts(self.run_command_bytes(RunStatus.command_no_counts()))
            if status.stage_name == "-1":
                return status
            body = _unwrap_tags(self.run_command("PROT? ${Protocol}"))
            protocol = Protocol.from_scpi_string(f"PROT - {body}")
            num_stages = len(protocol.stages)
            num_cycles = protocol.stages[status.stage - 1].repeat if 0 < status.stage <= num_stages else -1
            return status._with_counts(num_stages, num_cycles)
        return RunStatus.from_bytes(self.run_command_bytes(RunStatus.command()))

    @_ensure_connection(AccessLevel.Observer, http=_machine_server.machine_status)
    def machine_status(self) -> MachineStatus:
        """Return information on the status of the machine.

        *Partly LLM-written.*

        Returns
        -------
        MachineStatus
            ``drawer`` and ``cover`` give their positions.
            ``sample_temperatures`` and ``block_temperatures`` are lists with
            the temperature (°C) of each zone. ``cover_temperature`` and
            ``lamp_status`` are also included.
        """
        if self._machine_type == "qs6pro":
            return MachineStatus.from_bytes_noeval(self.run_command_bytes(MachineStatus.command_noeval()))
        return MachineStatus.from_bytes(self.run_command_bytes(MachineStatus.command()))

    @_ensure_connection(AccessLevel.Observer, http=_machine_server.errors)
    def errors(self, limit: int | None = 100) -> list[ErrorLogEntry]:
        """Read the instrument's error and warning log.

        *LLM-written.*

        Parameters
        ----------
        limit : int or None, optional
            Number of recent entries to return. Defaults to 100. Use ``None``
            to return all entries.

        Returns
        -------
        list of ErrorLogEntry
            Entries from oldest to newest.

        Raises
        ------
        ValueError
            ``limit`` is less than one.

        Notes
        -----
        This reads ``LOGS:error.log``, which contains entries logged since
        InstrumentServer started. Older entries are in ``LOGS:errorhistory.log``.
        Direct SCPI reads the entire log before applying the limit;
        qslib-server sends only the requested entries.

        The instrument is in the Error state while its error count
        (``ERRor?``) is above zero. Fatal log entries usually explain why,
        but some failed self-tests raise the count without a fatal entry.
        The state lasts until the count is reset or InstrumentServer restarts.
        """
        if limit is not None and limit < 1:
            raise ValueError("limit must be positive, or None for all entries")
        entries = ErrorLogEntry.from_response_bytes(self.run_command_bytes(ErrorLogEntry.command()))
        return entries if limit is None else entries[-limit:]

    def _fatal_errors_if_readable(self, limit: int = 10) -> list[ErrorLogEntry]:
        """Return the last ``limit`` fatal entries, or an empty list if the log cannot be read.

        *LLM-written.*
        """
        try:
            return [entry for entry in self.errors(limit=None) if entry.fatal][-limit:]
        except Exception:
            log.warning("Could not read the error log of %s", self.host, exc_info=True)
            return []

    def get_running_protocol(self) -> Protocol:
        """Return the protocol for the active run.

        Raises
        ------
        ValueError
            No run is currently active.
        """
        if self.backend == "qslib":
            return _machine_server.running_protocol(self)
        with self.ensured_connection(AccessLevel.Observer):
            metadata = shlex.split(self.run_command("RET ${Protocol} ${SampleVolume} ${RunMode}"))
            if not metadata:
                raise ValueError("Nothing is currently running.")
            if len(metadata) != 3:
                raise ValueError(f"Unexpected running protocol metadata: {metadata!r}")
            pn, svs, rm = metadata
            p = _unwrap_tags(self.run_command("PROT? ${Protocol}"))
            p = f"PROT -volume={svs} -runmode={rm} {shlex.quote(pn)} " + p
            return Protocol.from_scpi_string(p)

    def set_access_level(
        self,
        access_level: AccessLevel | str,
        exclusive: bool = False,
        stealth: bool = False,
    ) -> None:
        """Set the access level of the open direct SCPI connection.

        *LLM-written.*

        Parameters
        ----------
        access_level : AccessLevel or str
            The access level to take, such as ``"Observer"`` or ``"Controller"``.
        exclusive : bool, optional
            Fail if another connection holds the same level.  The default is ``False``.
        stealth : bool, optional
            Enable InstrumentServer's ``stealth`` access option.  The default is ``False``.

        Raises
        ------
        ValueError
            The access level is above ``max_access_level``.
        """
        access_level = AccessLevel(access_level)

        if access_level > AccessLevel(self.max_access_level):
            raise ValueError(
                f"Access level {access_level} is above maximum {self.max_access_level}."
                " Change max_access level to continue."
            )

        try:
            self.run_command(f"ACC -stealth={stealth} -exclusive={exclusive} {access_level}")
        except CommandError as e:
            raise specialize_command_error(e) from e
        log.debug(f"Took access level {access_level} {exclusive=} {stealth=}")
        self._current_access_level = access_level

    def get_access_level(
        self,
    ) -> tuple[AccessLevel, bool, bool]:
        level, exclusive, stealth = _parse_access_level(self.run_command("ACC?"))
        self._current_access_level = level
        return level, exclusive, stealth

    def authenticate(self, password: str) -> None:
        """Authenticate an open direct SCPI connection with InstrumentServer.

        *LLM-written.*

        This does not open the connection or set its access level.
        :meth:`connect` calls this method if the machine has a password.

        Parameters
        ----------
        password : str
            InstrumentServer password, not the qslib-server bearer token.

        Raises
        ------
        AuthError
            The instrument rejected the password.
        ConnectionError
            There is no open direct SCPI connection.
        """
        try:
            self.connection.authenticate(password)
        except CommandError as e:
            raise specialize_command_error(e) from e

    def get_zone_count(self) -> int:
        """Query the number of temperature control zones from the server.

        Returns:
            The number of zones (typically 6 for current QuantStudio instruments).
        """
        if self.backend == "qslib":
            return _machine_server.zone_count(self)
        with self.ensured_connection(AccessLevel.Observer):
            return int(self.run_command("TBC:ControlZones?"))

    def get_timing_profile(self, protocol: Protocol) -> "TimingProfile":
        """Query live ramp and optics timing for ``protocol``.

        The returned profile is tied to the block identity, protocol volume,
        and run mode.  Verified bundled block defaults are used only when an
        optional optics configuration query is unavailable; live values always
        take precedence.
        """
        from .timing import OpticsTiming, TimingProfile

        used_filters: set[FilterSet] = set()
        for stage in protocol.stages:
            for step in stage.steps:
                if not getattr(step, "collects", False):
                    continue
                selected = getattr(step, "filters", ()) or protocol.filters
                used_filters.update(FilterSet.fromstring(filter_set) for filter_set in selected)

        provenance: dict[str, str] = {}
        with self.ensured_connection(AccessLevel.Observer):
            block_id = int(self.run_command("TBC:BlockID?"))
            block_serial = str(self.run_command("TBC:SerialNumber?")).strip()
            zone_count = self.get_zone_count()

            default_profile = None
            if block_id == 18:
                try:
                    default_profile = TimingProfile.for_block(block_id, protocol.volume, protocol.runmode)
                except ValueError:
                    default_profile = None

            try:
                rates = self.run_command(SCPICommand("EffectiveRATe?", float(protocol.volume), protocol.runmode))
                rate_values = [float(value) for value in rates.replace(",", " ").split()]
                if len(rate_values) != 2:
                    raise ValueError(f"Expected two directional rates, received {rates!r}.")
                up_rate, down_rate = rate_values
                provenance["ramp_rates"] = "live EffectiveRATe?"
            except (CommandError, ValueError):
                if default_profile is None:
                    raise
                up_rate, down_rate = default_profile.up_rate, default_profile.down_rate
                provenance["ramp_rates"] = "bundled block default"

            file_access_time: float | None
            try:
                file_access_time = float(self.run_command(f"CONF? opticsexposure-bid{block_id} default fileaccesstime"))
                provenance["file_access_time"] = "live CONF?"
            except (CommandError, ValueError):
                file_access_time = default_profile.optics.file_access_time if default_profile is not None else None
                provenance["file_access_time"] = "bundled block default"

            exposures: dict[FilterSet | str, Sequence[int | float]] = {}
            for filter_set in sorted(used_filters):
                try:
                    response = self.run_command(
                        SCPICommand("OPTics:EXPosure?", filter_set.hacform, state="HoldAndCollect")
                    )
                    values = tuple(float(value) for value in response.replace(",", " ").split())
                    if not values:
                        raise ValueError(f"Empty exposure response for {filter_set.lowerform}.")
                    exposures[filter_set] = values
                    provenance[f"exposure:{filter_set.lowerform}"] = "live OPTics:EXPosure?"
                except (CommandError, ValueError):
                    if default_profile is None:
                        continue
                    try:
                        exposures[filter_set] = default_profile.optics.exposure_sequence(filter_set)
                    except ValueError:
                        continue
                    provenance[f"exposure:{filter_set.lowerform}"] = "bundled block default"

        return TimingProfile(
            block_id=block_id,
            block_serial=block_serial,
            volume=float(protocol.volume),
            run_mode=protocol.runmode,
            zone_count=zone_count,
            up_rate=up_rate,
            down_rate=down_rate,
            optics=OpticsTiming(file_access_time=file_access_time, exposures=exposures),
            provenance=provenance,
        )

    @property
    @_ensure_connection(AccessLevel.Guest)
    def access_level(self) -> AccessLevel:
        """The current access level of the connection.  Setting it calls :meth:`set_access_level`."""
        return self.get_access_level()[0]

    @access_level.setter
    @_ensure_connection(AccessLevel.Guest)
    def access_level(self, v: AccessLevel | str) -> None:
        self.set_access_level(v)

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.drawer_open)
    def drawer_open(self) -> None:
        """Open the machine drawer using the OPEN command. This will ensure proper
        cover/drawer operation.  It *will not check run status*, and will open and
        close the drawer during runs and potentially during imaging.
        """
        self.run_command("OPEN")

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.drawer_close)
    def drawer_close(self, lower_cover: bool = True, check: bool = True) -> None:
        """Close the machine drawer using the OPEN command. This will ensure proper
        cover/drawer operation.  It *will not check run status*, and will open and
        close the drawer during runs and potentially during imaging.

        By default, it will lower the cover automaticaly after closing, use
        lower_cover=False to not do so.
        """
        self.run_command("CLOSE")
        if (drawerpos := self.drawer_position) != "Closed":
            log.error(f"Drawer position should be Closed, but is {drawerpos}.")
            if check:
                raise ValueError(f"Drawer position is {drawerpos}")
        if lower_cover:
            self.cover_lower(check=check, ensure_drawer=False)

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.set_status_led)
    def set_status_led(
        self,
        color: StatusLedColor | str,
        mode: StatusLedMode | str = "on",
    ) -> None:
        """Set the front-panel status LED.

        *Partly LLM-written.*

        This is the machine's indicator light, not the optical excitation lamp.

        Parameters
        ----------
        color
            One of red, green, blue, yellow, cyan, magenta, white
            (a :class:`~qslib.StatusLedColor` value or a case-insensitive name).
        mode
            "on" (solid, the default), "blink", or "off"
            (a :class:`~qslib.StatusLedMode` value or a case-insensitive name).
            To turn the LED off without choosing a color, use
            :meth:`status_led_off`.

        Notes
        -----
        Requires Controller access.
        """
        self.run_command(StatusLedSet(color, mode).command_string())

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.status_led_off)
    def status_led_off(self) -> None:
        """Turn the front-panel status LED off. Requires Controller access."""
        self.run_command("LED:LightOFF")

    @property
    @_ensure_connection(AccessLevel.Observer, http=_machine_server.status_led)
    def status_led(self) -> StatusLedState:
        """Current color and mode of the front-panel status LED.

        *Partly LLM-written.*

        Reading returns a ``StatusLedState`` (``.color`` is ``None`` when off).
        Assign a color name or :class:`~qslib.StatusLedColor` to turn the
        light on without blinking. Assign ``(color, mode)`` to choose both,
        using the same values as :meth:`set_status_led`.

        Reading requires Observer access; setting requires Controller access.
        With qslib-server, the server must also allow instrument controls.
        """
        return StatusLedState.from_bytes(self.run_command_bytes(StatusLedState.command()))

    @status_led.setter
    @_ensure_connection(AccessLevel.Controller, http=_machine_server.set_status_led_property)
    def status_led(
        self,
        value: StatusLedColor | str | tuple[StatusLedColor | str, StatusLedMode | str],
    ) -> None:
        if isinstance(value, tuple):
            color, mode = value
        else:
            color, mode = value, "on"
        self.set_status_led(color, mode)

    @property
    @_ensure_connection(AccessLevel.Observer, http=_machine_server.block)
    def block(self) -> tuple[bool, float]:
        """Returns whether the block is currently temperature-controlled, and the current block temperature setting."""
        sbool, v = self.run_command("BLOCK?").split()
        sbool = sbool.lower()
        v = float(v)

        if sbool in ("on", "true"):
            return True, v
        elif sbool in ("off", "false"):
            return False, v
        else:
            raise ValueError(f"Block status {sbool} {v} is not understood.")

    @block.setter
    @_ensure_connection(AccessLevel.Controller, http=_machine_server.set_block_property)
    def block(self, value: float | None | bool | tuple[bool, float]):
        """Set the block temperature control.

        If a float is given, it will be set to that temperature; None or False will
        turn off the block temperature control, and True will turn it on at the current set temperature.  A tuple can be given
        to specify both the on/off status and the temperature."""
        if (value is None) or (value is False):
            bcom = "OFF"
        elif value is True:
            bcom = "ON"
        elif isinstance(value, tuple):
            bcom = f"{'ON' if value[0] else 'OFF'} {float(value[1])}"
        else:
            try:
                bcom = f"ON {float(value)}"
            except ValueError:
                raise ValueError(f"Block value {value} is not understood.")
        self.run_command(f"BLOCK {bcom}")

    @property
    def status(self) -> RunStatus:
        """Return the current status of the run."""
        return self.run_status()

    @property
    def drawer_position(self) -> DrawerPosition:
        """Return the drawer position from the DRAW? command."""
        if self.backend == "qslib":
            return cast(DrawerPosition, _machine_server.drawer_position(self))
        with self.ensured_connection(AccessLevel.Observer):
            d = self.run_command("DRAW?")
            if d not in ["Open", "Closed", "Unknown"]:
                raise ValueError(f"Drawer position {d} is not understood.")
            return cast(DrawerPosition, d)

    @property
    def cover_position(self) -> CoverPosition:
        """Return the cover position."""
        if self.backend == "qslib":
            return cast(CoverPosition, _machine_server.cover_position(self))
        with self.ensured_connection(AccessLevel.Observer):
            if self._machine_type == "qs6pro":
                engaged = self.run_command("IsCoverEngaged?").strip()
                return cast(CoverPosition, {"1": "Down", "0": "Up"}.get(engaged, "Unknown"))
            f = self.run_command("ENG?")
            if f not in ["Up", "Down", "Unknown", ""]:
                raise ValueError(f"Cover position {f} is not understood.")
            if f == "":
                log.error("Cover position is blank. This should not happen.")
            return cast(CoverPosition, f)

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.cover_lower)
    def cover_lower(self, check: bool = True, ensure_drawer: bool = True) -> None:
        """Lower/engage the plate cover, closing the drawer if needed."""
        if ensure_drawer and (self.drawer_position in ("Open", "Unknown")):
            self.drawer_close(lower_cover=False, check=check)
        self.run_command("COVerDOWN")
        if (covpos := self.cover_position) != "Down":
            log.error(f"Cover position should be Down, but is {covpos}.")
            if check:
                raise ValueError(f"Cover position should be Down, but is {covpos}.")

    def __exit__(self, exc_type: type, exc: Exception, tb: Any) -> None:
        self.disconnect()

    def __del__(self) -> None:
        if self.connected:
            self.disconnect()

    def disconnect(self) -> None:
        """Close the SCPI connection or mark the HTTP client as disconnected.

        *LLM-written.*

        If a SCPI session is above Observer, try to lower its access before
        sending ``QUIT`` so other clients can request control. No request
        is sent to qslib-server.
        """
        self._server_connected = False
        if self._connection is None:
            return

        if self._current_access_level > AccessLevel.Observer:
            # After an internal error in a session, InstrumentServer can keep
            # the closed session, at its last access level, until its garbage
            # collector runs, often minutes later. A closed session left at
            # Controller makes other clients' requests for exclusive access fail.
            try:
                self._connection.run_command(
                    "ACC -stealth=False -exclusive=False Observer"
                ).get_response_bytes_with_timeout(5.0)
            except Exception:
                pass
        try:
            self._connection.disconnect()
        except Exception:
            pass  # Best-effort: ignore errors during disconnect
        self._connection = None
        self._current_access_level = AccessLevel.Guest

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.abort_current_run)
    def abort_current_run(self) -> None:
        """Abort the current run without waiting for the cycle to finish.

        *LLM-written.*

        Requires Controller access. Direct SCPI waits for the final reply to
        ``AbortRun``; qslib-server also checks that the run has ended.
        The instrument has two minutes to reply, not counting any checks or
        cleanup that follow. To request a stop at the end of the cycle
        instead, use :meth:`stop_current_run`.
        """
        self._abort_run()

    def _abort_run(self, run_name: str | None = None, cleanup_timeout: float = 30.0) -> None:
        """Send ``AbortRun`` once, for ``run_name`` or for the current run.

        *LLM-written.*

        The firmware can report ``Internal error`` or ``NoSuchFlag`` after
        stopping the run but before clearing ``roicontext`` and aborting the
        remaining flags. In those cases, give the run ``cleanup_timeout``
        seconds to end, then do the missing cleanup. Re-raise the original
        error if the run does not end. For a named run, skip cleanup if
        another run has since started. Other errors are raised immediately.
        """
        target = "${RunTitle}" if run_name is None else quote_string_if_needed(run_name)

        def aborted_run_active() -> bool:
            current = self.current_run_name
            return current is not None if run_name is None else current == run_name

        try:
            self.run_command(f"AbortRun {target}")
        except CommandError as error:
            # AbortRun can fail after the run has been aborted: with an
            # internal error from a race in the firmware's TBC:UNHOLD, or with
            # NoSuchFlag when the run stops itself at a cycle end, after
            # AbortRun has set RunControl but before it aborts the run's flag.
            if "Internal error" not in str(error) and "NoSuchFlag" not in str(error):
                raise
            deadline = time.monotonic() + cleanup_timeout
            while aborted_run_active():
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)
            if run_name is not None and self.current_run_name is not None:
                return
            # qslib's own cleanup: what the end of AbortRun does in firmware
            # 1.6.1, done on every version (1.3.2 and 1.5.1 do not clear
            # roicontext or abort the remaining flags). FLAG- -abort waits
            # without limit for the aborted command unless given -wait.
            self.run_command("VAR- -ignoremissing roicontext")
            for flag in self.run_command("FLAG*").split():
                # Single quotes keep the instrument from expanding names such
                # as runflag-<run>-${selfbranch}.
                self.run_command(f"FLAG- -ignoreMissing -abort -wait=10 -ignoreTimeout '{flag}'")

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.stop_current_run)
    def stop_current_run(self) -> None:
        """Request a stop at the end of the current cycle.

        *LLM-written.*

        Requires Controller access. This returns when the instrument confirms
        that the stop was requested or that the run has already ended. It
        does not wait for the cycle to finish. After the instrument
        acknowledges ``StopRun``, direct SCPI checks for confirmation for
        up to 30 seconds.

        Raises
        ------
        CommandResponseError
            Direct SCPI received a rejection or could not confirm the stop
            after acknowledgement.
        qslib.server.ServerError
            qslib-server rejected the request or did not confirm the stop.
        """
        self.connection._stop_current_run()

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.pause_current_run)
    def pause_current_run(self) -> None:
        """Pause the current run now."""
        self.run_command_to_ack("PAUSe")

    @_ensure_connection(AccessLevel.Controller)
    def pause_current_run_at_temperature(self) -> None:
        raise NotImplementedError

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.resume_current_run)
    def resume_current_run(self) -> None:
        """Resume the current run."""
        self.run_command_to_ack("RESume")

    @property
    def power(self) -> bool:
        """Get and set the machine's operational power (lamp, etc) as a bool.

        Setting this to False will not turn off the machine, just power down
        the lamp, temperature control, etc.  It will do so even if there is
        currently a run.
        """
        if self.backend == "qslib":
            return _machine_server.power(self)
        with self.ensured_connection(AccessLevel.Observer):
            s = self.run_command("POW?").lower()
            if s in ("on", "true"):
                return True
            elif s in ("off", "false"):
                return False
            else:
                raise ValueError(f"Unexpected power status: {s}")

    @power.setter
    def power(self, value: Literal["on", "off", True, False]) -> None:
        if value is True:
            enabled = True
        elif value is False:
            enabled = False
        elif isinstance(value, str) and value.lower() in {"on", "off"}:
            enabled = value.lower() == "on"
        else:
            raise ValueError("Power value must be True, False, 'on', or 'off'.")
        if self.backend == "qslib":
            _machine_server.set_power(self, enabled)
            return
        with self.ensured_connection(AccessLevel.Controller):
            self.run_command(f"POW {'on' if enabled else 'off'}")

    @property
    def current_run_name(self) -> str | None:
        """Name of current run, or None if no run is active."""
        if self.backend == "qslib":
            return _machine_server.current_run_name(self)
        with self.ensured_connection(AccessLevel.Observer):
            return self.connection._current_run_name()

    def restart_system(self, *, force: bool = False) -> None:
        """Restart the instrument software without rebooting the computer.

        *LLM-written.*

        This restarts InstrumentServer, the Android framework, and the
        front-panel app. It requires Controller access and closes the SCPI
        session. The method does not wait for a new SCPI connection to become
        available. To reboot the computer instead, use :meth:`restart_machine`.

        Parameters
        ----------
        force : bool, optional
            Allow a restart during an active run. The default is ``False``.

        Raises
        ------
        RuntimeError
            A run is active and ``force`` is false (direct SCPI).
        qslib.server.ServerError
            qslib-server refuses the restart, such as during an active run
            when ``force`` is false.

        Notes
        -----
        If a forced restart interrupts a run, InstrumentServer follows its
        power-failure recovery rules. If the run's message log was written
        within the last hour, it starts the protocol again from the beginning
        of the saved stage and cycle. Otherwise, if the instrument has been
        up for more than 200 seconds, it starts again at the saved step and
        restarts the front-panel app. If neither applies, it marks the run
        as Failed.
        """
        if self.backend == "qslib":
            _machine_server.restart_system(self, force=force)
            return
        self._restart_scpi(QSConnection._restart_system, check_run=not force)

    def restart_machine(self, *, force: bool = False, wait: bool = False, timeout: float = 180) -> None:
        """Reboot the instrument's computer.

        *LLM-written.*

        This requires direct SCPI and Controller access. The SCPI session
        closes and the command may not get a reply. Any qslib-server process
        running on the instrument stops. If ``automatic=False``, call
        :meth:`connect` again before using this machine.

        Parameters
        ----------
        force : bool, optional
            Allow a reboot during an active run. The default is ``False``.
            See :meth:`restart_system` for how the instrument handles an
            interrupted run.
        wait : bool, optional
            If ``True``, wait for the old connection to close and for a new
            connection to answer a query. The readiness check does not leave
            this machine connected. The default is ``False``.
        timeout : float, optional
            Time allowed for the reboot command and readiness check, in
            seconds. Must be positive and finite. Defaults to 180 and is
            ignored unless ``wait=True``.

        Raises
        ------
        NotImplementedError
            The machine uses the qslib-server backend.
        RuntimeError
            A run is active and ``force`` is false.
        ValueError
            ``timeout`` is invalid when ``wait=True``, or the access cap is
            below Controller.
        TimeoutError
            The instrument did not answer on a fresh SCPI connection in time.
        """
        if self.backend != "scpi":
            raise NotImplementedError("restart_machine requires the SCPI backend")
        if wait and (not isfinite(timeout) or timeout <= 0):
            raise ValueError("timeout must be positive and finite")
        self._restart_scpi(
            lambda connection: connection._restart_machine(timeout if wait else None), check_run=not force
        )

    def _restart_scpi(self, restart: Callable[[QSConnection], None], *, check_run: bool = False) -> None:
        self._require_access_cap(AccessLevel.Controller)
        close_session = self.automatic and not self.connected
        try:
            if close_session:
                self.connect()
            connection = self.connection
            if check_run and (run_name := self.current_run_name) is not None:
                raise RuntimeError(f"Cannot restart while run {run_name!r} is active. Use force=True to override.")
            if self._current_access_level < AccessLevel.Controller:
                self.set_access_level(AccessLevel.Controller)

            close_session = True
            restart(connection)
        finally:
            if close_session:
                self.disconnect()

    @contextmanager
    def at_access(
        self,
        access_level: AccessLevel | str,
        exclusive: bool = False,
        stealth: bool = False,
    ) -> Generator[Machine, None, None]:
        """Temporarily set the access level of an open SCPI connection.

        *LLM-written.*

        When leaving the context, restore the previous access level and flags
        if the same connection is still open. With qslib-server, this does
        not change any session: it checks the local access cap and the server
        authorizes each request separately.

        Parameters
        ----------
        access_level : AccessLevel or str
            Access level to request, such as ``"Controller"``.
        exclusive : bool, optional
            Request exclusive access. The default is ``False``.
        stealth : bool, optional
            Enable InstrumentServer's ``stealth`` access option. The default
            is ``False``.

        Yields
        ------
        Machine
            This machine.

        Raises
        ------
        ValueError
            The access level is invalid or above ``max_access_level``.
        NotImplementedError
            A qslib-server machine was asked for access above Controller,
            exclusive access, or stealth access.
        """
        if self.backend == "qslib":
            level = AccessLevel(access_level)
            if level > AccessLevel.Controller or exclusive or stealth:
                raise NotImplementedError("Elevated, exclusive, or stealth access requires the SCPI backend")
            self._require_access_cap(level)
            yield self
            return

        fac, fex, fst = self.get_access_level()
        self.set_access_level(access_level, exclusive, stealth)
        connection = self._connection
        log.debug(f"Took access level {access_level} {exclusive=} {stealth=}.")
        try:
            yield self
        finally:
            if connection is not None and self._connection is connection:
                try:
                    self.set_access_level(fac, fex, fst)
                except BaseException:
                    # Do not return a connection whose access could not be restored.
                    self.disconnect()
                    raise
                log.debug(f"Dropped access level {access_level}, returning to {fac} exclusive={fex} stealth={fst}.")

    @contextmanager
    def ensured_connection(self, access_level: AccessLevel = AccessLevel.Observer) -> Generator[Machine, None, None]:
        """Context manager that ensures a connection at least at ``access_level``.

        *LLM-written.*

        With ``automatic=True``, this connects if needed and raises the access
        level if needed, and undoes both on exit.  With ``automatic=False``, it
        does nothing.

        Yields
        ------
        Machine
            This machine.
        """
        if self.backend == "qslib":
            self._require_access_cap(access_level)
            yield self
            return
        if self.automatic:
            was_connected = self.connected
            old_access = self._current_access_level
            if not was_connected:
                self.connect()
                try:
                    self.set_access_level(max(old_access, access_level))
                except BaseException:
                    self.disconnect()
                    raise
            elif old_access < access_level:
                self.set_access_level(access_level)
            connection = self._connection
            try:
                yield self
            finally:
                if self._connection is connection:
                    if not was_connected:
                        self.disconnect()
                    elif old_access < access_level:
                        try:
                            self.set_access_level(old_access)
                        except BaseException:
                            self.disconnect()
                            raise
        else:
            yield self

    @_ensure_connection(AccessLevel.Controller, http=_machine_server.compile_eds)
    def compile_eds(self, run_name: str) -> None:
        """Take a finished run directory in experiments:, compile it into an EDS, and move it to
        public_run_complete:"""

        expfiles = self.list_files("", leaf="experiment", verbose=True)

        results = [r for r in expfiles if r["path"] == run_name]

        if len(results) == 0:
            raise FileNotFoundError(run_name)
        elif len(results) > 1:
            raise ValueError(f"Multiple runs with name {run_name}: {results}")
        res = results[0]

        if "run" not in res:
            raise FileNotFoundError(res)

        if res["state"] not in ["Completed", "Terminated"]:
            raise RunNotFinishedError(res)

        if ("collected" in res) and res["collected"]:
            raise AlreadyCollectedError(res)

        self.run_command(f'exp:run -asynchronous <block> zip "{run_name}.eds" "{run_name}" </block>')

        self.run_command(f'file:move "experiments:{run_name}.eds" "public_run_complete:{run_name}.eds"')

        self.run_command(f'exp:attr= "{run_name}" collected True')

    def get_exp_file(self, path: str, encoding: Literal["plain", "base64"] = "base64") -> bytes:
        if self.backend == "qslib":
            return self.read_file(path, leaf="EXP", encoding=encoding)
        reply = self.run_command_to_bytes(f"EXP:READ? -encoding={encoding} {shlex.quote(path)}")
        return _unquote_reply(reply, encoding)

    def get_sds_file(
        self,
        path: str,
        runtitle: str | None = None,
        encoding: Literal["base64", "plain"] = "base64",
    ) -> bytes:
        if runtitle is None:
            runtitle = self.get_run_title()
        return self.get_exp_file(f"{runtitle}/apldbio/sds/{path}", encoding)

    def _plate_setup_path(self, run: str | None) -> str:
        if run is None:
            run = self.current_run_name
            if run is None:
                raise ValueError("No run is active: give a run name.")
        return f"experiments:{run}/apldbio/sds/plate_setup.xml"

    def _read_plate_setup_xml(self, path: str) -> bytes | None:
        try:
            return self.read_file(path)
        except FileNotFoundError:
            return None
        except CommandError as error:
            if _missing_filename(error) is not None:
                return None
            raise specialize_command_error(error) from error

    def get_plate_setup(self, run: str | None = None) -> PlateSetup:
        """Read the plate setup from a run's experiment folder.

        *LLM-written.*

        Parameters
        ----------
        run : str or None, optional
            Run name. Use the current run when ``None``.

        Returns
        -------
        PlateSetup
            Plate setup read from the run's ``plate_setup.xml`` file.

        Raises
        ------
        ValueError
            No run name was given and no run is active.
        FileNotFoundError
            The run has no ``plate_setup.xml`` file.
        """
        from .plate_setup import PlateSetup

        path = self._plate_setup_path(run)
        with self.ensured_connection(AccessLevel.Observer):
            data = self._read_plate_setup_xml(path)
        if data is None:
            raise FileNotFoundError(path)
        return PlateSetup.from_xml_string(data)

    def set_plate_setup(
        self,
        plate_setup: PlateSetup | Mapping[str, str | list[str]],
        run: str | None = None,
        *,
        preserve_existing: bool = True,
    ) -> None:
        """Write the plate setup in a run's experiment folder.

        *LLM-written.*

        Parameters
        ----------
        plate_setup : PlateSetup or mapping
            New plate setup, or a mapping of each sample name to a well name
            or a list of well names. For a mapping, use the existing plate
            type if preserving the file, or a 96-well plate otherwise.
        run : str or None, optional
            Run name. Use the current run when ``None``.
        preserve_existing : bool, optional
            By default, replace only the sample assignments in an existing
            ``plate_setup.xml``. The plate types must match. If ``False``,
            or if there is no existing file, write a new setup.

        Raises
        ------
        ValueError
            No run name was given and no run is active, the plate type
            differs from the one being preserved, or a well name is invalid
            for the plate type.
        """
        self._write_plate_setup(plate_setup, run, preserve_existing=preserve_existing)

    def _write_plate_setup(
        self,
        plate_setup: PlateSetup | Mapping[str, str | list[str]],
        run: str | None,
        *,
        preserve_existing: bool = True,
        default_plate_type: Literal[96, 384] = 96,
    ) -> str:
        """Write plate_setup.xml for a run, returning the XML that was written.

        *LLM-written.*
        """
        from .plate_setup import _WELLNAMESET_96, _WELLNAMESET_384, PlateSetup

        path = self._plate_setup_path(run)
        with self.ensured_connection(AccessLevel.Controller):
            existing = self._read_plate_setup_xml(path) if preserve_existing else None
            existing_xml = existing.decode() if existing is not None else None
            if existing_xml is not None:
                existing_type = PlateSetup.from_xml_string(existing_xml).plate_type
                if not isinstance(plate_setup, PlateSetup):
                    plate_setup = PlateSetup(plate_setup, plate_type=existing_type)
                elif plate_setup.plate_type != existing_type:
                    raise ValueError(
                        f"Plate setup is for a {plate_setup.plate_type}-well plate, but {path}"
                        f" is for a {existing_type}-well plate."
                    )
            elif not isinstance(plate_setup, PlateSetup):
                plate_setup = PlateSetup(plate_setup, plate_type=default_plate_type)

            valid_wells = _WELLNAMESET_96 if plate_setup.plate_type == 96 else _WELLNAMESET_384
            invalid = sorted({w for wells in plate_setup.sample_wells.values() for w in wells} - valid_wells)
            if invalid:
                raise ValueError(f"Wells not on a {plate_setup.plate_type}-well plate: {', '.join(invalid)}")

            xml = plate_setup.to_xml_string(existing_xml)
            self.write_file(path, xml.encode())
        return xml

    def get_run_start_time(self) -> float:
        return float(self.run_command("RET ${RunStartTime:--}"))

    @overload
    def get_filterdata_one(
        self,
        ref: FilterDataFilename,
        *,
        run: str | None = None,
        return_files: Literal[True],
    ) -> tuple[Any, list[tuple[str, bytes]]]: ...

    @overload
    def get_filterdata_one(
        self,
        ref: FilterDataFilename,
        *,
        run: str | None = None,
        return_files: bool = False,
    ) -> Any: ...

    def get_filterdata_one(
        self,
        ref: FilterDataFilename,
        *,
        run: str | None = None,
        return_files: bool = False,
    ) -> Any:
        """Fetch a single filterdata reading from the machine.

        Returns a Rust PlateData object with timestamp set from quant data.
        """
        from ._qslib import FilterDataCollection, QuantFile

        if run is None:
            run = self.get_run_title()

        fl = self.get_exp_file(f"{run}/apldbio/sds/filter/" + ref.tostring())
        fdc = FilterDataCollection.from_xml_bytes(fl)

        if not fdc.plate_point_data or not fdc.plate_point_data[0].plate_data:
            raise ValueError("PlateData not found")

        plate_data = fdc.plate_point_data[0].plate_data[0]

        # Build quant filename from the reference
        reading_str = f"S{ref.stage:02}_C{ref.cycle:03}_T{ref.step:02}_P{ref.point:04}_{ref.filterset.upperform}"
        ql = self.get_expfile_list(f"{run}/apldbio/sds/quant/{reading_str}_E*.quant")[-1]
        qf_bytes = self.get_exp_file(ql)
        qf = QuantFile.parse(qf_bytes.decode())
        plate_data.timestamp = qf.conditions.timestamp

        if return_files:
            files = [("filter/" + ref.tostring(), fl)]
            qn = re.search("quant/.*$", ql)
            assert qn is not None
            files.append((qn[0], qf_bytes))
            return plate_data, files
        else:
            return plate_data

    def get_all_filterdata(self, run: str | None = None, as_list: bool = False) -> Any:
        """Fetch all filterdata from the machine.

        Returns a list of Rust PlateData objects (as_list=True) or a Polars DataFrame.
        """
        if run is None:
            run = self.get_run_title()

        plate_data_list = [
            self.get_filterdata_one(FilterDataFilename.fromstring(x), run=run)
            for x in self.get_expfile_list(f"{run}/apldbio/sds/filter/*_filterdata.xml")
        ]

        if as_list:
            return plate_data_list

        import polars as pl_mod

        frames = [p.to_polars() for p in plate_data_list]
        return pl_mod.concat(frames)

    def get_expfile_list(self, glob: str, allow_nomatch: bool = False) -> list[str]:
        try:
            fl = self.run_command(SCPICommand("EXP:LIST?", glob))
        except ValueError as ce:  # FIXME
            if allow_nomatch:
                return []
            else:
                raise ce
        else:
            assert fl.startswith("<quote.reply>")
            assert fl.endswith("</quote.reply>")
            return fl.split("\n")[1:-1]

    def get_run_title(self) -> str:
        if self.backend == "qslib":
            return self.current_run_name or "-"
        return (self.run_command("RUNTitle?")).strip('"')
