# SPDX-FileCopyrightText: 2024 - 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Typed client for qslib-server's optional ``/api/v1`` HTTP API.

*LLM-written.*

:class:`ServerClient` wraps the Rust client that qs-monitor also uses.
"""

from __future__ import annotations

import io
import os
import re
import shutil
import tempfile
import zipfile
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterator, Optional, Sequence

from ._qslib import ServerClientCore
from ._util import in_folder

__all__ = ["ServerClient", "ServerError", "ServerOutcomeUnknown", "ServerUnavailable"]

#: Type of the ``progress`` callbacks of downloads: called with a file name,
#: the bytes transferred so far, and the total expected, or ``None`` if unknown.
ProgressCallback = Callable[[str, int, Optional[int]], None]


class ServerError(RuntimeError):
    """A structured server, response, or transport error."""

    def __init__(
        self,
        message: str,
        status: int | None = None,
        *,
        code: str | None = None,
        retryable: bool = False,
        outcome: str | None = None,
        request_id: str | None = None,
        details: Any | None = None,
    ):
        super().__init__(message)
        self.status = status
        self.code = code
        self.retryable = retryable
        self.outcome = outcome
        self.request_id = request_id
        self.details = details


class ServerOutcomeUnknown(ServerError):
    """A mutation may have reached the server; retry only with its key."""

    def __init__(
        self,
        message: str,
        state_query: str,
        *,
        status: int | None = None,
        code: str | None = None,
        retryable: bool = False,
        request_id: str | None = None,
        details: Any | None = None,
        idempotency_key: str | None = None,
    ):
        super().__init__(
            message,
            status=status,
            code=code,
            retryable=retryable,
            outcome="unknown",
            request_id=request_id,
            details=details,
        )
        self.state_query = state_query
        self.idempotency_key = idempotency_key


class ServerUnavailable(ServerError):
    """The server could not be reached or did not respond in time.

    *LLM-written.*

    This also covers capability checks skipped after a recent failure to
    reach the server.
    """


DEFAULT_SERVER_PORT = 7500

_SCPI_PATH_SEPARATOR = re.compile(r"[;/\\]")


def _scpi_path_parts(path: str) -> tuple[str, ...]:
    """Split a path using InstrumentServer's filesystem rules."""
    parts: list[str] = []
    for part in _SCPI_PATH_SEPARATOR.split(path):
        if part in {"", "."}:
            continue
        if part == "..":
            if not parts:
                raise ValueError(f"path escapes its SCPI context: {path!r}")
            parts.pop()
            continue
        parts.append(part)
    return tuple(parts)


def _archive_member_parts(name: str) -> tuple[str, ...]:
    """Validate and split a relative archive path."""
    if "\0" in name or "\\" in name or name.startswith("/") or re.match(r"^[A-Za-z]:", name):
        raise ValueError(f"unsafe archive member path: {name!r}")
    raw_parts = name.split("/")
    if ".." in raw_parts:
        raise ValueError(f"unsafe archive member path: {name!r}")
    return tuple(part for part in raw_parts if part not in {"", "."})


def _self_link(operation: dict[str, Any]) -> Any:
    links = operation.get("_links")
    link = links.get("self") if isinstance(links, dict) else None
    return link.get("href") if isinstance(link, dict) else None


@dataclass
class ServerClient:
    """Synchronous client for qslib-server API v1.

    *Partly LLM-written.*

    ``token`` is sent as a bearer token over HTTP, which is unencrypted (see
    :doc:`/server`). Mutation
    methods raise :class:`ServerOutcomeUnknown` unless a failed response
    explicitly proves whether the operation started. Retry an idempotent
    operation only with the exception's ``idempotency_key``.

    Parameters
    ----------
    host
        qslib-server host name or IP address.
    port
        HTTP port.
    token : str or None, optional
        Bearer token.
    timeout
        Default request timeout in seconds.
    """

    host: str
    port: int = DEFAULT_SERVER_PORT
    token: str | None = field(default=None, repr=False)
    timeout: float = 30.0
    _probe_timeout: float | None = field(default=None, init=False, repr=False)
    _core_instance: ServerClientCore | None = field(default=None, init=False, repr=False, compare=False)
    _core_settings: tuple[Any, ...] | None = field(default=None, init=False, repr=False, compare=False)

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"

    @property
    def _core(self) -> ServerClientCore:
        """The Rust client, rebuilt (with empty caches) if a setting changed.

        *LLM-written.*
        """
        settings = (self.host, self.port, self.token, self.timeout, self._probe_timeout)
        if self._core_instance is None or self._core_settings != settings:
            self._core_instance = ServerClientCore(
                self.host, self.port, self.token, float(self.timeout), self._probe_timeout
            )
            self._core_settings = settings
        return self._core_instance

    def health(self) -> dict[str, Any]:
        """Return the unversioned readiness resource."""
        return self._core.health()

    def available(self) -> bool:
        """Return whether the service reports ready."""
        try:
            return bool(self.health().get("ready"))
        except ServerError:
            return False

    def capabilities(self) -> dict[str, Any]:
        """Return v1 capabilities.

        *LLM-written.*

        A successful response is cached. If the client cannot connect
        or times out waiting for a response, further checks raise
        :class:`ServerUnavailable` for 30 seconds without another request.
        Use :meth:`clear_capability_cache` to try again sooner.
        """
        return self._core.capabilities()

    def clear_capability_cache(self) -> None:
        """Force the next capability or link request to contact the server.

        *LLM-written.*
        """
        self._core.clear_caches()

    def has_link(self, rel: str) -> bool:
        """Check for a named link in the API entry document.

        *LLM-written.*

        Parameters
        ----------
        rel : str
            Link name to look up, for example ``"instrument-status"``.

        Returns
        -------
        bool
            ``True`` if the link is listed, otherwise ``False``.

        Raises
        ------
        ServerError
            If the entry document could not be read.
        """
        return self._core.has_link(rel)

    def allows(self, template_key: str, *, group: str | None = None) -> bool:
        """Check whether the API entry document lists an action for this client.

        *LLM-written.*

        This checks what the server advertises, not whether the action can
        succeed in the instrument's current state.

        Parameters
        ----------
        template_key : str
            Name of the action template, for example ``"start-run"``.
        group : str or None, optional
            Broader template to look for if ``template_key`` is absent.

        Raises
        ------
        ServerError
            If the entry document could not be read.
        """
        return self._core.allows(template_key) or (group is not None and self._core.allows(group))

    def _absolute_context(self, path: str) -> tuple[str, str]:
        """Map an absolute instrument path to a context and a relative path.

        *LLM-written.*

        Check roots from cached capabilities first, then the built-in
        instrument roots, without contacting the server.
        """
        return self._core.absolute_context(path)

    def supports(self, resource: str) -> bool:
        """Return whether API v1 advertises a resource."""
        return resource in self.capabilities().get("resources", [])

    def instrument_status(self) -> dict[str, Any]:
        """Return the current instrument status."""
        return self._core.instrument_status()

    def instrument_errors(self, limit: int | None = 100) -> list[dict[str, Any]]:
        """Return recent entries from the instrument's error log.

        *LLM-written.*

        Parameters
        ----------
        limit : int or None, optional
            Maximum number of entries to return, a positive integer.
            Defaults to 100; ``None`` returns the whole log.

        Returns
        -------
        list of dict
            The selected entries, oldest first.

        Raises
        ------
        ValueError
            If ``limit`` is less than 1.
        """
        if limit is not None and limit < 1:
            raise ValueError("limit must be positive, or None for all entries")
        return self._core.instrument_errors(0 if limit is None else limit)

    def current_run(self) -> dict[str, Any]:
        """Return the current run state."""
        return self._core.current_run()

    def set_power(self, enabled: bool) -> None:
        """Enable or disable operational power."""
        self._core.set_power(enabled)

    def set_block(self, enabled: bool, target_c: float | None = None) -> None:
        """Enable or disable block control, optionally setting its target."""
        self._core.set_block(enabled, target_c)

    def set_indicator(self, color: str, mode: str = "on") -> None:
        """Set the status indicator color and mode."""
        self._core.set_indicator(color.lower(), mode.lower())

    def set_drawer(self, position: str, *, lower_cover: bool = True, verify: bool = True) -> None:
        """Open or close the drawer."""
        self._core.set_drawer(position.lower(), lower_cover, verify)

    def set_cover(
        self,
        position: str = "down",
        *,
        verify: bool = True,
        ensure_drawer: bool = False,
    ) -> None:
        """Lower the cover, optionally closing the drawer first."""
        self._core.set_cover(position.lower(), verify, ensure_drawer)

    def indicator_off(self) -> None:
        """Turn off the status indicator."""
        self._core.indicator_off()

    def list_experiments(self) -> dict[str, Any]:
        """Return staged and working experiments."""
        return self._core.list_experiments()

    def experiment(self, name: str) -> dict[str, Any]:
        """Return one experiment resource."""
        return self._core.experiment(name)

    def get_package(self, name: str) -> tuple[bytes, str | None]:
        """Return a staged package and its ETag."""
        return self._core.package(name)

    def delete_experiment(self, name: str) -> None:
        """Delete a non-running working experiment."""
        self._core.delete_experiment(name)

    def list_runs(self, location: str = "working") -> list[str]:
        """List working or completed run names."""
        return self._core.list_runs(location)

    def run(self, name: str) -> dict[str, Any]:
        """Return one working/completed run resource."""
        return self._core.run(name)

    def get_eds(self, name: str) -> bytes:
        """Download a completed EDS archive."""
        return self._core.eds(name)

    def stage_package(self, name: str, package: bytes) -> str:
        """Stage an experiment package and return its ETag."""
        return self._core.stage_package(name, package, 130.0)

    def delete_staged_package(self, name: str, etag: str) -> None:
        """Delete a staged package only if its ETag still matches."""
        self._core.delete_staged_package(name, etag)

    def preflight_run(self, experiment: str, *, overwrite: bool | str = False) -> None:
        """Check whether a run start would conflict with existing state."""
        self._core.preflight_run(experiment, str(overwrite).lower())

    def start_run(
        self,
        experiment: str,
        package_etag: str,
        *,
        overwrite: bool | str = False,
        require_exclusive: bool = False,
        require_drawer_check: bool = True,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Submit an idempotent run start and return its operation resource."""
        return self._core.start_run(
            experiment,
            package_etag,
            str(overwrite).lower(),
            require_exclusive,
            require_drawer_check,
            idempotency_key,
            130.0,
        )

    def run_action(
        self,
        name: str,
        action: str,
        *,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Submit an idempotent pause, resume, stop, or abort action."""
        return self._core.run_action(name, action, idempotency_key)

    def get_running_protocol(self) -> dict[str, Any]:
        """Return the active protocol as SCPI."""
        return self._core.running_protocol()

    def put_protocol(
        self,
        name: str,
        scpi: str,
        tcprotocol_xml: bytes,
        qsl_tcprotocol_xml: bytes,
    ) -> dict[str, Any]:
        """Replace the current run's live and persisted protocol."""
        return self._core.replace_protocol(
            name, scpi, tcprotocol_xml.decode("utf-8"), qsl_tcprotocol_xml.decode("utf-8")
        )

    def restart_instrument(self, *, idempotency_key: str | None = None, force: bool = False) -> dict[str, Any]:
        """Submit an idempotent instrument restart.

        *LLM-written.*

        This restarts InstrumentServer and the Android interface, not the
        instrument's computer.

        Parameters
        ----------
        idempotency_key : str or None, optional
            Key that identifies this request. ``None`` generates a new key.
            If retrying, reuse the original key and arguments. The server
            only recognizes the key while it retains the operation record.
        force : bool, optional
            Allow restarting during an active run. By default, the
            operation fails if a run is active. A forced restart leaves
            it to InstrumentServer to recover the run.

        Returns
        -------
        dict
            The accepted operation record, including its ``id``. This
            does not confirm the restart has finished; use
            :meth:`wait_operation` to check the operation's result.

        Raises
        ------
        ServerOutcomeUnknown
            If the client cannot tell whether the restart request took
            effect. Check the state indicated by ``state_query`` before
            retrying, and reuse the exception's ``idempotency_key`` if
            retrying.
        """
        return self._core.restart_instrument(idempotency_key, force)

    def operation(self, operation_id: str) -> dict[str, Any]:
        """Return an operation owned by the current identity."""
        return self._core.operation(operation_id)

    def wait_operation(self, operation: str | dict[str, Any], timeout: float = 120.0) -> dict[str, Any]:
        """Wait for an operation's terminal state.

        *LLM-written.*

        This retries temporary polling errors but does not resubmit or
        cancel the operation.

        Parameters
        ----------
        operation : str or dict
            Operation ID or the dict returned at submission. With a dict,
            a usable polling URL supplied by the server takes precedence
            over looking up the URL by ID.
        timeout : float, optional
            Time in seconds to spend polling after finding the polling
            URL. Defaults to 120 seconds.

        Returns
        -------
        dict
            The operation record in the ``succeeded`` state.

        Raises
        ------
        KeyError
            If the operation dict lacks an ``id``.
        ServerOutcomeUnknown
            If the server reports an unknown outcome, the wait times out,
            or polling cannot continue. The exception's ``state_query``
            identifies where to check again without resubmitting.
        ServerError
            If the operation failed or no polling URL could be resolved.
        """
        if isinstance(operation, str):
            return self._core.wait_operation(operation, [], timeout)
        hints = [operation.get("_qslib_poll_path"), _self_link(operation)]
        return self._core.wait_operation(
            str(operation["id"]), [hint for hint in hints if isinstance(hint, str)], timeout
        )

    def events(self, last_event_id: str | None = None) -> Iterator[dict[str, Any]]:
        """Yield SSE events from qslib-server.

        *LLM-written.*

        If the stream drops, the client reconnects with the last event ID
        it received.

        Parameters
        ----------
        last_event_id : str or None, optional
            ID of the last event already read. Pass it back unchanged to
            ask the server to resume. ``None`` starts a fresh stream.

        Returns
        -------
        iterator of dict
            Each event contains ``event``, the event name, ``data``, the
            decoded JSON, and ``id`` if the server supplied one.

        Raises
        ------
        ServerError
            While iterating, if the server does not advertise the event
            stream, rejects it with a non-retryable error, or sends an
            invalid event.
        """
        return self._core.events(last_event_id)

    def scpi(self, command: str, access: str | None = None, timeout_ms: int | None = None) -> str:
        """Send a single SCPI command over a separate instrument connection.

        *LLM-written.*

        Raw SCPI must be enabled on the server. The token's role and the
        server's policy limit the access level and allowed commands.

        Parameters
        ----------
        command : str
            A single line of SCPI.
        access : str or None, optional
            Instrument access level to request. ``None`` uses Observer.
        timeout_ms : int or None, optional
            Time in milliseconds for the server to wait for the
            instrument's reply. ``None`` uses 30,000 ms; the server caps
            the value at 600,000 ms.

        Returns
        -------
        str
            The instrument's reply as text.

        Raises
        ------
        ServerError
            If the server or instrument rejects the command.
        ServerOutcomeUnknown
            If the command may have run but its outcome is not known.
            Check the instrument state before trying again.
        """
        return self._core.raw_scpi(command, access, timeout_ms)

    def get_file(
        self,
        path: str,
        dest: str | Path | BinaryIO | None = None,
        chunk_size: int = 1 << 20,
        *,
        context: str = "default",
        range_start: int | None = None,
    ) -> bytes | None:
        """Download a named-context file to memory, a path, or a stream.

        *LLM-written.*

        Parameters
        ----------
        path : str
            File path relative to the context root, with ``/`` separators.
        dest : str, pathlib.Path, BinaryIO or None, optional
            Local path to replace after all requested data arrives, or a
            writable binary stream to receive data as it arrives. The
            stream is left open and may contain partial data on failure.
            ``None`` returns bytes instead.
        chunk_size : int, optional
            Accepted for compatibility; not used.
        context : str, optional
            Name of the server file context. Defaults to ``"default"``.
        range_start : int or None, optional
            Zero-based byte offset from which to request data through the
            end of the file. ``None`` requests the whole file. A local
            path is still replaced, not appended to; see
            :meth:`download_file` for resuming a download.

        Returns
        -------
        bytes or None
            Downloaded data if ``dest`` is ``None``, otherwise ``None``.

        Raises
        ------
        FileNotFoundError
            If the server reports that the file is missing.
        ServerError
            If the server rejects the request or the transfer fails.
            An unknown context is a server error, not a missing file.
        OSError
            If a local destination path cannot be written.
        """
        with _file_not_found(path):
            if dest is None:
                return self._core.get_file(context, path, range_start)
            if isinstance(dest, (str, Path)):
                self._core.save_file(context, path, Path(dest), range_start)
            else:
                self._core.copy_file(context, path, dest, range_start)
            return None

    def put_file(self, path: str, data: bytes, *, context: str = "default", etag: str | None = None) -> None:
        """Atomically write a named-context file."""
        self._core.put_file(context, path, data, etag)

    def get_abs_file(
        self,
        abspath: str,
        dest: str | Path | BinaryIO | None = None,
        chunk_size: int = 1 << 20,
        *,
        range_start: int | None = None,
    ) -> bytes | None:
        """Download an absolute InstrumentServer path through its context."""
        context, relative = self._absolute_context(abspath)
        return self.get_file(relative, dest, chunk_size, context=context, range_start=range_start)

    def download_file(
        self,
        path: str,
        dest: str | Path,
        *,
        context: str = "default",
        chunk_size: int = 1 << 20,
        timeout: float | None = None,
        progress: ProgressCallback | None = None,
    ) -> dict[str, Any]:
        """Download a server file, resuming an earlier transfer if possible.

        *LLM-written.*

        The client writes data to ``.<name>.part`` beside ``dest``. If the
        server supplies a strong ETag, the client saves it with the file's
        URL in ``.<name>.part.json``. A later call for the same URL can ask
        for the remaining bytes with ``Range`` and ``If-Range``. If the
        saved data cannot be reused, for example because the ETag changed,
        the transfer starts over. The client moves the file to ``dest``
        only after the transfer finishes and the size, if known, matches.
        An interrupted transfer can leave partial data for the next call.

        Parameters
        ----------
        path : str
            File path relative to the context root, with ``/`` separators.
        dest : str or pathlib.Path
            Local file to replace. Its parent directory must exist.
        context : str, optional
            Name of the server file context. Defaults to ``"default"``.
        chunk_size : int, optional
            Accepted for compatibility; not used.
        timeout : float or None, optional
            Seconds allowed to wait for the response or for more data on
            each read, not a limit on the whole transfer. ``None`` uses
            the client's timeout.
        progress : callable or None, optional
            Called as ``progress(path, done, total)`` after each chunk is
            written. ``done`` counts bytes received, including any saved
            partial data; ``total`` is the file size in bytes, or
            ``None`` if unknown. A callback exception stops the download
            and is raised to the caller.

        Returns
        -------
        dict
            ``size`` in bytes, ``etag`` if supplied, and ``mtime`` from
            ``Last-Modified`` in seconds since the Unix epoch. Missing
            ETags and unavailable modification times are ``None``.

        Raises
        ------
        FileNotFoundError
            If the server reports that the file is missing.
        ServerError
            If the context is unknown, the transfer fails, or the local
            file cannot be written.
        """
        with _file_not_found(path):
            return self._core.download_file(context, path, Path(dest), timeout, progress)

    def download_abs_file(self, abspath: str, dest: str | Path, **kwargs: Any) -> dict[str, Any]:
        """Download a file by absolute instrument path, with resume support.

        *LLM-written.*

        Before calling :meth:`download_file`, the client resolves the path
        against any roots cached by :meth:`capabilities`, then falls back
        to the standard instrument roots.

        Parameters
        ----------
        abspath : str
            Absolute instrument path under a known context root.
        dest : str or pathlib.Path
            Local file to replace. Its parent directory must exist.
        **kwargs
            Options for :meth:`download_file`: ``chunk_size``, ``timeout``
            and ``progress``. The progress callback receives the
            context-relative path rather than ``abspath``.

        Returns
        -------
        dict
            Size, ETag and modification time, as in :meth:`download_file`.

        Raises
        ------
        FileNotFoundError
            If the server reports that the file is missing.
        ServerError
            If the path cannot be mapped to a context or the download fails.
        """
        context, relative = self._absolute_context(abspath)
        return self.download_file(relative, dest, context=context, **kwargs)

    def open_abs_file(self, abspath: str, *, buffer_size: int = 1 << 18, timeout: float | None = None) -> BinaryIO:
        """Open an absolute instrument path for seekable, read-only access.

        *LLM-written.*

        Like :meth:`open_file`, this fetches byte ranges as needed. Use it
        to read parts of a large file, such as selected members of a ZIP
        archive, without downloading the whole file.

        Parameters
        ----------
        abspath : str
            Absolute instrument path under a known context root.
        buffer_size : int, optional
            Local read buffer size in bytes; defaults to 256 KiB.
        timeout : float or None, optional
            Seconds allowed for each wait for the response or more data.
            ``None`` uses the client's timeout.

        Returns
        -------
        BinaryIO
            Buffered binary stream that can be used in a ``with`` statement.

        Raises
        ------
        FileNotFoundError
            If the server reports that the file is missing at open time.
        ServerError
            If the path cannot be mapped to a context or opening or reading
            the file fails. See :meth:`open_file` for how reads detect
            changes to the file on the server.
        """
        context, relative = self._absolute_context(abspath)
        try:
            return self.open_file(relative, context=context, buffer_size=buffer_size, timeout=timeout)
        except FileNotFoundError as error:
            raise FileNotFoundError(abspath) from error

    def open_file(
        self, path: str, *, context: str = "default", buffer_size: int = 1 << 18, timeout: float | None = None
    ) -> BinaryIO:
        """Open a file in a server context for seekable, read-only access.

        *LLM-written.*

        Reads request ranges of bytes as needed. The client checks the
        ETag on each ranged response against the one seen at open time.

        Parameters
        ----------
        path : str
            File path relative to the context root, with ``/`` separators.
        context : str, optional
            Name of the server file context. Defaults to ``"default"``.
        buffer_size : int, optional
            Local read buffer size in bytes; defaults to 256 KiB.
        timeout : float or None, optional
            Seconds allowed for each wait for the response or more data.
            ``None`` uses the client's timeout.

        Returns
        -------
        BinaryIO
            Buffered binary stream that can be used in a ``with`` statement.

        Raises
        ------
        FileNotFoundError
            If the server reports that the file is missing at open time.
        ServerError
            If the context is unknown or the file cannot be opened or read.
            A read that receives a different ETag or a full response
            instead of a byte range raises this with code ``"file_changed"``.
        """
        with _file_not_found(path):
            raw = _RemoteFile(self._core, context, path, timeout)
        return io.BufferedReader(raw, buffer_size=buffer_size)  # type: ignore[return-value]

    def put_abs_file(self, abspath: str, data: bytes) -> None:
        """Write an absolute InstrumentServer path through its context."""
        context, relative = self._absolute_context(abspath)
        self.put_file(relative, data, context=context)

    def list_context_dir(
        self,
        context: str,
        path: str = "",
        *,
        pattern: str = "*",
        recursive: bool = False,
    ) -> list[dict[str, Any]]:
        """List a directory in a named file context."""
        with _file_not_found(path):
            return self._core.list_context_dir(context, path, pattern, recursive)

    def list_dir(
        self,
        abspath: str,
        *,
        pattern: str = "*",
        recursive: bool = False,
    ) -> list[dict[str, Any]]:
        """List an absolute InstrumentServer directory."""
        context, relative = self._absolute_context(abspath)
        return self.list_context_dir(context, relative, pattern=pattern, recursive=recursive)

    def download_dir(
        self,
        abspath: str,
        dest_dir: str | Path,
        chunk_size: int = 1 << 20,
        *,
        exclude: Sequence[str] = (),
    ) -> int:
        """Atomically replace a local directory from a server archive.

        *LLM-written.*

        Like :meth:`download_context_dir`, this checks and extracts the
        ZIP archive before replacing the destination. An existing
        destination is moved aside first, so it can briefly be absent.
        The timeout applies to each wait for data, not the entire
        download.

        Parameters
        ----------
        abspath : str
            Absolute instrument directory under a known context root.
        dest_dir : str or pathlib.Path
            Local directory to replace, not merge into. Missing parent
            directories are created.
        chunk_size : int, optional
            Accepted for compatibility; not used.
        exclude : sequence of str, optional
            Slash-separated paths relative to ``abspath`` to omit, along
            with their contents. If the server includes them, they are
            skipped during extraction.

        Returns
        -------
        int
            Number of files extracted, excluding directories.

        Raises
        ------
        FileNotFoundError
            If the server reports that the directory is missing.
        ServerError
            If the path cannot be mapped to a context or the archive
            cannot be downloaded, extracted, or put in place.
        OSError
            If the destination's parent directory cannot be created.
        """
        context, path = self._absolute_context(abspath)
        try:
            return self.download_context_dir(context, path, dest_dir, chunk_size, exclude=exclude)
        except FileNotFoundError as error:
            raise FileNotFoundError(abspath) from error

    def download_context_dir(
        self,
        context: str,
        path: str,
        dest_dir: str | Path,
        chunk_size: int = 1 << 20,
        *,
        exclude: Sequence[str] = (),
    ) -> int:
        """Download a server directory and replace the local destination.

        *LLM-written.*

        The client downloads and checks a ZIP archive before moving the
        extracted directory into place. If the destination already
        exists, it is moved aside first, so it can briefly be absent.
        The server can stream the archive as it builds it. The client's
        timeout limits each wait for a response or more data, not the
        entire download.

        Parameters
        ----------
        context : str
            Name of the server file context.
        path : str
            Directory path relative to the context root, with ``/``
            separators. Use ``""`` for the context root.
        dest_dir : str or pathlib.Path
            Local directory to replace, not merge into. Missing parent
            directories are created.
        chunk_size : int, optional
            Accepted for compatibility; not used.
        exclude : sequence of str, optional
            Slash-separated paths relative to ``path`` to omit, along
            with their contents. If the server includes them, they are
            skipped during extraction.

        Returns
        -------
        int
            Number of files extracted, excluding directories.

        Raises
        ------
        FileNotFoundError
            If the server reports that the directory is missing.
        ServerError
            If the context is unknown or the archive cannot be downloaded,
            extracted, or put in place.
        OSError
            If the destination's parent directory cannot be created.
        """
        destination = Path(dest_dir)
        destination.parent.mkdir(parents=True, exist_ok=True)
        exclude = tuple(exclude)
        try:
            with tempfile.TemporaryDirectory(
                dir=destination.parent,
                prefix=f".{destination.name}.download.",
            ) as work_dir:
                work = Path(work_dir)
                archive = work / "archive.zip"
                extracted = work / "tree"
                extracted.mkdir()
                with _file_not_found(path):
                    self._core.save_archive(context, path, list(exclude), archive)
                count = _extract_archive(archive, extracted, exclude)
                _replace_directory(extracted, destination, work / "previous")
                return count
        except (ServerError, FileNotFoundError):
            raise
        except (OSError, ValueError, RuntimeError, zipfile.BadZipFile) as error:
            raise ServerError(f"could not download qslib-server directory {path!r}: {error}") from error

    def read_context_files(self, context: str, paths: Sequence[str]) -> dict[str, bytes]:
        """Read files of a named context with one archive request, and return
        their contents by path.  Each path is '/'-separated and relative to
        the context, with no empty, '.' or '..' parts.  Files the server does
        not have are left out.

        *LLM-written.*
        """
        return self._core.read_files(context, list(paths))

    def read_context_dir(self, context: str, path: str, *, exclude: Sequence[str] = ()) -> dict[str, bytes]:
        """Read the files under a named-context directory with one archive
        request, and return their contents by '/'-separated relative path.

        *LLM-written.*

        ``exclude`` is as for :meth:`download_dir`.  Hidden files, and files
        in hidden directories, are left out, as they are from listings.
        """
        exclude = tuple(exclude)
        try:
            with tempfile.TemporaryDirectory(prefix="qslib-archive.") as work_dir:
                archive = Path(work_dir) / "archive.zip"
                with _file_not_found(path):
                    self._core.save_archive(context, path, list(exclude), archive)
                return _read_archive(archive, exclude)
        except (ServerError, FileNotFoundError):
            raise
        except (OSError, ValueError, RuntimeError, zipfile.BadZipFile) as error:
            raise ServerError(f"could not read qslib-server directory {path!r}: {error}") from error


@contextmanager
def _file_not_found(path: str) -> Iterator[None]:
    """Convert 404s except unknown contexts to :class:`FileNotFoundError`.

    *LLM-written.*
    """
    try:
        yield
    except ServerError as error:
        if error.status == 404 and error.code != "unknown_context":
            raise FileNotFoundError(path) from error
        raise


class _RemoteFile(io.RawIOBase):
    """Seekable read-only view of a server file using ranged reads.

    *LLM-written.*
    """

    def __init__(self, core: ServerClientCore, context: str, path: str, timeout: float | None):
        self._core = core
        self._context = context
        self._path = path
        self._timeout = timeout
        self._position = 0
        self._size, self._etag = core.file_head(context, path, timeout)

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._position

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self._position, io.SEEK_END: self._size}[whence]
        if base + offset < 0:
            raise ValueError("negative seek position")
        self._position = base + offset
        return self._position

    def readinto(self, buffer: Any) -> int:
        view = memoryview(buffer).cast("B")
        count = min(len(view), self._size - self._position)
        if count <= 0:
            return 0
        data = self._core.file_range(self._context, self._path, self._position, count, self._etag, self._timeout)
        view[:count] = data
        self._position += count
        return count


def _extract_archive(archive: Path, destination: Path, exclude: Sequence[str] = ()) -> int:
    with zipfile.ZipFile(archive) as source:
        members: list[tuple[zipfile.ZipInfo, tuple[str, ...]]] = []
        paths: set[tuple[str, ...]] = set()
        for info in source.infolist():
            parts = _archive_member_parts(info.filename)
            if not parts:
                if info.is_dir():
                    continue
                raise ValueError(f"archive member has no filename: {info.filename!r}")
            if parts in paths:
                raise ValueError(f"duplicate archive member path: {info.filename!r}")
            paths.add(parts)
            if any(in_folder("/".join(parts), path) for path in exclude):
                continue
            members.append((info, parts))

        bad_member = source.testzip()
        if bad_member is not None:
            raise zipfile.BadZipFile(f"CRC check failed for {bad_member!r}")

        file_count = 0
        for info, parts in members:
            output = destination.joinpath(*parts)
            if info.is_dir() or info.filename.endswith("\\"):
                output.mkdir(parents=True, exist_ok=True)
                continue
            output.parent.mkdir(parents=True, exist_ok=True)
            with source.open(info) as input_file, output.open("xb") as output_file:
                shutil.copyfileobj(input_file, output_file)
            file_count += 1
        return file_count


def _read_archive(archive: Path, exclude: Sequence[str] = ()) -> dict[str, bytes]:
    contents: dict[str, bytes] = {}
    with zipfile.ZipFile(archive) as source:
        for info in source.infolist():
            parts = _archive_member_parts(info.filename)
            if info.is_dir() or not parts:
                continue
            name = "/".join(parts)
            if name in contents:
                raise ValueError(f"duplicate archive member path: {info.filename!r}")
            if any(part.startswith(".") for part in parts) or any(in_folder(name, path) for path in exclude):
                continue
            contents[name] = source.read(info)
    return contents


def _replace_directory(staged: Path, destination: Path, backup: Path) -> None:
    had_destination = destination.exists() or destination.is_symlink()
    if had_destination:
        os.replace(destination, backup)
    try:
        os.replace(staged, destination)
    except OSError:
        if had_destination:
            os.replace(backup, destination)
        raise
