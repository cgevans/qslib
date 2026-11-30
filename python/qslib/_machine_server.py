# SPDX-FileCopyrightText: 2024 - 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Operations for the qslib-server backend.

*LLM-written.*
"""

from __future__ import annotations

import math
import posixpath
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Literal

from ._qslib import ErrorLogEntry, MachineStatus, RunStatus, StatusLedColor, StatusLedMode, StatusLedState
from ._util import ACQUISITION_IMAGE_DIR
from .protocol import Protocol
from .scpi_commands import AccessLevel
from .server import (
    ProgressCallback,
    ServerClient,
    ServerError,
    _scpi_path_parts,
)

if TYPE_CHECKING:  # pragma: no cover
    from pathlib import Path

    from .machine import FileListInfo, Machine

#: Entry-document relation whose presence marks each capability resource.
_RESOURCE_RELS = {
    "files": "file",
    "directories": "directory",
    "archives": "archive",
    "experiments": "experiments",
    "runs": "runs",
    "instrument": "instrument-status",
    "operations": "operation",
    "events": "events",
}

#: Entry-document template whose presence marks each resource's mutations.
_RESOURCE_MUTATION_TEMPLATES = {
    "runs": "run-action",
    "experiments": "start-run",
    "instrument": "set-power",
}


def raise_if_server_auth_error(error: BaseException) -> None:
    """Re-raise HTTP 401 and 403 errors when an optional read fails.

    *LLM-written.*
    """
    if isinstance(error, ServerError) and error.status in {401, 403}:
        raise error


def _file_location(path: str, *, context: str | None = None, leaf: str = "FILE") -> tuple[str, str]:
    leaf = leaf.upper()
    if leaf not in {"FILE", "EXP"} or "${" in path:
        raise NotImplementedError(f"qslib-server cannot resolve {leaf} path {path!r}")
    if context is None:
        prefix, separator, relative = path.partition(":")
        if separator:
            context, path = prefix, relative
    context = (context or "").removesuffix(":").lower()
    if context in {"", "file"}:
        context = "experiments" if leaf == "EXP" else "default"
    return context, "/".join(_scpi_path_parts(path))


def _join_scpi_path(prefix: str, relative: str) -> str:
    if not prefix or not relative:
        return prefix or relative
    if prefix.endswith(":"):
        return prefix + relative
    return posixpath.join(prefix, relative)


def server_for(machine: Machine, resource: str, *, mutation: bool = False) -> ServerClient:
    """Return the client if the server advertises the resource and any required write template.

    *LLM-written.*
    """
    server = machine.server
    if not server.has_link(_RESOURCE_RELS.get(resource, resource)):
        raise ServerError(
            f"configured qslib-server does not provide the {resource!r} resource",
            code="unsupported_resource",
            outcome="not_started",
        )
    if mutation:
        if resource == "files":
            if not server.allows("put-file"):
                raise ServerError(
                    "file writes are disabled by qslib-server policy",
                    status=403,
                    code="forbidden",
                    outcome="not_started",
                )
        elif not server.allows(_RESOURCE_MUTATION_TEMPLATES.get(resource, "set-power")):
            raise ServerError(
                "instrument controls are disabled by qslib-server policy",
                status=403,
                code="forbidden",
                outcome="not_started",
            )
    return server


def run_status_from_server(value: dict[str, Any]) -> RunStatus:
    stage = value.get("stage", -1)
    return RunStatus(
        name=value.get("name", "-"),
        stage=stage,
        stage_name=value.get("stage_name", str(stage)),
        num_stages=value.get("num_stages", -1),
        cycle=value.get("cycle", -1),
        num_cycles=value.get("num_cycles", -1),
        step=value.get("step", -1),
        point=value.get("point", -1),
        state=value.get("state", "Unknown"),
    )


def _temperature(value: float | None) -> float:
    """Read a temperature from server JSON, where the server writes NaN as null.

    *LLM-written.*
    """
    return math.nan if value is None else value


def machine_status_from_server(value: dict[str, Any]) -> MachineStatus:
    return MachineStatus(
        drawer=value.get("drawer", "Unknown"),
        cover=value.get("cover", "Unknown"),
        lamp_status=value.get("lamp_status", "unknown"),
        sample_temperatures=[_temperature(number) for number in value.get("sample_temperatures_c", [])],
        block_temperatures=[_temperature(number) for number in value.get("block_temperatures_c", [])],
        cover_temperature=_temperature(value.get("cover_temperature_c", 0.0)),
        target_temperatures={
            key: _temperature(number) for key, number in value.get("target_temperatures_c", {}).items()
        },
        target_controlled=value.get("target_controlled", {}),
        led_temperature=_temperature(value.get("led_temperature_c", 0.0)),
    )


def error_log_from_server(value: Any) -> list[ErrorLogEntry]:
    """Convert error log entries from a server response.

    *LLM-written.*
    """
    return [
        ErrorLogEntry(
            str(entry.get("line", "")),
            **{key: entry.get(key) for key in ("timestamp", "severity", "subsystem", "id", "text", "data")},
        )
        for entry in (value if isinstance(value, list) else [])
        if isinstance(entry, dict)
    ]


def run_status(machine: Machine) -> RunStatus:
    server = server_for(machine, "runs")
    return run_status_from_server(server.current_run())


def machine_status(machine: Machine) -> MachineStatus:
    server = server_for(machine, "instrument")
    return machine_status_from_server(server.instrument_status())


def errors(machine: Machine, limit: int | None = 100) -> list[ErrorLogEntry]:
    server = server_for(machine, "instrument")
    return error_log_from_server(server.instrument_errors(limit))


def drawer_open(machine: Machine) -> None:
    server = server_for(machine, "instrument", mutation=True)
    server.set_drawer("open", lower_cover=False, verify=True)


def drawer_close(machine: Machine, lower_cover: bool = True, check: bool = True) -> None:
    server = server_for(machine, "instrument", mutation=True)
    server.set_drawer("closed", lower_cover=lower_cover, verify=check)


def cover_lower(machine: Machine, check: bool = True, ensure_drawer: bool = True) -> None:
    server = server_for(machine, "instrument", mutation=True)
    server.set_cover("down", verify=check, ensure_drawer=ensure_drawer)


def set_status_led(machine: Machine, color: StatusLedColor | str, mode: StatusLedMode | str = "on") -> None:
    server = server_for(machine, "instrument", mutation=True)
    color_name = str(getattr(color, "value", color)).split(".")[-1]
    mode_name = str(getattr(mode, "value", mode)).split(".")[-1]
    server.set_indicator(color_name, mode_name)


def status_led_off(machine: Machine) -> None:
    server = server_for(machine, "instrument", mutation=True)
    server.indicator_off()


def compile_eds(machine: Machine, run_name: str) -> None:
    server = server_for(machine, "runs", mutation=True)
    from .machine import AlreadyCollectedError, RunNotFinishedError

    operation = server.run_action(run_name, "compile")
    try:
        server.wait_operation(operation, timeout=610.0)
    except ServerError as error:
        if error.code == "run_not_found":
            raise FileNotFoundError(run_name) from error
        if error.code == "run_not_finished":
            raise RunNotFinishedError(error.details) from error
        if error.code == "already_collected":
            raise AlreadyCollectedError(error.details) from error
        if error.code == "completed_exists":
            from .experiment import AlreadyExistsCompleteError

            raise AlreadyExistsCompleteError(machine, run_name) from error
        raise


def status_led(machine: Machine) -> StatusLedState:
    indicator = server_for(machine, "instrument").instrument_status()["indicator"]
    return StatusLedState.from_bytes(f"{indicator.get('color') or '-'} {indicator.get('mode', 'off')}".encode())


def set_status_led_property(
    machine: Machine, value: StatusLedColor | str | tuple[StatusLedColor | str, StatusLedMode | str]
) -> None:
    color, mode = value if isinstance(value, tuple) else (value, "on")
    set_status_led(machine, color, mode)


def block(machine: Machine) -> tuple[bool, float]:
    state = server_for(machine, "instrument").instrument_status()["block"]
    return bool(state["enabled"]), float(_temperature(state["target_c"]))


def set_block_property(machine: Machine, value: float | None | bool | tuple[bool, float]) -> None:
    server = server_for(machine, "instrument", mutation=True)
    if value is None or value is False:
        server.set_block(False)
    elif value is True:
        server.set_block(True)
    elif isinstance(value, tuple):
        server.set_block(bool(value[0]), float(value[1]))
    else:
        server.set_block(True, float(value))


def _run_action(machine: Machine, action: str) -> None:
    server = server_for(machine, "runs", mutation=True)
    current = server.current_run().get("name", "")
    operation = server.run_action(str(current), action)
    if action == "abort":
        # Allow for the server's 120-second abort deadline and state verification.
        server.wait_operation(operation, timeout=180.0)
    else:
        server.wait_operation(operation)


def pause_current_run(machine: Machine) -> None:
    _run_action(machine, "pause")


def resume_current_run(machine: Machine) -> None:
    _run_action(machine, "resume")


def stop_current_run(machine: Machine) -> None:
    _run_action(machine, "stop")


def abort_current_run(machine: Machine) -> None:
    _run_action(machine, "abort")


def read_file(
    machine: Machine,
    path: str,
    context: str | None = None,
    leaf: str = "FILE",
    encoding: Literal["base64", "plain"] = "base64",
) -> bytes:
    context_name, relative = _file_location(path, context=context, leaf=leaf)
    data = server_for(machine, "files").get_file(relative, context=context_name)
    assert data is not None
    return data


def _get_log_from_byte(machine: Machine, name: str | bytes, byte: int) -> bytes:
    from .machine import _checked_log_name

    run_name = _checked_log_name(name)
    try:
        data = server_for(machine, "files").get_file(
            f"{run_name}/apldbio/sds/messages.log",
            context="experiments",
            range_start=byte,
        )
    except ServerError as error:
        if error.status == 416:
            return b""
        raise
    assert data is not None
    return data


def write_file(machine: Machine, path: str, data: str | bytes) -> None:
    context, relative = _file_location(path)
    server = server_for(machine, "files", mutation=True)
    server.put_file(relative, data.encode() if isinstance(data, str) else data, context=context)


def list_files(
    machine: Machine, path: str, *, leaf: str = "FILE", verbose: bool = False, recursive: bool = False
) -> list[str] | list[FileListInfo]:
    from .machine import FileListInfo

    server = server_for(machine, "files")
    if recursive and not verbose:
        raise NotImplementedError
    context, relative = _file_location(path, leaf=leaf)
    parts = relative.split("/")
    first_glob = next(
        (index for index, part in enumerate(parts) if any(char in part for char in "*?[")),
        None,
    )
    if first_glob is None:
        directory = relative
        pattern = "*"
        prefix = path.rstrip("/")
    else:
        directory = "/".join(parts[:first_glob])
        pattern = "/".join(parts[first_glob:])
        glob_offset = min(path.index(char) for char in "*?[" if char in path)
        separator = max(
            path.rfind("/", 0, glob_offset),
            path.rfind("\\", 0, glob_offset),
            path.rfind(":", 0, glob_offset),
        )
        prefix = path[: separator + 1].rstrip("/\\") if separator >= 0 else ""
    entries = server.list_context_dir(context, directory, pattern=pattern, recursive=recursive)
    if not verbose:
        return [
            _join_scpi_path(prefix, str(item["path"])) + ("/" if item["type"] == "folder" else "") for item in entries
        ]
    result: list[FileListInfo] = []
    for item in entries:
        attributes = dict(item.get("attributes") or {})
        info = FileListInfo(
            path=_join_scpi_path(prefix, str(item["path"])),
            type=str(item["type"]),
            size=int(item["size"]),
            mtime=datetime.fromtimestamp(float(item["mtime"]), tz=timezone.utc),
            atime=datetime.fromtimestamp(float(item["atime"]), tz=timezone.utc),
            ctime=datetime.fromtimestamp(float(item["ctime"]), tz=timezone.utc),
        )
        info.update(attributes)  # type: ignore[typeddict-item]
        result.append(info)
    return result


def download_dir(
    machine: Machine,
    remote_dir: str,
    dest_dir: str | Path,
    *,
    leaf: str = "FILE",
    include_images: bool = True,
) -> None:
    machine._require_access_cap(AccessLevel.Observer)
    context, relative = _file_location(remote_dir, leaf=leaf)
    try:
        server_for(machine, "files").download_context_dir(
            context,
            relative,
            dest_dir,
            exclude=() if include_images else (ACQUISITION_IMAGE_DIR,),
        )
    except FileNotFoundError as error:
        raise FileNotFoundError(remote_dir) from error


def _archive_unavailable(error: ServerError) -> bool:
    """Whether a refused archive request should be followed by per-file
    reads, which report errors for each path.

    *LLM-written.*
    """
    if error.code in {"unsupported_resource", "archive_busy"}:
        return True
    return error.status is not None and 400 <= error.status < 500 and error.status != 401


def read_files(
    machine: Machine,
    paths: Sequence[str],
    *,
    leaf: str = "FILE",
    failures: dict[str, Exception] | None = None,
) -> tuple[dict[str, bytes], list[str]]:
    """Read files with one archive request for each file context, leaving out
    files that do not exist.  Return the contents read, and the paths still
    to be read one by one: all of them if the server cannot send these
    archives, and those of each context whose archive it refuses.

    *LLM-written.*

    Without ``failures``, any other error is raised.  With it, the error is
    recorded for each path of that context, and the other contexts are read.
    """
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "files")
    if not server.has_link("archive-files"):
        return {}, list(paths)
    unread: list[str] = []
    by_context: dict[str, dict[str, list[str]]] = {}
    for path in paths:
        try:
            context, relative = _file_location(path, leaf=leaf)
        except (NotImplementedError, ValueError):
            unread.append(path)
            continue
        if not relative:
            unread.append(path)
            continue
        by_context.setdefault(context, {}).setdefault(relative, []).append(path)
    found: dict[str, bytes] = {}
    for context, relatives in by_context.items():
        context_paths = [path for group in relatives.values() for path in group]
        try:
            files = server.read_context_files(context, list(relatives))
        except Exception as error:
            if isinstance(error, ServerError) and _archive_unavailable(error):
                unread.extend(context_paths)
                continue
            if failures is None:
                raise
            failures.update(dict.fromkeys(context_paths, error))
            continue
        for relative, data in files.items():
            for path in relatives.get(relative, ()):
                found[path] = data
    return found, unread


def read_dir_files(
    machine: Machine, path: str, *, leaf: str = "FILE", include_images: bool = True
) -> dict[str, bytes] | None:
    """Read the files under a directory with one archive request, or return
    None if the server cannot send or refuses the archive, so that the files
    can be listed and read with ``Machine.read_files``.

    *LLM-written.*
    """
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "files")
    if not server.has_link(_RESOURCE_RELS["archives"]):
        return None
    context, relative = _file_location(path, leaf=leaf)
    try:
        return server.read_context_dir(
            context,
            relative,
            exclude=() if include_images else (ACQUISITION_IMAGE_DIR,),
        )
    except FileNotFoundError as error:
        raise FileNotFoundError(path.strip('"')) from error
    except ServerError as error:
        if _archive_unavailable(error):
            return None
        raise


def download_file(
    machine: Machine,
    path: str,
    dest: str | Path,
    *,
    context: str | None = None,
    progress: ProgressCallback | None = None,
) -> dict[str, Any]:
    context_name, relative = _file_location(path, context=context)
    machine._require_access_cap(AccessLevel.Observer)
    return server_for(machine, "files").download_file(relative, dest, context=context_name, progress=progress)


def running_protocol(machine: Machine) -> Protocol:
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "runs")
    run = server.current_run()
    name = str(run.get("name", "-"))
    if name == "-" or str(run.get("state", "")).lower() == "idle":
        raise ValueError("Nothing is currently running.")
    protocol = server.get_running_protocol()
    return Protocol.from_scpi_string(str(protocol["scpi"]))


def zone_count(machine: Machine) -> int:
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "instrument")
    return int(server.instrument_status()["zone_count"])


def drawer_position(machine: Machine) -> str:
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "instrument")
    return str(server.instrument_status()["drawer"])


def cover_position(machine: Machine) -> str:
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "instrument")
    return str(server.instrument_status()["cover"])


def power(machine: Machine) -> bool:
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "instrument")
    return bool(server.instrument_status()["power_enabled"])


def set_power(machine: Machine, enabled: bool) -> None:
    machine._require_access_cap(AccessLevel.Controller)
    server = server_for(machine, "instrument", mutation=True)
    server.set_power(enabled)


def current_run_name(machine: Machine) -> str | None:
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "runs")
    status = server.current_run()
    if str(status.get("state", "")).lower() == "idle" or status.get("name") == "-":
        return None
    return str(status["name"])


def restart_system(machine: Machine, force: bool = False) -> None:
    machine._require_access_cap(AccessLevel.Controller)
    server = server_for(machine, "instrument", mutation=True)
    operation = server.restart_instrument(force=force)
    # Restart may close HTTP after acceptance; inspect the operation.
    server.wait_operation(operation)
