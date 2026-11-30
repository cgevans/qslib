# SPDX-FileCopyrightText: 2024 - 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""Experiment operations specific to qslib-server.

*LLM-written.*
"""

from __future__ import annotations

import io
import logging
import zipfile
from contextlib import contextmanager
from datetime import datetime
from typing import TYPE_CHECKING, Generator

from ._machine_server import raise_if_server_auth_error as raise_if_server_auth_error
from ._machine_server import error_log_from_server, run_status_from_server, server_for
from .scpi_commands import AccessLevel
from .server import ServerError, ServerOutcomeUnknown

if TYPE_CHECKING:  # pragma: no cover
    from .experiment import Experiment
    from .machine import Machine
    from .protocol import Protocol
    from .server import ServerClient

log = logging.getLogger(__name__)


def open_stored_eds_without_images(machine: Machine, filename: str) -> zipfile.ZipFile | None:
    """Open a stored EDS archive for selective reading over HTTP.

    *LLM-written.*

    Range requests let the caller extract selected files without downloading
    the whole archive. Return ``None`` for direct SCPI, where the caller reads
    the entire file.
    """
    if machine.backend != "qslib":
        return None
    machine._require_access_cap(AccessLevel.Observer)
    server = server_for(machine, "files")
    return zipfile.ZipFile(server.open_file(filename, context="public_run_complete"))


def direct_exception_for_server_error(error: ServerError, machine: Machine, name: str) -> BaseException:
    """Return the matching QSLib exception, or the original server error.

    *LLM-written.*
    """
    from .experiment import (
        AlreadyExistsCompleteError,
        AlreadyExistsUncollectedError,
        AlreadyExistsWorkingError,
        MachineBusyError,
        MachineInErrorError,
        NotRunningError,
    )
    from .machine import AlreadyCollectedError, RunNotFinishedError

    details = error.details if isinstance(error.details, dict) else {}
    current_value = details.get("current")
    current = run_status_from_server(current_value if isinstance(current_value, dict) else {})
    if error.code == "machine_busy":
        return MachineBusyError(machine, current)
    if error.code == "machine_error":
        return MachineInErrorError(machine, current, error_log_from_server(details.get("errors")))
    if error.code == "working_exists":
        return AlreadyExistsWorkingError(machine, name)
    if error.code == "uncollected_exists":
        return AlreadyExistsUncollectedError(machine, name)
    if error.code == "completed_exists":
        return AlreadyExistsCompleteError(machine, name)
    if error.code == "run_not_found":
        return FileNotFoundError(name)
    if error.code == "run_not_finished":
        return RunNotFinishedError(details)
    if error.code == "already_collected":
        return AlreadyCollectedError(details)
    if error.code == "not_running":
        return NotRunningError(machine, name, current)
    return error


@contextmanager
def run_action_errors(machine: Machine, name: str) -> Generator[None, None, None]:
    """Translate known run-control errors without masking :class:`ServerOutcomeUnknown`.

    *LLM-written.*
    """
    try:
        yield
    except ServerOutcomeUnknown:
        raise
    except ServerError as error:
        raise direct_exception_for_server_error(error, machine, name) from error


def put_protocol_via_server(
    experiment: Experiment,
    machine: Machine,
    server: ServerClient,
    protocol: Protocol,
) -> None:
    """Send the running protocol and its two XML files to qslib-server.

    *LLM-written.*
    """
    tc_xml, qsl_xml = experiment._protocol_xml_pair(protocol)
    try:
        server.put_protocol(
            experiment.runtitle_safe,
            protocol.to_scpi_string(),
            tc_xml.encode(),
            qsl_xml.encode(),
        )
    except ServerOutcomeUnknown:
        raise
    except ServerError as error:
        raise direct_exception_for_server_error(error, machine, experiment.runtitle_safe) from error


def start_run_via_server(
    experiment: Experiment,
    machine: Machine,
    *,
    overwrite: bool | str,
    require_exclusive: bool,
    require_drawer_check: bool,
) -> None:
    """Upload the experiment package and wait for the server to confirm the start.

    *LLM-written.*

    If the start outcome is unknown, leave the local experiment marked as
    running rather than assuming the machine rejected it.
    """
    from .experiment import AlreadyStartedError

    server = server_for(machine, "experiments", mutation=True)
    if not server.allows("stage-package"):
        raise ServerError(
            "qslib-server policy does not allow staging run packages",
            status=403,
            code="forbidden",
            outcome="not_started",
        )
    if not server.has_link("runs"):
        raise ServerError(
            "qslib-server does not provide the 'runs' resource",
            code="unsupported_resource",
            outcome="not_started",
        )

    previous_start = experiment.runstarttime
    previous_state = experiment.runstate

    def restore_local_state() -> None:
        experiment.runstarttime = previous_start
        experiment.runstate = previous_state
        try:
            experiment._update_files()
        except Exception:
            log.warning("Could not rewrite local files while restoring run state", exc_info=True)

    def discard_staged(etag: str) -> None:
        try:
            server.delete_staged_package(experiment.runtitle_safe, etag)
        except (ServerError, OSError):
            log.warning("Could not discard staged package for %s", experiment.runtitle_safe, exc_info=True)

    try:
        server.preflight_run(experiment.runtitle_safe, overwrite=overwrite)
    except ServerError as error:
        if error.code in {"machine_busy", "machine_error", "working_exists", "uncollected_exists", "completed_exists"}:
            raise direct_exception_for_server_error(error, machine, experiment.runtitle_safe) from error
        raise

    if experiment.runstate != "INIT":
        raise AlreadyStartedError(experiment.runtitle_safe, experiment.runstate)
    experiment.runstarttime = datetime.now()
    experiment.runstate = "RUNNING"
    experiment._update_files()
    package_stream = io.BytesIO()
    try:
        experiment.save_file(package_stream)
        package_etag = server.stage_package(experiment.runtitle_safe, package_stream.getvalue())
    except BaseException:
        # Staging cannot start a run, so local run state is restored even
        # when the staged-package outcome is unknown.
        restore_local_state()
        raise

    try:
        operation = server.start_run(
            experiment.runtitle_safe,
            package_etag,
            overwrite=overwrite,
            require_exclusive=require_exclusive,
            require_drawer_check=require_drawer_check,
        )
        server.wait_operation(operation, timeout=130.0)
    except ServerOutcomeUnknown:
        raise
    except ServerError as error:
        restore_local_state()
        discard_staged(package_etag)
        raise direct_exception_for_server_error(error, machine, experiment.runtitle_safe) from error
    discard_staged(package_etag)
    log.info("Run %s started on %s through qslib-server.", experiment.runtitle_safe, machine.host)
