"""Deploy qslib-server over an InstrumentServer connection.

*LLM-written.*

The wrapper checks the HTTP endpoint first and reuses a server that reports
ready. It leaves a responding server alone even if it never becomes ready.
If the endpoint cannot be reached and a binary is supplied, installation
uses the same Rust code as qs-monitor.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from ._qslib import ServerDeployment, ServerDeploymentError
from .scpi_commands import AccessLevel
from .server import DEFAULT_SERVER_PORT, ServerClient, ServerError, ServerUnavailable

if TYPE_CHECKING:
    from .machine import Machine


_DEFAULT_FILE_ROOT = "/data/vendor/IS"


def _raise_if_server_auth_error(error: BaseException) -> None:
    if isinstance(error, ServerError) and error.status in {401, 403}:
        raise error


def ensure_server(
    machine: Machine,
    binary: str | bytes | None = None,
    *,
    listen: str,
    remote_path: str = "/data/qslib-server",
    file_root: str = _DEFAULT_FILE_ROOT,
    unauthenticated_role: Literal["observer"] | None = None,
    extra_args: tuple[str, ...] = (),
    timeout: float = 5.0,
) -> ServerClient:
    if machine.backend != "scpi":
        raise ValueError("Server deployment requires a Machine using the SCPI backend")
    client = machine.server

    try:
        health = client.health()
    except ServerError as error:
        _raise_if_server_auth_error(error)
        if not isinstance(error, ServerUnavailable):
            raise
    else:
        if health.get("ready") is True:
            return client

        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            time.sleep(0.1)
            try:
                health = client.health()
            except ServerError as error:
                _raise_if_server_auth_error(error)
                continue
            if health.get("ready") is True:
                return client
        raise ServerError("qslib-server answered /health but did not report ready; refusing to redeploy over it")

    if binary is None:
        raise ServerError("qslib-server is not running and no `binary` was provided to deploy")
    if unauthenticated_role not in {None, "observer"}:
        raise ValueError("unauthenticated_role must be observer or None")

    deployment = ServerDeployment(
        remote_path=remote_path,
        file_root=file_root,
        listen=listen,
        token=machine.server_token or None,
        token_name="qslib-bootstrap",
        unauthenticated_observer=unauthenticated_role == "observer",
        extra_args=list(extra_args),
        lock_owner=f"qslib {machine.host}",
        start_timeout=timeout,
        scpi_password=machine.password or None,
    )
    data = Path(binary).read_bytes() if isinstance(binary, str) else binary
    port = DEFAULT_SERVER_PORT if machine.server_port is None else machine.server_port

    with machine.ensured_connection(AccessLevel.Controller):
        try:
            deployment.deploy(machine.connection, data, machine.host, port)
        except ServerDeploymentError as error:
            raise _server_error(*error.args) from error
    client.clear_capability_cache()
    return client


def _server_error(code: str, message: str, details: dict) -> ServerError:
    if code == "deployment_locked":
        return ServerError(
            f"another deployment may be active: {message}",
            code=code,
            retryable=True,
            outcome="not_started",
            details=details,
        )
    if code == "deployment_rollback_failed":
        return ServerError(message, code=code, outcome="unknown", details=details)
    if code == "deployment_cleanup_failed":
        outcome = "applied" if details.get("deployed") else "unknown"
        return ServerError(message, code=code, outcome=outcome, details=details)
    return ServerError(message, code=code)
