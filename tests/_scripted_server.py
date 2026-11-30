# SPDX-FileCopyrightText: 2024 - 2026 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

"""A local HTTP server with scripted replies, for testing the qslib-server client."""

from __future__ import annotations

import http.client
import json
import socketserver
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from typing import Any, Callable

RELATIONS = {
    "capabilities": "/api/v1/capabilities",
    "health": "/health",
    "events": "/api/v1/events",
    "instrument-status": "/api/v1/instrument/status",
    "instrument-errors": "/api/v1/instrument/errors",
    "instrument-power": "/api/v1/instrument/power",
    "instrument-block": "/api/v1/instrument/block",
    "instrument-indicator": "/api/v1/instrument/indicator",
    "instrument-indicator-off": "/api/v1/instrument/indicator/actions/off",
    "instrument-drawer": "/api/v1/instrument/drawer",
    "instrument-cover": "/api/v1/instrument/cover",
    "instrument-restart": "/api/v1/instrument/actions/restart",
    "experiments": "/api/v1/experiments",
    "experiment": "/api/v1/experiments/{name}",
    "experiment-package": "/api/v1/experiments/{name}/package",
    "runs": "/api/v1/runs",
    "run": "/api/v1/runs/{name}",
    "run-action": "/api/v1/runs/{name}/actions/{action}",
    "run-protocol": "/api/v1/runs/{name}/protocol",
    "run-eds": "/api/v1/runs/{name}/eds",
    "run-preflight": "/api/v1/runs/preflight{?experiment,overwrite}",
    "current-run": "/api/v1/runs/current",
    "current-protocol": "/api/v1/runs/current/protocol",
    "operation": "/api/v1/operations/{id}",
    "file": "/api/v1/files/{context}/{+path}",
    "directory": "/api/v1/directories/{context}/{+path}",
    "archive": "/api/v1/archives/{context}/{+path}",
    "scpi": "/api/v1/scpi",
}

TEMPLATES = ("put-file", "stage-package", "start-run", "run-action", "set-power")


def entry_document(links: dict[str, str] | None = None, templates: tuple[str, ...] = TEMPLATES) -> dict:
    return {
        "api_version": "v1",
        "_links": {f"qs:{rel}": {"href": href} for rel, href in (RELATIONS if links is None else links).items()},
        "_templates": {key: {"method": "POST"} for key in templates},
    }


@dataclass
class Request:
    method: str
    target: str
    headers: dict[str, str]
    body: bytes

    @property
    def path(self) -> str:
        return urllib.parse.urlsplit(self.target).path

    @property
    def query(self) -> dict[str, list[str]]:
        return urllib.parse.parse_qs(urllib.parse.urlsplit(self.target).query)

    def json(self) -> Any:
        return json.loads(self.body)


@dataclass
class Reply:
    status: int = 200
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    #: Bytes sent instead of a well-formed response.
    raw: bytes | None = None
    #: Stop after this many bytes of the body, then close the connection.
    cut: int | None = None
    #: Seconds to wait before closing the connection.
    hold: float = 0.0
    #: Send the body in pieces of this many bytes, this many seconds apart.
    pace: tuple[int, float] | None = None


def json_reply(value: Any, status: int = 200, headers: dict[str, str] | None = None) -> Reply:
    return Reply(status, json.dumps(value).encode(), {"Content-Type": "application/json", **(headers or {})})


def error_reply(status: int, code: str, message: str, **fields: Any) -> Reply:
    return json_reply({"error": {"code": code, "message": message, **fields}}, status)


_REASONS = {200: "OK", 202: "Accepted", 206: "Partial Content", 404: "Not Found"}


class ScriptedServer:
    """Answer each request with ``handler(request)``.

    The entry document is served unless ``entry`` is ``None`` or the handler
    answers ``/api/v1`` itself. A handler result of ``None`` is a 404 error.
    """

    def __init__(self, handler: Callable[[Request], Reply | None], *, entry: dict | None = None, serve_entry=True):
        self.handler = handler
        self.entry = entry_document() if entry is None and serve_entry else entry
        self.requests: list[Request] = []
        outer = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                head = b""
                while b"\r\n\r\n" not in head:
                    chunk = self.request.recv(65536)
                    if not chunk:
                        return
                    head += chunk
                head, _, body = head.partition(b"\r\n\r\n")
                lines = head.decode("latin-1").split("\r\n")
                method, target, _version = lines[0].split(" ", 2)
                headers = {}
                for line in lines[1:]:
                    name, _, value = line.partition(":")
                    headers[name.strip().lower()] = value.strip()
                length = int(headers.get("content-length", 0))
                while len(body) < length:
                    chunk = self.request.recv(65536)
                    if not chunk:
                        break
                    body += chunk
                request = Request(method, target, headers, body)
                outer.requests.append(request)
                reply = outer._reply(request)
                data = outer._encode(reply, method)
                if reply.pace is None:
                    self.request.sendall(data)
                else:
                    size, delay = reply.pace
                    start = len(data) - len(reply.body)
                    self.request.sendall(data[:start])
                    for offset in range(start, len(data), size):
                        time.sleep(delay)
                        self.request.sendall(data[offset : offset + size])
                time.sleep(reply.hold)

        self._server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self.host, self.port = self._server.server_address[:2]
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def _reply(self, request: Request) -> Reply:
        reply = self.handler(request)
        if reply is None and request.method == "GET" and request.path == "/api/v1" and self.entry is not None:
            reply = json_reply(self.entry)
        if reply is None:
            reply = error_reply(404, "not_found", "API resource not found", retryable=False, outcome="not_started")
        return reply

    @staticmethod
    def _encode(reply: Reply, method: str) -> bytes:
        if reply.raw is not None:
            return reply.raw
        headers = {"content-length": str(len(reply.body))}
        headers.update((name.lower(), value) for name, value in reply.headers.items())
        headers["connection"] = "close"
        head = f"HTTP/1.1 {reply.status} {_REASONS.get(reply.status, 'Status')}\r\n"
        head += "".join(f"{name}: {value}\r\n" for name, value in headers.items())
        body = b"" if method == "HEAD" else reply.body
        if reply.cut is not None:
            body = body[: reply.cut]
        return head.encode() + b"\r\n" + body

    def paths(self, method: str | None = None) -> list[str]:
        """The targets requested, other than the entry document."""
        return [
            request.target
            for request in self.requests
            if request.target != "/api/v1" and (method is None or request.method == method)
        ]

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()

    def __enter__(self) -> ScriptedServer:
        return self

    def __exit__(self, *_args: Any) -> None:
        self.close()


class RecordingProxy(ScriptedServer):
    """Forward requests to a server, recording each one in ``calls``.

    A response whose path ends with a key of ``cuts`` is cut off after that
    many bytes of its body, once.
    """

    def __init__(self, host: str, port: int):
        self.upstream = (host, port)
        self.calls: list[dict[str, Any]] = []
        self.cuts: dict[str, int] = {}
        super().__init__(self._forward, serve_entry=False)

    def _forward(self, request: Request) -> Reply:
        connection = http.client.HTTPConnection(*self.upstream, timeout=30)
        headers = {
            name: value
            for name, value in request.headers.items()
            if name not in {"host", "connection", "content-length"}
        }
        connection.request(request.method, request.target, body=request.body or None, headers=headers)
        response = connection.getresponse()
        body = response.read()
        connection.close()
        reply_headers = {
            name.lower(): value
            for name, value in response.getheaders()
            if name.lower() not in {"transfer-encoding", "connection"}
        }
        if request.method != "HEAD":
            reply_headers.pop("content-length", None)
        self.calls.append(
            {
                "path": request.target,
                "method": request.method,
                "headers": request.headers,
                "status": response.status,
                "length": len(body),
            }
        )
        reply = Reply(response.status, body, reply_headers)
        for suffix in list(self.cuts):
            if request.path.endswith(suffix):
                reply.cut = self.cuts.pop(suffix)
                break
        return reply


class CapabilityLinks:
    """For test doubles that describe a server only by ``capabilities()``:
    advertise the relations of its resources, and allow writes and controls
    as its ``file_writes`` and ``controls`` flags say."""

    def has_link(self, rel: str) -> bool:
        from qslib._machine_server import _RESOURCE_RELS

        resources = self.capabilities().get("resources", [])  # type: ignore[attr-defined]
        return any(_RESOURCE_RELS.get(resource, resource) == rel for resource in resources)

    def allows(self, template_key: str, *, group: str | None = None) -> bool:
        flag = "file_writes" if template_key in {"put-file", "stage-package"} else "controls"
        return bool(self.capabilities().get(flag, False))  # type: ignore[attr-defined]
