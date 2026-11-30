# SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
# SPDX-License-Identifier: EUPL-1.2

import asyncio
import hmac
import re
import secrets
import socket
import socketserver
from contextlib import contextmanager
from multiprocessing import get_context

import pytest

from qslib import AccessLevel, Machine
from qslib._qslib import CommandError, QSConnection
from qslib.scpi_commands import AuthError


def crcb(crlist):
    async def _fakeserver_runner(sr: asyncio.StreamReader, sw: asyncio.StreamWriter):
        acc = "Guest"

        sw.write(b"READy -session=12345 -product=QuantStudio3_5 -version=1.3.0 -build=001 -capabilities=Index\n")
        await sw.drain()

        while not sr.at_eof():
            line = await sr.readline()
            print(line)
            if x := re.match(rb"(\d+) ACC (\w+)", line, re.IGNORECASE):
                sw.write(b"OK " + x.group(1) + b"\n")
                acc = x.group(2).decode()
                continue

            if x := re.match(rb"(\d+) ACC?", line, re.IGNORECASE):
                sw.write(b"OK " + x.group(1) + f" -stealth=False -exclusive=False {acc}".encode() + b"\n")
                continue

            if x := re.match(rb"(\d+) QUIT", line, re.IGNORECASE):
                sw.write(b"OK " + x.group(1) + b"\n")
                await sw.drain()
                sw.close()
                return

            if x := re.match(rb"(\d+) TESTKILLSERVER", line):
                sw.close()
                return

            if x := re.match(rb"(\d+) TESTERRORSERVER", line):
                sw.write(b"ERRor " + x.group(1) + b" testerror\n")
                await sw.drain()

            if x := re.match(rb"(\d+) TESTUNKNOWNRESPSERVER", line):
                sw.write(b"UNKNOWNCOMMAND " + x.group(1) + b" testerror\n")
                await sw.drain()
                sw.write(b"OK " + x.group(1) + b"\n")
                await sw.drain()

            if x := re.match(rb"(\d+) DOUBLEOK", line):
                sw.write(b"OK 12345 doubleok\n")
                await sw.drain()
                sw.write(b"OK " + x.group(1) + b"\n")
                await sw.drain()

            if x := re.match(rb"(\d+) TESTNEXTSERVER", line):
                sw.write(b"NEXT " + x.group(1) + b"\n")
                await sw.drain()
                sw.write(b"MESSage testservermessage ueao\n")
                await sw.drain()
                sw.write(b"MESSage testservermessage 123456789.021 ueao\n")
                await sw.drain()
                sw.write(b"OK " + x.group(1) + b"\n")
                await sw.drain()

            if x := re.match(rb"TESTNEXTSERVER", line):
                sw.write(b"NEXT " + line[:-1] + b"\n")
                await sw.drain()
                sw.write(b"MESSage testservermessage ueao\n")
                await sw.drain()
                sw.write(b"MESSage testservermessage 123456789.021 ueao\n")
                await sw.drain()
                sw.write(b"OK " + line[:-1] + b" return message" + b"\n")
                await sw.drain()

            if x := re.match(rb"(\d+) TESTNEXTSERVERDELAY", line):
                sw.write(b"NEXT " + x.group(1) + b"\n")
                await sw.drain()
                sw.write(b"MESSage testservermessage ueao\n")
                await asyncio.sleep(1)
                await sw.drain()
                sw.write(b"OK " + x.group(1) + b"\n")
                await sw.drain()

            for com, resp in crlist.items():
                if x := re.match(rb"(\d+) " + re.escape(com.encode()), line):
                    sw.write(b"OK " + x.group(1) + b" " + resp.encode() + b"\n")
                    await sw.drain()
                    break

    return _fakeserver_runner


# # @pytest.mark.parametrize("ssl", [True, False])
# @pytest.mark.asyncio
# async def test_responses():
#     srv = await asyncio.start_server(crcb({}), "localhost", 53533)

#     async with srv:
#         m = Machine("localhost", port=53533, ssl=False)

#         m.connect()

#         with pytest.raises(Exception):
#             m.run_command("TESTERRORSERVER")

#         m.run_command("TESTUNKNOWNRESPSERVER")
#         # FIXME: this should check logs

#         m.run_command_to_ack("TESTNEXTSERVER")

#         m.run_command("TESTNEXTSERVER")

#         m.run_command("TESTNEXTSERVERDELAY")

#         m.disconnect()


# @pytest.mark.asyncio
# async def test_connection():
#     srv = await asyncio.start_server(crcb({}), "localhost", 53533)

#     async with srv:
#         m = Machine("localhost", port=53533, ssl=False)

#         assert m.connected is False

#         m.connect()

#         assert m.connected is True

#         m.disconnect()

#         assert m.connected is False

#         m = Machine("localhost", port=53533, ssl=False)

#         m.connect()

#         assert m.connected is True

#         assert m._connection is not None

#         m._connection._protocol.waiting_commands.append((b"12345", None))

#         with pytest.raises(ConnectionError):
#             m.run_command_bytes(b"TESTKILLSERVER")

#         assert m.connected is False


# @pytest.mark.asyncio
# async def test_acc_level_set():
#     srv = await asyncio.start_server(crcb({}), "localhost", 53533)

#     async with srv:
#         m = Machine("localhost", port=53533, ssl=False)

#         with m:
#             with m.at_access("Observer"):
#                 assert m.get_access_level() == ("Observer", False, False)

#             m.set_access_level("Observer")


# @pytest.mark.asyncio
# async def test_runtitle():
#     srv = await asyncio.start_server(crcb({"RUNTitle?": "aoeu"}), "localhost", 53533)

#     async with srv:
#         with Machine("localhost", port=53533, ssl=False) as m:
#             assert m.current_run_name == "aoeu"


# @pytest.mark.asyncio
# async def test_runtitle_not_running():
#     srv = await asyncio.start_server(crcb({"RUNTitle?": "-"}), "localhost", 53533)

#     async with srv:
#         with Machine("localhost", port=53533, ssl=False) as m:
#             assert m.current_run_name is None


# @pytest.mark.asyncio
# async def test_quote():
#     msg = "<quote>a\nu\n\n \n <quote.2>C\n</quote.2>\n  </quote>"
#     srv = await asyncio.start_server(crcb({"TESTQUOTE": msg}), "localhost", 53533)

#     async with srv:
#         with Machine("localhost", port=53533, ssl=False) as m:
#             assert m.run_command("TESTQUOTE") == msg


# @pytest.mark.skip  # FIXME
# @pytest.mark.asyncio
# async def test_invalid_quote():
#     msg = "<quote>a\nu\n</quote.2>\n  </quote>"
#     srv = await asyncio.start_server(crcb({"TESTQUOTE": msg}), "localhost", 53533)

#     async with srv:
#         with Machine("localhost", port=53533, ssl=False) as m:
#             with pytest.raises(ConnectionError):
#                 m.run_command("TESTQUOTE")


# @pytest.mark.asyncio
# async def test_nonuid_nonreturn():
#     srv = await asyncio.start_server(crcb({}), "localhost", 53533)

#     async with srv:
#         qsa = QSConnection("localhost", 53533, ssl=False)

#         assert qsa.connected is False

#         async with qsa:
#             assert b"return message\n" == await qsa.run_command(
#                 "TESTNEXTSERVER", uid=False, just_ack=False
#             )

#             qsa._protocol.waiting_commands.append((b"12345", None))
#             await qsa._protocol.run_command("DOUBLEOK")


# Fake server for the authentication tests. It runs in another process because
# the QSConnection constructor holds the GIL while connecting.

PASSWORD = "correctpassword"


class _AuthHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        self.wfile.write(b"READy -session=1 -product=QuantStudio3_5 -version=1.3.0 -build=001 -capabilities=Index\n")
        challenge = None
        level = "Guest"
        for line in self.rfile:
            ident, _, command = line.decode().strip().partition(" ")
            if command == "CHAL?":
                challenge = secrets.token_hex(16)
                reply = f"OK {ident} {challenge}"
            elif command.startswith("AUTH "):
                if (
                    challenge is not None
                    and command.split()[1] == hmac.digest(PASSWORD.encode(), challenge.encode(), "md5").hex()
                ):
                    reply = f"OK {ident}"
                else:
                    reply = f"ERRor {ident} [AuthError] Authentication failed"
            elif command == "ACC?":
                reply = f"OK {ident} -stealth=False -exclusive=False {level}"
            elif command.startswith("ACC "):
                level = command.split()[-1]
                reply = f"OK {ident}"
            else:
                reply = f"OK {ident}"
            self.wfile.write(reply.encode() + b"\n")
            if command == "QUIT":
                return


def _serve(listener: socket.socket, handler: type[socketserver.StreamRequestHandler]) -> None:
    server = socketserver.ThreadingTCPServer(listener.getsockname(), handler, bind_and_activate=False)
    server.socket.close()
    server.socket = listener
    server.daemon_threads = True
    server.serve_forever()


@contextmanager
def _fake_instrument(handler: type[socketserver.StreamRequestHandler]):
    listener = socket.create_server(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    process = get_context("spawn").Process(target=_serve, args=(listener, handler), daemon=True)
    process.start()
    listener.close()
    try:
        yield port
    finally:
        process.terminate()
        process.join(timeout=5)


@pytest.fixture
def auth_server():
    with _fake_instrument(_AuthHandler) as port:
        yield port


def test_authenticate_correct_password(auth_server):
    connection = QSConnection("127.0.0.1", auth_server, connection_type="TCP")
    connection.authenticate(PASSWORD)
    connection.disconnect()

    with Machine("127.0.0.1", port=auth_server, ssl=False, password=PASSWORD) as m:
        assert m.access_level == AccessLevel.Observer


def test_authenticate_wrong_password(auth_server):
    connection = QSConnection("127.0.0.1", auth_server, connection_type="TCP")
    with pytest.raises(CommandError) as raised:
        connection.authenticate("wrongpassword")
    assert type(raised.value) is CommandError
    assert raised.value.args[0]["error"] == "AuthError"
    connection.disconnect()

    m = Machine("127.0.0.1", port=auth_server, ssl=False, password="wrongpassword")
    with pytest.raises(AuthError):
        with m.ensured_connection(AccessLevel.Controller):
            pass


def test_machine_authenticate_without_connection():
    m = Machine("127.0.0.1", port=1, ssl=False)
    with pytest.raises(ConnectionError):
        m.authenticate(PASSWORD)


def test_set_access_level_names(auth_server):
    connection = QSConnection("127.0.0.1", auth_server, connection_type="TCP")
    connection.set_access_level("controller")
    assert connection.run_command("ACC?").get_response().split()[-1] == "Controller"
    with pytest.raises(ValueError, match="Invalid access level"):
        connection.set_access_level("bogus")
    connection.disconnect()


class _RebootHandler(socketserver.StreamRequestHandler):
    restart_command = 'SYST:EXEC "sync; reboot"'
    reboot_reply: str | None = None
    ignore_guest_queries = False

    def handle(self) -> None:
        self.wfile.write(b"READy -session=1 -product=QuantStudio3_5 -version=1.3.0 -build=001 -capabilities=Index\n")
        level = "Guest"
        for line in self.rfile:
            ident, _, command = line.decode().strip().partition(" ")
            match command:
                case "ACC?" if level == "Guest" and self.ignore_guest_queries:
                    continue
                case "ACC?":
                    reply = f"OK {ident} -stealth=False -exclusive=False {level}"
                case "RUNTitle?":
                    reply = f"OK {ident} <quote.title>active run</quote.title>"
                case _ if command == self.restart_command and level == "Controller":
                    if self.reboot_reply == "reject":
                        reply = f"ERRor {ident} [AccessDenied] Reboot rejected"
                    else:
                        if self.reboot_reply == "ack":
                            self.wfile.write(f"OK {ident}\n".encode())
                        return
                case "QUIT":
                    self.wfile.write(f"OK {ident}\n".encode())
                    return
                case _ if command.startswith("ACC "):
                    level = command.split()[-1]
                    reply = f"OK {ident}"
                case _:
                    reply = f"ERRor {ident} [UnknownCommand] Unexpected command"
            self.wfile.write(reply.encode() + b"\n")


class _RebootAckHandler(_RebootHandler):
    reboot_reply = "ack"


class _RebootRejectedHandler(_RebootHandler):
    reboot_reply = "reject"


class _RebootUnreadyHandler(_RebootHandler):
    ignore_guest_queries = True


class _RestartSystemHandler(_RebootHandler):
    restart_command = 'SYST:EXEC "setprop ctl.restart zygote && setprop ctl.restart instrument"'


def test_restart_system_guards_runs_accepts_disconnect_and_closes_scpi_session():
    with _fake_instrument(_RestartSystemHandler) as port, Machine("127.0.0.1", port=port, ssl=False) as machine:
        with pytest.raises(RuntimeError, match="active run"):
            machine.restart_system()
        assert machine.connected
        with machine.at_access(AccessLevel.Observer):
            machine.restart_system(force=True)
        assert not machine.connected


@pytest.mark.parametrize("handler", [_RebootHandler, _RebootAckHandler])
def test_restart_machine_guards_runs_and_waits_after_disconnect(handler):
    with _fake_instrument(handler) as port, Machine("127.0.0.1", port=port, ssl=False) as machine:
        with pytest.raises(RuntimeError, match="active run"):
            machine.restart_machine()
        assert machine.connected
        with machine.at_access(AccessLevel.Observer), machine.ensured_connection(AccessLevel.Controller):
            machine.restart_machine(force=True, wait=True, timeout=5)
        assert not machine.connected


def test_restart_machine_propagates_rejection():
    with _fake_instrument(_RebootRejectedHandler) as port:
        machine = Machine("127.0.0.1", port=port, ssl=False)
        with pytest.raises(CommandError, match="Reboot rejected"):
            machine.restart_machine(force=True)
        assert not machine.connected


def test_restart_machine_times_out_if_scpi_does_not_answer():
    with _fake_instrument(_RebootUnreadyHandler) as port, Machine("127.0.0.1", port=port, ssl=False) as machine:
        with pytest.raises(TimeoutError, match="waiting for the instrument to answer SCPI"):
            machine.restart_machine(force=True, wait=True, timeout=0.5)
        assert not machine.connected
