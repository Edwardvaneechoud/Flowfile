"""The socket core dials to a worker, against a real echo server served over TLS and in the clear.

A ``wss`` URL gets ``OneThreadSocket``, whose TLS reads and writes all run on the ``flowfile-wss`` thread, and a
``ws`` URL the threaded client of ``websockets``. The cases cover what the two dial sites rely on: frames out and
back, a bounded ``recv`` that loses nothing, a ``close`` from another thread, and the errors a failed dial raises.
"""

import asyncio
import http
import ssl
import threading
from collections.abc import Iterator
from dataclasses import dataclass

import pytest
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.sync.client import ClientConnection

from flowfile_core.flowfile.flow_data_engine.subprocess_operations import worker_socket
from flowfile_core.flowfile.flow_data_engine.subprocess_operations.worker_socket import OneThreadSocket, connect
from test_utils.tls import self_signed_certificate
from tests.conftest import _free_port

LATE_AFTER = 0.3


@dataclass(frozen=True)
class EchoServers:
    """The same echo server over TLS and in the clear, and a context that trusts the TLS one's certificate."""

    secure: str
    plain: str
    trusting: ssl.SSLContext


async def _echo(connection) -> None:
    """Send each frame back; the text frame ``later`` only after ``LATE_AFTER`` seconds."""
    async for message in connection:
        if message == "later":
            await asyncio.sleep(LATE_AFTER)
        await connection.send(message)


def _refuse_old_clients(connection, request):
    """Answer 426 on ``/refused``, as the worker answers a foreign protocol version."""
    if request.path == "/refused":
        return connection.respond(http.HTTPStatus.UPGRADE_REQUIRED, "upgrade core\n")
    return None


@pytest.fixture(scope="module")
def servers(tmp_path_factory) -> Iterator[EchoServers]:
    folder = tmp_path_factory.mktemp("worker_socket")
    pem, key = self_signed_certificate("flowfile-worker-socket", ips=["127.0.0.1"])
    cert_path, key_path = folder / "server.crt", folder / "server.key"
    cert_path.write_text(pem)
    key_path.write_text(key)
    serving = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    serving.load_cert_chain(cert_path, key_path)

    loop = asyncio.new_event_loop()
    ports: dict[str, int] = {}
    started = threading.Event()
    stop = asyncio.Event()

    async def run() -> None:
        async with (
            serve(_echo, "127.0.0.1", 0, ssl=serving, process_request=_refuse_old_clients, max_size=None) as secure,
            serve(_echo, "127.0.0.1", 0, max_size=None) as plain,
        ):
            ports["secure"] = secure.sockets[0].getsockname()[1]
            ports["plain"] = plain.sockets[0].getsockname()[1]
            started.set()
            await stop.wait()

    thread = threading.Thread(target=loop.run_until_complete, args=(run(),), daemon=True)
    thread.start()
    assert started.wait(30), "the echo servers did not start"
    try:
        yield EchoServers(
            secure=f"wss://127.0.0.1:{ports['secure']}",
            plain=f"ws://127.0.0.1:{ports['plain']}",
            trusting=ssl.create_default_context(cafile=str(cert_path)),
        )
    finally:
        loop.call_soon_threadsafe(stop.set)
        thread.join(30)


@pytest.fixture
def secure_socket(servers) -> Iterator[OneThreadSocket]:
    socket = connect(servers.secure, ssl=servers.trusting)
    try:
        yield socket
    finally:
        socket.close()


def test_a_wss_url_gets_the_one_thread_socket_and_a_ws_url_the_threaded_client(servers, secure_socket):
    plain = connect(servers.plain)
    try:
        assert isinstance(secure_socket, OneThreadSocket)
        assert isinstance(plain, ClientConnection)
    finally:
        plain.close()


@pytest.mark.parametrize("scheme", ["secure", "plain"])
def test_a_text_frame_and_a_binary_frame_come_back_as_they_were_sent(servers, scheme):
    socket = connect(getattr(servers, scheme), ssl=servers.trusting if scheme == "secure" else None, max_size=None)
    plan = bytes(range(256)) * 8192
    try:
        socket.send('{"result_id": "r"}')
        socket.send(plan)

        assert socket.recv(timeout=10) == '{"result_id": "r"}'
        assert socket.recv(timeout=10) == plan
    finally:
        socket.close()


def test_every_wss_socket_runs_on_the_one_wss_thread(servers, secure_socket):
    other = connect(servers.secure, ssl=servers.trusting)
    try:
        other.send("a")
        secure_socket.send("b")

        assert (other.recv(timeout=10), secure_socket.recv(timeout=10)) == ("a", "b")
        assert [t.name for t in threading.enumerate()].count("flowfile-wss") == 1
        assert worker_socket._tls_loop() is worker_socket._tls_loop()
    finally:
        other.close()


def test_a_recv_that_times_out_leaves_the_late_frame_for_the_next_recv(secure_socket):
    secure_socket.send("later")

    with pytest.raises(TimeoutError):
        secure_socket.recv(timeout=LATE_AFTER / 6)

    assert secure_socket.recv(timeout=10) == "later"


def test_a_close_from_another_thread_ends_a_waiting_recv(secure_socket):
    raised: list[BaseException] = []
    waiting = threading.Event()

    def wait_for_a_frame() -> None:
        waiting.set()
        try:
            secure_socket.recv()
        except BaseException as e:
            raised.append(e)

    reader = threading.Thread(target=wait_for_a_frame)
    reader.start()
    assert waiting.wait(10)
    secure_socket.close()
    reader.join(10)

    assert not reader.is_alive()
    assert len(raised) == 1 and isinstance(raised[0], ConnectionClosed)
    with pytest.raises(ConnectionClosed):
        secure_socket.send("after the close")


def test_a_refused_upgrade_raises_the_servers_answer(servers):
    with pytest.raises(InvalidStatus) as refused:
        connect(f"{servers.secure}/refused", ssl=servers.trusting)

    assert refused.value.response.status_code == 426
    assert bytes(refused.value.response.body) == b"upgrade core\n"


def test_a_certificate_the_context_does_not_trust_is_an_os_error(servers):
    with pytest.raises(ssl.SSLCertVerificationError) as untrusted:
        connect(servers.secure, ssl=ssl.create_default_context())

    assert isinstance(untrusted.value, OSError)


def test_a_port_nothing_listens_on_is_an_os_error(servers):
    with pytest.raises(OSError):
        connect(f"wss://127.0.0.1:{_free_port()}", ssl=servers.trusting, open_timeout=5)
