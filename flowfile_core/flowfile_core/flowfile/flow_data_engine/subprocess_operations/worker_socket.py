"""The socket core opens to a worker: ``websockets``' threaded client for ``ws://``, a one-thread client for ``wss://``.

The threaded client reads on a thread of its own while the caller, its keepalive and a cancel write from theirs.
Over TLS that puts two threads in one OpenSSL connection, which OpenSSL does not support and Python's ``ssl`` module
does not prevent (python/cpython#143756): about one fresh ``wss`` open in two hundred stalled or was dropped, and a
process can segfault. ``OneThreadSocket`` runs every read and write of a ``wss`` socket on one event-loop thread
instead. A ``ws://`` socket has no TLS state to share and keeps the threaded client, which opens faster.

To reverse it once Python serialises the two itself, delete ``OneThreadSocket`` and its loop and have ``connect``
return the threaded client's connection for every URL.
"""

import asyncio
import os
import threading
from collections.abc import Coroutine
from typing import Any, TypeVar

from websockets.asyncio.client import ClientConnection as _LoopConnection
from websockets.asyncio.client import connect as _loop_connect
from websockets.sync.client import ClientConnection
from websockets.sync.client import connect as _threaded_connect

_T = TypeVar("_T")

_loop: asyncio.AbstractEventLoop | None = None
_loop_pid: int | None = None
_loop_lock = threading.Lock()


def _tls_loop() -> asyncio.AbstractEventLoop:
    """The event loop every ``wss`` socket of this process runs on, started in a daemon thread on first use.

    A forked child gets a loop of its own, since the parent's thread does not exist in it.
    """
    global _loop, _loop_pid
    with _loop_lock:
        if _loop is None or _loop_pid != os.getpid():
            loop = asyncio.new_event_loop()
            threading.Thread(target=loop.run_forever, name="flowfile-wss", daemon=True).start()
            _loop, _loop_pid = loop, os.getpid()
        return _loop


def _on_tls_loop(work: Coroutine[Any, Any, _T]) -> _T:
    """Run ``work`` on the ``wss`` loop and wait for it; what it raises is raised here."""
    return asyncio.run_coroutine_threadsafe(work, _tls_loop()).result()


# TODO: dial wss with the threaded client again once every supported Python ships the python/cpython#143756 fix.
class OneThreadSocket:
    """A ``wss`` connection with the threaded client's ``send``, ``recv`` and ``close``, safe to call from any thread.

    Each call is handed to the one thread that does the connection's TLS reads and writes, its keepalive pings
    included. ``close`` from another thread ends a waiting ``recv`` with ``ConnectionClosed``, as on the threaded
    client.
    """

    def __init__(self, connection: _LoopConnection):
        self._connection = connection

    def send(self, message: str | bytes) -> None:
        """Send one text or binary frame.

        Raises:
            ConnectionClosed: The connection is closed.
        """
        _on_tls_loop(self._connection.send(message))

    def recv(self, timeout: float | None = None) -> str | bytes:
        """The next frame, waited for at most ``timeout`` seconds; a frame that arrives later is kept for the next call.

        Raises:
            TimeoutError: No frame arrived within ``timeout``.
            ConnectionClosed: The connection is closed.
        """
        return _on_tls_loop(asyncio.wait_for(self._connection.recv(), timeout))

    def close(self) -> None:
        """Close the connection, waiting for the worker's close frame at most the dial's ``close_timeout``."""
        _on_tls_loop(self._connection.close())


WorkerSocket = ClientConnection | OneThreadSocket


async def _open(uri: str, options: dict[str, Any]) -> _LoopConnection:
    return await _loop_connect(uri, **options)


def connect(uri: str, **options: Any) -> WorkerSocket:
    """Open a socket to the worker at ``uri``, with the options of ``websockets``' ``connect``.

    Raises:
        OSError: The worker could not be reached, or its certificate was refused.
        TimeoutError: The opening handshake took longer than ``open_timeout``.
        InvalidHandshake: The worker refused the upgrade (``InvalidStatus`` carries its answer).
    """
    if uri.startswith("wss://"):
        return OneThreadSocket(_on_tls_loop(_open(uri, options)))
    return _threaded_connect(uri, **options)
