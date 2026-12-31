"""One stored sign-in, read by two processes at once: a refresh token the hub takes once is sent once, and only a
sign-in that really ended is dropped. The processes are real ones, over a store in the test's own folder."""

import json
import os
import subprocess
import sys
import threading
import time
from urllib.parse import parse_qs

import httpx
import pytest
from filelock import FileLock

from flowfile_core.auth import secrets as core_secrets
from flowfile_core.hub_client import client, session
from tests.hub_client.conftest import FakeHub

USER_ID = 47

_ASK_FOR_A_TOKEN = f"""
import json, sys
from flowfile_core.hub_client import client, session
print("ready", flush=True)
sys.stdin.readline()
try:
    print(json.dumps({{"token": session.access_token({USER_ID})}}), flush=True)
except client.HubRefused as e:
    print(json.dumps({{"refused": e.detail}}), flush=True)
"""


def _until(true, seconds: float) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if true():
            return True
        time.sleep(0.02)
    return False


class SlowHub(FakeHub):
    """Keeps each refresh token it was sent. The first grant is held until a second refresh comes in, or for ``hold``
    seconds; a refusal is held until the store has changed, as when the slower process hears last."""

    def __init__(self, hold: float):
        super().__init__()
        self.hold = hold
        self.sent: list[str] = []
        self.kept: str | None = None

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path != "/hub/token":
            return super().handle(request)
        self.sent.append(parse_qs(request.content.decode())["refresh_token"][0])
        first = len(self.sent) == 1
        response = super().handle(request)
        if first:
            _until(lambda: len(self.sent) > 1, self.hold)
        elif response.status_code == 400:
            _until(lambda: _kept_token() != self.kept, 10)
        return response


def _kept_token() -> str | None:
    stored = session.load(USER_ID)
    return stored["refresh_token"] if stored else None


def _sign_in(hub: FakeHub, url: str) -> str:
    """Keep a sign-in through the browser whose access token has run out; answers its refresh token."""
    granted = hub._browser_grant("ana")
    session.save_browser(USER_ID, url, granted, device_name="laptop", org_name=None)
    session._access_tokens.clear()
    return granted["refresh_token"]


@pytest.fixture
def process(store, tmp_path):
    """Starts a process that has read nothing yet and asks for an access token once it is sent a line."""
    env = {
        **os.environ,
        "FLOWFILE_STORAGE_DIR": str(tmp_path / "storage"),
        "FLOWFILE_USER_DATA_DIR": str(tmp_path / "user_data"),
        "FLOWFILE_DB_PATH": str(tmp_path / "flowfile.db"),
    }
    started: list[subprocess.Popen] = []

    def start() -> subprocess.Popen:
        child = subprocess.Popen(
            [sys.executable, "-c", _ASK_FOR_A_TOKEN], env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        )
        started.append(child)
        while (line := child.stdout.readline()).strip() != "ready":
            assert line, "the process ended before it was ready"
        return child

    yield start
    for child in started:
        child.kill()
        child.communicate()


def _go(child: subprocess.Popen) -> None:
    child.stdin.write("\n")
    child.stdin.flush()


def test_two_processes_refreshing_one_sign_in_send_each_refresh_token_once(process, serve_fake):
    hub = SlowHub(hold=2)
    hub.kept = first_token = _sign_in(hub, serve_fake(hub))
    children = [process(), process()]

    for child in children:
        _go(child)
    answers = [json.loads(child.communicate(timeout=60)[0].splitlines()[-1]) for child in children]

    assert [set(answer) for answer in answers] == [{"token"}, {"token"}], answers
    assert len(hub.sent) == len(set(hub.sent)) == 2
    assert hub.sent[0] == first_token
    assert _kept_token() in hub.browser_refresh


def test_a_session_another_process_stored_while_this_one_was_refused_is_kept_and_used(store, hub, monkeypatch):
    """The lock file could not be had, so the token sent was spent by the other process."""
    spent = _sign_in(hub, "https://hub.example.test")
    del hub.browser_refresh[spent]
    refresh, sent = client.refresh_browser, []

    def refresh_while_another_process_stores(url, token):
        sent.append(token)
        if len(sent) == 1:
            _sign_in(hub, url)
        return refresh(url, token)

    monkeypatch.setattr(client, "refresh_browser", refresh_while_another_process_stores)

    assert session.access_token(USER_ID)
    assert sent[0] == spent and len(set(sent)) == len(sent) == 2
    assert _kept_token() in hub.browser_refresh


def test_a_lock_another_holder_never_lets_go_does_not_stop_a_refresh(store, hub, monkeypatch):
    _sign_in(hub, "https://hub.example.test")
    monkeypatch.setattr(session, "_LOCK_WAIT_SECONDS", 0.1)
    held, done = threading.Event(), threading.Event()

    def hold():
        with FileLock(core_secrets.lock_path(session.SERVICE, f"session:{USER_ID}"), is_singleton=False):
            held.set()
            done.wait(30)

    holder = threading.Thread(target=hold)
    holder.start()
    try:
        assert held.wait(10)
        assert session.access_token(USER_ID)
    finally:
        done.set()
        holder.join()
    assert _kept_token() in hub.browser_refresh
