"""Each local user's stored hub connection (secure store, ``flowfile_hub`` / ``session:<user_id>``) and the access
tokens minted from it.

It is no ``Secret`` row, so no node can reference it, and it holds no password. Access tokens live only in memory; each
refresh rotates the refresh token and the new one is stored at once. A sign-in through the hub on a joined server is
``kind: "delegation"``: opaque tokens whose expiries are counted from the hub's answer, ended when a refresh is
answered ``invalid_grant``. A desktop's sign-in through the system browser is ``kind: "browser"``: opaque tokens too,
refreshed at the hub's ``/hub/token`` and ended the same way, with the account name kept from the hub's answer.
Expiries of JWTs are read unverified: the hub verifies, this side only needs to know when to refresh.

Several processes read one store (core, a flow run it spawned, a CLI) and the hub takes a refresh token once, so a
refresh holds a lock file beside the store (``_between_processes``): the next process finds the rotated token there.
"""

import json
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager

import jwt
from filelock import FileLock

from flowfile_core.auth import secrets, sharing
from flowfile_core.configs import logger
from flowfile_core.hub_client import client
from shared import server_extension

SERVICE = "flowfile_hub"
_REFRESH_MARGIN_SECONDS = 60
_LOCK_WAIT_SECONDS = 30

_access_tokens: dict[int, tuple[str, float | None]] = {}
_lock = threading.Lock()
_user_locks: dict[int, threading.RLock] = {}


def _one_at_a_time(user_id: int) -> threading.RLock:
    """``user_id``'s own lock: one refresh, save or clear of their session at a time, so nobody else waits for the hub
    call a refresh makes. ``_lock`` guards the store's writes and the cache, and is never held across that call."""
    with _lock:
        return _user_locks.setdefault(user_id, threading.RLock())


@contextmanager
def _between_processes(user_id: int) -> Iterator[None]:
    """Hold ``user_id``'s lock file, so another process reads their session only after this one stored it; taken with
    their own lock held, and re-entrant. A lock that cannot be had (a file system without locks, a holder that hangs
    longer than a hub call may take) is done without: ``_drop_ended`` still never drops a session another process
    stored."""
    lock = FileLock(secrets.lock_path(SERVICE, _key(user_id)), is_singleton=True)
    held = True
    try:
        lock.acquire(timeout=_LOCK_WAIT_SECONDS)
    except (OSError, NotImplementedError) as e:
        held = False
        logger.warning("The hub session of user %s is used without its lock file: %s", user_id, e)
    try:
        yield
    finally:
        if held:
            lock.release()


def _key(user_id: int) -> str:
    return f"session:{user_id}"


def _expiry(token: str) -> float | None:
    try:
        exp = jwt.decode(token, options={"verify_signature": False}).get("exp")
    except jwt.PyJWTError:
        return None
    return float(exp) if isinstance(exp, int | float) else None


def account(stored: dict) -> str | None:
    """The hub username of a desktop connection: the one kept for a sign-in through the browser, else its refresh
    token's ``sub``; ``None`` for a delegation."""
    if stored.get("kind") == "delegation":
        return None
    if stored.get("kind") == "browser":
        return stored.get("account") or None
    try:
        sub = jwt.decode(stored.get("refresh_token") or "", options={"verify_signature": False}).get("sub")
    except jwt.PyJWTError:
        return None
    return sub if isinstance(sub, str) and sub else None


def identity(user_id: int) -> str | None:
    """Who ``user_id`` is at their hub: its address and the account signed in (a delegation's sign-in, ``sid``, in
    place of the account); ``None`` without a connection. A sign-in as another account or to another hub never answers
    the same."""
    stored = load(user_id)
    if stored is None:
        return None
    signed_in = account(stored) or stored.get("sid") or stored.get("refresh_expires_at")
    return f"{stored['hub_url'].rstrip('/')} {signed_in}"


def load(user_id: int) -> dict | None:
    """``user_id``'s stored connection; ``None`` without one, and for the internal service user, who borrows a
    person's id and has no sign-in of its own (``sharing.acts_for_no_person``)."""
    if sharing.acts_for_no_person():
        return None
    raw = secrets.get_password(SERVICE, _key(user_id))
    if not raw:
        return None
    try:
        session = json.loads(raw)
    except ValueError:
        return None
    return session if isinstance(session, dict) else None


def save(user_id: int, session: dict) -> None:
    """Replace the connection of ``user_id``; ``refresh_expires_at`` is read from the refresh token itself."""
    stored = {
        "hub_url": session["hub_url"],
        "refresh_token": session["refresh_token"],
        "refresh_expires_at": _expiry(session["refresh_token"]),
        "device_name": session.get("device_name"),
        "org_name": session.get("org_name"),
    }
    with _one_at_a_time(user_id), _between_processes(user_id), _lock:
        _access_tokens.pop(user_id, None)
        secrets.set_password(SERVICE, _key(user_id), json.dumps(stored))
    _forget_node_tokens(user_id)


def save_delegation(user_id: int, hub_url: str, granted) -> str:
    """Store a sign-in through the hub (``granted``: its two tokens and their lifetimes in seconds) and return its
    ``sid``, which only core's own tokens for it carry, so only they renew it. The access token is cached, never
    stored."""
    now = time.time()
    sid = uuid.uuid4().hex
    stored = {
        "kind": "delegation",
        "hub_url": hub_url.rstrip("/"),
        "refresh_token": granted.refresh_token,
        "refresh_expires_at": now + granted.refresh_expires_in,
        "sid": sid,
    }
    with _one_at_a_time(user_id), _between_processes(user_id), _lock:
        secrets.set_password(SERVICE, _key(user_id), json.dumps(stored))
        _access_tokens[user_id] = (granted.access_token, now + granted.expires_in)
    _forget_node_tokens(user_id)
    return sid


def save_browser(user_id: int, hub_url: str, granted: dict, *, device_name: str, org_name: str | None) -> None:
    """Replace the connection of ``user_id`` with a sign-in through the browser (``granted``: the hub's
    ``/hub/token`` answer). The access token is cached, never stored."""
    now = time.time()
    user = granted["user"]
    stored = {
        "kind": "browser",
        "hub_url": hub_url.rstrip("/"),
        "refresh_token": granted["refresh_token"],
        "refresh_expires_at": now + granted["refresh_expires_in"],
        "account": user["username"],
        "full_name": user.get("full_name") or None,
        "device_name": device_name,
        "org_name": org_name,
    }
    with _one_at_a_time(user_id), _between_processes(user_id), _lock:
        secrets.set_password(SERVICE, _key(user_id), json.dumps(stored))
        _access_tokens[user_id] = (granted["access_token"], now + granted["expires_in"])
    _forget_node_tokens(user_id)


def clear(user_id: int) -> None:
    """Forget the connection and its node tokens on this machine; the hub is not told."""
    with _one_at_a_time(user_id), _between_processes(user_id), _lock:
        _access_tokens.pop(user_id, None)
        secrets.delete_password(SERVICE, _key(user_id))
    _forget_node_tokens(user_id)


def _forget_node_tokens(user_id: int) -> None:
    from flowfile_core.hub_client import node_tokens  # imported here: it imports this module

    node_tokens.clear(user_id)


def _ended(refused: client.HubRefused) -> bool:
    return isinstance(refused.payload, dict) and refused.payload.get("error") == "invalid_grant"


def _drop_ended(user_id: int, sent: dict, refused: client.HubRefused) -> dict | None:
    """After a refresh of ``sent`` was refused: the session to go on with when another process has rotated this
    sign-in's token meanwhile, else ``None``. An ended session is deleted only while the store holds the very token
    that was sent."""
    if not _ended(refused):
        return None
    with _lock:
        _access_tokens.pop(user_id, None)
        stored = load(user_id)
        if stored is None:
            return None
        if stored.get("refresh_token") == sent["refresh_token"]:
            secrets.delete_password(SERVICE, _key(user_id))
            return None
    same_sign_in = all(stored.get(field) == sent.get(field) for field in ("kind", "hub_url", "sid", "account"))
    return stored if same_sign_in else None


def _refresh_browser(user_id: int, stored: dict) -> str:
    """Refresh with the user's locks held and store the rotated refresh token; ``invalid_grant`` (the sign-in was
    ended on the hub) removes the session before re-raising, unless the store holds a newer token to go on with."""
    try:
        granted = client.refresh_browser(stored["hub_url"], stored["refresh_token"])
    except client.HubRefused as e:
        newer = _drop_ended(user_id, stored, e)
        if newer is None:
            raise
        return _refresh_browser(user_id, newer)
    now = time.time()
    stored["refresh_token"] = granted["refresh_token"]
    stored["refresh_expires_at"] = now + granted["refresh_expires_in"]
    stored["account"] = granted["user"]["username"]
    with _lock:
        secrets.set_password(SERVICE, _key(user_id), json.dumps(stored))
        _access_tokens[user_id] = (granted["access_token"], now + granted["expires_in"])
    return granted["access_token"]


def _refresh_delegation(user_id: int, stored: dict):
    """Refresh with the user's locks held, through the server's extension, which signs the request as this server.
    ``invalid_grant`` is handled as in ``_refresh_browser``; a server that cannot sign for itself raises ``HubRefused``
    (401) and keeps it."""
    try:
        if not server_extension.defines("refresh_delegation"):
            raise LookupError("nothing on this server signs for it at its hub")
        granted = server_extension.call("refresh_delegation", stored["hub_url"], stored["refresh_token"])
    except client.HubRefused as e:
        newer = _drop_ended(user_id, stored, e)
        if newer is None:
            raise
        return _refresh_delegation(user_id, newer)
    except LookupError as e:
        logger.warning("The sign-in through the hub of user %s could not be refreshed: %s", user_id, e)
        raise client.HubRefused(401, "This server cannot sign for itself at its hub.") from None
    now = time.time()
    stored["refresh_token"] = granted.refresh_token
    stored["refresh_expires_at"] = now + granted.refresh_expires_in
    with _lock:
        secrets.set_password(SERVICE, _key(user_id), json.dumps(stored))
        _access_tokens[user_id] = (granted.access_token, now + granted.expires_in)
    return granted


def access_token(user_id: int) -> str | None:
    """An access token for ``user_id``'s hub, ``None`` without a connection; reused until a minute before ``exp``.

    A refused refresh leaves a password connection as it was; a delegation or a sign-in through the browser
    answered ``invalid_grant`` is cleared, node tokens included, before the refusal is raised.
    """
    if sharing.acts_for_no_person():
        return None
    try:
        with _one_at_a_time(user_id):
            cached = _access_tokens.get(user_id)
            if cached is not None:
                token, exp = cached
                if exp is not None and exp - time.time() > _REFRESH_MARGIN_SECONDS:
                    return token

            with _between_processes(user_id):
                session = load(user_id)
                if session is None:
                    return None
                if session.get("kind") == "delegation":
                    return _refresh_delegation(user_id, session).access_token
                if session.get("kind") == "browser":
                    return _refresh_browser(user_id, session)
                tokens = client.refresh(session["hub_url"], session["refresh_token"])
                session["refresh_token"] = tokens["refresh_token"]
                session["refresh_expires_at"] = _expiry(tokens["refresh_token"])
                with _lock:
                    secrets.set_password(SERVICE, _key(user_id), json.dumps(session))
                    _access_tokens[user_id] = (tokens["access_token"], _expiry(tokens["access_token"]))
                return tokens["access_token"]
    except client.HubRefused as e:
        if _ended(e):
            _forget_node_tokens(user_id)
        raise


def access_refused(token: str) -> None:
    """The hub answered 401 to a request made with ``token``. When it is the cached access token of a sign-in through
    the browser, drop it and refresh at once, so a sign-in ended on the hub is cleared here at that request, not when
    the token would have expired; a refused refresh raises nothing here, the request's own refusal does."""
    with _lock:
        user_id = next((uid for uid, (cached, _) in _access_tokens.items() if cached == token), None)
    if user_id is None:
        return
    with _one_at_a_time(user_id):
        with _lock:
            cached = _access_tokens.get(user_id)
            if cached is None or cached[0] != token:
                return
            _access_tokens.pop(user_id, None)
        stored = load(user_id)
        if stored is None or stored.get("kind") != "browser":
            return
        try:
            # The person's lock is an RLock, so access_token takes it again on this thread.
            access_token(user_id)
        except (client.HubRefused, client.HubUnreachable, client.HubVersionRefused):
            pass


def bearer(user_id: int | None, missing: str, *, ended: tuple[int, ...] = (401,)) -> tuple[str, str]:
    """``(hub_url, access_token)`` of ``user_id``'s session; ``LookupError(missing)`` without one or when the hub
    refuses its refresh with a status in ``ended``. Other hub errors propagate."""
    stored = load(user_id)
    if stored is None:
        raise LookupError(missing)
    try:
        token = access_token(user_id)
    except client.HubRefused as e:
        if e.status in ended:
            raise LookupError(missing) from e
        raise
    if token is None:
        raise LookupError(missing)
    return stored["hub_url"], token


def refresh_delegation(user_id: int, sid: str | None):
    """Refresh the sign-in ``sid`` at the hub now, whatever is cached; ``None``, nothing asked, when the kept sign-in
    is not ``sid``. Raises as ``access_token`` does."""
    try:
        with _one_at_a_time(user_id), _between_processes(user_id):
            stored = load(user_id)
            if stored is None or stored.get("kind") != "delegation" or sid is None or stored.get("sid") != sid:
                return None
            return _refresh_delegation(user_id, stored)
    except client.HubRefused as e:
        if _ended(e):
            _forget_node_tokens(user_id)
        raise
