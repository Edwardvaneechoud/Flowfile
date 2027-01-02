"""The one module a server's own configuration names to extend it, loaded on first use.

``FLOWFILE_SERVER_EXTENSION`` names an importable module. Unset, which is every desktop and every plain server, nothing
is imported and every call here answers as a Flowfile on its own does. Only the module the operator named is loaded,
never one that happens to be installed, since a hook decides who signs in and who may call the worker. A named module
that cannot be imported stops the process: a server that ran without it would be another server.

The module defines the hooks it needs and no others (``HOOKS``):

- ``before_import(service)``: before ``service`` (``core`` or ``worker``) reads its storage dir, in a main process.
- ``add_arguments(parser)``: its flags on a command-line parser that refuses unknown ones.
- ``before_serving(service, host, port, app)``: the last step before the server takes requests; it answers the
  socket to serve on when it bound one, else ``None``, and closes that socket itself when it stops the start.
- ``serving(service, port, app)``: starts what runs while serving and answers a callable that stops it, or ``None``.
- ``routers(service)``: ``(router, prefix)`` pairs to mount, asked by core and by a worker that serves alone.
- ``identity()``: this server as a controller knows it, an ``Identity``, or ``None``.
- ``sign_in_method()``: how people sign in here, as ``GET /auth/sign_in_method`` answers it.
- ``password_refusal()``: the sentence that refuses a password sign-in, or ``None``.
- ``access_refusal(user, claims)``: the exception that refuses a person whose access token core has just taken,
  with that token's claims, or ``None``. Asked wherever core takes a person's token, so an extension adds a rule
  of its own without replacing core's auth dependencies; never asked for a caller that is no person.
- ``refresh_session(db, user, sid)``: the token pair of an account that signs in elsewhere, ``None`` for a local one.
- ``sign_out(user_id)`` and ``account_removed(db, user_id)``.
- ``refresh_delegation(hub_url, refresh_token)``: a new delegation for a session of that kind.
- ``caller_claims(token)``: the claims of a token whose holder may call the worker, ``None`` when it is no such
  token, ``Refused`` when it is one this server does not take.
- ``can_open_sealed()`` and ``open_sealed(sealed, required)``: the claims of this server's entry of a sealed map.
- ``task_time_limit()``: the seconds a task may run here, the worker's limit and core's wait for one, or ``None``;
  ``FLOWFILE_WORKER_TASK_TIMEOUT`` and ``FLOWFILE_WORKER_POLL_TIMEOUT`` win when set.
- ``save_places(user, schemas)``: what this server says about saving a flow in each schema, as dicts of
  ``flowfile_core.schemas.catalog_schema.SavePlace`` (``namespace_id`` and any of ``label``, ``note``, ``refusal``,
  ``preferred``), or ``None`` for core's own. ``schemas`` holds one ``{"namespace_id", "catalog", "schema",
  "in_project"}`` per schema of this machine ``user`` may write, ``in_project`` ``None`` with no project open,
  ``False`` for General's schemas while the project leaves General out, else ``True``. An entry replaces core's own
  for the same schema whole (its fields are not merged with core's, so an entry that should keep core's note
  repeats it), one for a schema not in ``schemas`` is dropped, and unknown keys are ignored. An answer that is
  neither ``None`` nor a list is left out. A ``refusal`` only guides the dialogs: no save route refuses a schema
  for it, so what must keep a flow out is enforced elsewhere. Core does not catch what it raises; it answers
  ``GET /catalog/save-places``, a sync route, so it may wait on a controller.
- ``project_note(user_id, project)``: one line about the project a person has open, or ``None``. ``project`` is
  ``{"name", "branch", "remote"}``: ``branch`` is ``None`` on no branch, ``remote`` ``None`` without one or when its
  address cannot be told without a credential in it, else that address with no user name, password or token. The answer
  is a dict of ``note`` (at most 500 characters) and, if it has one, ``link``, a dict of ``label`` (at most 100) and
  ``url`` (http or https). The project panel shows it as text beside the branch, and asks again whenever it reads the
  branches, so after a push, a pull and a saved version. What it raises, and an answer without that shape, count as
  ``None``. ``remote`` can be a folder on this machine. It answers ``GET /project/note``, a sync route, so it may wait
  on a controller, but core never stops it and each ask holds a thread until it returns: a hook that calls out sets a
  limit of its own, under the 8 seconds the panel waits.

- ``ai_policy()``: the AI policy this server is held to, a dict in the shape of
  ``flowfile_core.ai.policy.AiPolicy`` (any of ``providers``, ``models``, ``personal_keys``, ``send_values``,
  ``groups``), or ``None`` for the one its administrator saved. When it answers, it is the policy: core refuses a
  change to the saved one, and an answer core cannot read lets no provider answer. Asked on every AI request, so it
  answers from memory.
- ``ai_provider(name)``: the provider ``name`` as this server offers it to everyone on it, a dict of ``api_key`` and
  any of ``api_base``, ``default_model`` and ``models``, or ``None`` for the one its administrator saved, if any.
  Core uses it for a person who has no key of their own (or whose own key the policy leaves unused), stores none of
  it and answers the key on no route.
- ``ai_policy_note(user_id)``: what the policy ``ai_policy`` answered adds up to for this person, or ``None``. A dict
  of ``title`` (how AI stands on this server now, at most 120 characters), ``note`` (who decides and what to do next,
  at most 500) and, if it has them, ``tone`` (``info``, the default, or ``warning`` where nobody is answered until the
  reader does something) and ``link``, a dict of ``label`` (at most 100) and ``url`` (http or https). The AI settings
  show it above the providers, on the Server tab and wherever nothing may answer, in place of core's own advice, also
  to a person the policy leaves out. It is asked each time the settings read a policy ``ai_policy`` answered, as
  often as every ten seconds while nothing may answer, so it answers from memory. What it raises, and an answer
  without that shape, count as ``None``.
- ``schedules_note(user_id)``: one sentence that says where a schedule made on this server runs, or ``None``. The editor
  shows it where it would say "Scheduler not running", and in the create dialog for a schedule at set times and one
  that waits for several tables, which both need a scheduler: one that waits for a single table is started by core
  itself when the table is written here. Asked only while this server's own
  scheduler is not running, each time the catalog reads the scheduler's state, which its page does again and again, so
  it answers from memory. What it raises, and an answer that is no sentence, count as ``None``.

and may set ``caller_issuer`` and ``sealer``, the words a refusal names it by, and ``ai_policy_set_by``, the words
that say who sets the AI policy.

A storage dir an extension marked (``mark_storage_dir``) is served only with that extension loaded
(``require_marked``), so a server set up to sign people in elsewhere never comes up taking passwords.
"""

import importlib
import logging
import multiprocessing
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

VARIABLE = "FLOWFILE_SERVER_EXTENSION"
BASE_PATH_VARIABLE = "FLOWFILE_BASE_PATH"
"""The variable that has a server serve the editor under a sub-path (``flowfile.web.base_path``). It is named here,
in a module core loads at start, so an extension that starts servers of its own reads it without importing the
``flowfile`` package, whose import changes core's log levels."""
MARKER_FILE = "server_extension"
HOOKS = frozenset(
    {
        "before_import",
        "add_arguments",
        "before_serving",
        "serving",
        "routers",
        "identity",
        "sign_in_method",
        "password_refusal",
        "access_refusal",
        "refresh_session",
        "sign_out",
        "account_removed",
        "refresh_delegation",
        "caller_claims",
        "can_open_sealed",
        "open_sealed",
        "task_time_limit",
        "save_places",
        "project_note",
        "ai_policy",
        "ai_policy_note",
        "ai_provider",
        "schedules_note",
    }
)

logger = logging.getLogger("flowfile.server_extension")

_lock = threading.Lock()
_module: Any = None
_resolved = False


class Refused(Exception):
    """What an extension refuses; ``reason`` is fit to answer and never names a token."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Identity:
    """This server as its controller knows it.

    ``joined`` says it holds keys of its own there. ``recorded_name`` is the name its storage dir keeps, ``None`` for a
    server named by its environment alone.
    """

    name: str | None
    url: str | None
    issuer: str | None
    node_id: int | None = None
    joined: bool = False
    recorded_name: str | None = None


def named() -> str | None:
    """The module this process's configuration names, read on every call."""
    return os.environ.get(VARIABLE, "").strip() or None


def load() -> Any:
    """The named module, imported on the first call; ``None`` when none is named."""
    global _module, _resolved
    if _resolved:
        return _module
    with _lock:
        if not _resolved:
            name = named()
            if name is not None:
                try:
                    _module = importlib.import_module(name)
                except ImportError as exc:
                    raise SystemExit(f"{VARIABLE} names {name}, which cannot be imported here: {exc}") from None
            _resolved = True
    return _module


def reset() -> None:
    """Forget what was loaded, so the next call reads the variable again; for a test that changes it."""
    global _module, _resolved
    with _lock:
        _module, _resolved = None, False


def defines(hook: str) -> bool:
    return getattr(load(), _known(hook), None) is not None


def call(hook: str, *args: Any, default: Any = None, **kwargs: Any) -> Any:
    """What the extension's ``hook`` answers; ``default`` when no extension is named or it does not define the hook."""
    found = getattr(load(), _known(hook), None)
    return default if found is None else found(*args, **kwargs)


def word(name: str, default: str) -> str:
    """The extension's word ``name`` (``caller_issuer``, ``sealer``), else ``default``."""
    return getattr(load(), name, None) or default


def _known(hook: str) -> str:
    if hook not in HOOKS:
        raise ValueError(f"{hook} is no server extension hook")
    return hook


def before_import(service: str) -> None:
    """Run ``before_import`` in a main process; a spawned child loads nothing for it."""
    if named() is not None and multiprocessing.current_process().name == "MainProcess":
        call("before_import", service)


def identity() -> Identity | None:
    return call("identity")


def joined() -> Identity | None:
    """This server's identity when it joined a controller with keys of its own, else ``None``."""
    found = identity()
    return found if found is not None and found.joined else None


def _marker() -> Path:
    from shared.storage_config import storage

    return storage.base_directory / MARKER_FILE


def mark_storage_dir(module_name: str, directory: Path | None = None) -> None:
    """Record that the storage dir (``directory`` when the caller holds it) is served only with ``module_name``
    loaded."""
    target = directory / MARKER_FILE if directory is not None else _marker()
    if target.is_file() and target.read_text(encoding="utf-8").strip() == module_name:
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(target.name + ".tmp")
    temporary.write_text(module_name + "\n", encoding="utf-8")
    os.replace(temporary, target)


def require_marked() -> None:
    """Exit 2 when this storage dir is marked for an extension that is not the one loaded."""
    try:
        wanted = _marker().read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return
    except OSError as exc:
        wanted = f"an extension its marker does not name ({type(exc).__name__})"
    if wanted and wanted != named():
        logger.error(
            "This storage dir is served only with the server extension %s: set %s=%s for this server, as it was "
            "set up with, or serve another storage dir",
            wanted,
            VARIABLE,
            wanted,
        )
        raise SystemExit(2)
