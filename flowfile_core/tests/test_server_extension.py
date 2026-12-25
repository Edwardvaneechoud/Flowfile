"""Core asks its server's extension how people sign in, who it is to a controller, which routes to add and what to do
around serving; with none it answers as a Flowfile on its own does."""

import asyncio
import dataclasses
import importlib
import os
import pkgutil
import socket
import subprocess
import sys
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

import flowfile_core.main as core_main
from flowfile_core.routes import auth as auth_routes
from flowfile_core.routes import public as public_routes
from shared import server_extension
from shared.server_extension import Identity
from shared.tests import toy_server_extension as toy

TOY = "shared.tests.toy_server_extension"
RELIED_ON = {
    "flowfile.web": ("extend_app", "include_worker_routes"),
    "flowfile_core": ("flow_file_handler",),
    "flowfile_core.ai.record": ("activity_line",),
    "flowfile_core.auth.jwt": (
        "create_access_token",
        "create_refresh_token",
        "get_current_active_user",
        "get_current_user",
        "get_user_or_internal_service",
        "internal_token_valid",
        "invalidate_user_cache",
    ),
    "flowfile_core.auth.models": ("Token",),
    "flowfile_core.auth.password": ("get_password_hash",),
    "flowfile_core.auth.sharing": ("INTERNAL_SERVICE_USERNAME", "PERMISSION_USE"),
    "flowfile_core.catalog": ("CatalogService", "SQLAlchemyCatalogRepository"),
    "flowfile_core.catalog.services.runs": ("FlowRunService",),
    "flowfile_core.catalog.storage_backend": ("CatalogStorageTarget",),
    "flowfile_core.catalog.table_sources": (
        "Refused",
        "RemoteCatalog",
        "RunStart",
        "register_remote",
        "remote",
    ),
    "flowfile_core.configs": ("logger",),
    "flowfile_core.configs.flow_logger": ("get_flow_log_file",),
    "flowfile_core.configs.settings": ("SERVER_HOST", "SERVER_PORT", "SINGLE_FILE_MODE", "WORKER_PORT"),
    "flowfile_core.database.connection": ("engine", "get_db", "get_db_context"),
    "flowfile_core.database.models": (
        "AssistantTask",
        "Base",
        "CatalogNamespace",
        "FlowRegistration",
        "FlowRun",
        "ResourceGrant",
        "User",
        "UserGroup",
        "UserGroupMembership",
    ),
    "flowfile_core.delta_sharing.config": ("enabled",),
    "flowfile_core.delta_sharing.errors": ("SharingError",),
    "flowfile_core.delta_sharing.server": (
        "TableSource",
        "ndjson",
        "source_metadata",
        "source_query",
        "source_version",
    ),
    "flowfile_core.fileExplorer.workspace": ("workspaces_root", "workspace_of"),
    "flowfile_core.flowfile.execution.exchange": ("ExchangeStore", "remove_prefix"),
    "flowfile_core.flowfile.execution.registry": ("worker_url",),
    "flowfile_core.flowfile.manage.document_check": ("check_document",),
    "flowfile_core.flowfile.manage.ephemeral_graph": ("ephemeral_flow_graph",),
    "flowfile_core.hub_client.catalog": ("HubNamespace", "NOT_CONNECTED", "namespaces"),
    "flowfile_core.hub_client.client": (
        "HubRefused",
        "HubUnreachable",
        "HubVersionRefused",
        "checkout",
        "get_exchange_store",
        "http_client",
    ),
    "flowfile_core.hub_client.exchange_store": ("store_for_run",),
    "flowfile_core.hub_client.node_addresses": ("sync_for",),
    "flowfile_core.hub_client.node_tokens": ("acting_for",),
    "flowfile_core.hub_client.report": ("build_run_report", "hub_flow_uuid", "hub_target", "post_run_report"),
    "flowfile_core.hub_client.session": (
        "SERVICE",
        "access_token",
        "bearer",
        "clear",
        "load",
        "refresh_delegation",
        "save_delegation",
    ),
    "flowfile_core.hub_client.vend": ("HubCredential", "REFUSED", "RunVend", "VendedTarget", "refusal_sentence"),
    "flowfile_core.main": ("app", "run", "server_instance"),
    "flowfile_core.project.git_ops": (
        "GitRemoteError",
        "REMOTE_NAME",
        "branch_sha",
        "check_branch_name",
        "checkout",
        "create_branch",
        "fetch",
        "init",
        "is_ancestor",
        "is_repo",
        "merge_base",
        "project_lock",
        "read_tree_at",
        "repo_lock",
        "set_config",
        "set_remote",
    ),
    "flowfile_core.project.importer": ("ProjectFileError", "preflight_import_files"),
    "flowfile_core.project.kinds": ("compare", "kind_for_path"),
    "flowfile_core.project.manifest": ("MANIFEST_NAME",),
    "flowfile_core.project.merging": ("merge_trees",),
    "flowfile_core.project.projection": ("YAML_LOADER",),
    "flowfile_core.project.service": ("project_root_base", "project_sync"),
    "flowfile_core.routes.delta_sharing": ("sharing_error_response",),
    "flowfile_core.routes.project": ("require_projects_admin",),
    "flowfile_core.schemas.catalog_schema": ("NamespaceTree", "NotebookCellModel"),
    "flowfile_core.schemas.cloud_storage_schemas": ("FullCloudStorageConnectionWorkerInterface",),
    "flowfile_core.schemas.schemas": ("FlowfileData", "HubOrigin"),
    "flowfile_worker.configs": ("SERVICE_HOST", "SERVICE_PORT"),
    "shared._version": ("get_version",),
    "shared.cloud_storage.storage_options": ("build_s3_client",),
    "shared.flow_merge.conflict": ("open_conflicts",),
    "shared.net": ("is_loopback_host",),
    "shared.run_logs": ("HUB_RUN_LOG_PREFIX", "run_log_path"),
    "shared.sealed": ("SealedCredentialRefused", "b64url", "unb64url"),
    "shared.server_extension": (
        "BASE_PATH_VARIABLE",
        "HOOKS",
        "Identity",
        "MARKER_FILE",
        "Refused",
        "mark_storage_dir",
    ),
    "shared.storage_config": ("is_server_mode", "storage"),
}
"""The names a server's extension is known to use, by module. Renaming one stops that server, so it fails here first;
an extension's own tests keep this list complete."""
RELIED_ON_MEMBERS = {
    "flowfile_core.catalog.CatalogService": ("create_namespace",),
    "flowfile_core.catalog.SQLAlchemyCatalogRepository": ("get_namespace_by_name",),
    "flowfile_core.catalog.table_sources.RemoteCatalog": (
        "of_record",
        "register_table",
        "request",
        "run_ends",
        "run_grant",
        "run_starts",
        "save_flow",
        "schema_table",
        "schema_target",
        "tree",
    ),
    "flowfile_core.catalog.table_sources.RunStart": ("exchange", "run_id", "tables", "user_id"),
    "flowfile_core.database.models.AssistantTask": ("expires_at", "finished_at", "id", "owner_id"),
    "flowfile_core.database.models.User": ("id", "username"),
    "flowfile_core.flow_file_handler": ("delete_flow", "flowfile_flows"),
    "flowfile_core.flowfile.execution.exchange.ExchangeStore": ("credential", "uri"),
    "flowfile_core.hub_client.catalog.HubNamespace": ("full_name",),
    "flowfile_core.hub_client.vend.HubCredential": ("base_uri",),
    "flowfile_core.hub_client.vend.RunVend": ("credentials", "exchange_credentials", "own"),
    "flowfile_core.hub_client.vend.VendedTarget": ("base", "run_vend", "user_id"),
    "flowfile_core.project.service.project_sync": (
        "get_active_project",
        "open_project",
        "pull",
        "reload_from_disk",
        "unsaved_changes",
    ),
    "flowfile_core.schemas.catalog_schema.NamespaceTree": ("children", "flows"),
}
"""The members a server's extension uses of an object ``RELIED_ON`` pins, by the object's dotted name: an attribute,
or a field a dataclass or a pydantic model declares. A remote catalog's members are also asked of the one registered."""
RELIED_ON_ROUTES = (
    ("GET", "/catalog/flows"),
    ("GET", "/hub_client/publish_check"),
    ("POST", "/hub_client/merge"),
    ("POST", "/hub_client/open"),
    ("POST", "/hub_client/publish"),
    ("POST", "/project/branches"),
    ("POST", "/project/branches/switch"),
)
"""Core's routes a server's extension calls or wraps, by method and path."""


@pytest.mark.parametrize("module", sorted(RELIED_ON))
def test_the_names_a_server_s_extension_relies_on_are_there(module):
    loaded = importlib.import_module(module)

    assert [name for name in RELIED_ON[module] if not hasattr(loaded, name)] == []


def _members(owner) -> set[str]:
    """The names ``owner`` answers: its attributes, and the fields it declares as a dataclass or a pydantic model."""
    names = set(dir(owner))
    if dataclasses.is_dataclass(owner):
        names |= {field.name for field in dataclasses.fields(owner)}
    return names | set(getattr(owner, "model_fields", {}))


@pytest.mark.parametrize("owner", sorted(RELIED_ON_MEMBERS))
def test_the_members_a_server_s_extension_relies_on_are_there(owner):
    members = _members(pkgutil.resolve_name(owner))

    assert [name for name in RELIED_ON_MEMBERS[owner] if name not in members] == []


def test_the_remote_catalog_a_client_registers_answers_every_member_relied_on():
    from flowfile_core.catalog import table_sources

    importlib.import_module("flowfile_core.hub_client.vend")
    registered = table_sources._remote
    relied_on = RELIED_ON_MEMBERS["flowfile_core.catalog.table_sources.RemoteCatalog"]

    assert registered is not None
    assert [name for name in relied_on if not callable(getattr(registered, name, None))] == []


def test_a_refusal_from_the_hub_client_keeps_its_status_and_its_sentence():
    from flowfile_core.hub_client.client import HubRefused

    refused = HubRefused(503, "Not now")

    assert (refused.status, refused.detail) == (503, "Not now")


def test_a_catalog_service_hands_out_the_repository_it_was_given():
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        assert CatalogService(repo).repo is repo


def test_the_routes_a_server_s_extension_relies_on_are_there():
    paths = core_main.app.openapi()["paths"]

    assert [(method, path) for method, path in RELIED_ON_ROUTES if method.lower() not in paths.get(path, {})] == []


def test_people_sign_in_with_a_password_unless_the_extension_says_how(monkeypatch):
    toy.use(monkeypatch, None)
    assert auth_routes.sign_in_method() == {"method": "password"}
    auth_routes._refuse_passwords()

    elsewhere = {"method": "hub", "url": "http://hub.example/open/3", "hub_url": "http://hub.example"}
    extension = SimpleNamespace(
        sign_in_method=lambda: elsewhere, password_refusal=lambda: "This server signs people in through hub.example"
    )
    toy.use(monkeypatch, extension)

    assert auth_routes.sign_in_method() == elsewhere
    with pytest.raises(HTTPException) as refused:
        auth_routes._refuse_passwords()
    assert (refused.value.status_code, refused.value.detail) == (403, "This server signs people in through hub.example")


def test_the_setup_status_names_the_server_its_storage_dir_keeps(monkeypatch):
    toy.use(monkeypatch, None)
    assert asyncio.run(public_routes.get_setup_status()).node is None

    kept = Identity(name="team-1", url="http://hub.example", issuer="http://hub.example", recorded_name="team-1")
    toy.use(monkeypatch, SimpleNamespace(identity=lambda: kept))
    assert asyncio.run(public_routes.get_setup_status()).node == "team-1"

    told = Identity(name="team-1", url="http://hub.example", issuer="http://hub.example")
    toy.use(monkeypatch, SimpleNamespace(identity=lambda: told))
    assert asyncio.run(public_routes.get_setup_status()).node is None


def test_the_extension_refuses_a_person_wherever_core_takes_their_token_and_is_not_asked_about_other_callers(
    monkeypatch,
):
    from fastapi.testclient import TestClient

    from flowfile_core.auth import jwt as core_jwt
    from flowfile_core.database.connection import get_db_context

    asked: list[tuple] = []

    def access_refusal(user, claims):
        asked.append((user.username, claims.get("sid")))
        return None if claims.get("sid") == "kept" else HTTPException(status_code=401, detail="This sign-in ended")

    kept = core_jwt.create_access_token({"sub": "local_user", "sid": "kept"})
    ended = core_jwt.create_access_token({"sub": "local_user", "sid": "ended"})
    client = TestClient(core_main.app)

    def answers(token: str, route: str) -> tuple:
        response = client.get(route, headers={"Authorization": f"Bearer {token}"})
        return response.status_code, response.json().get("detail") if response.status_code != 200 else None

    toy.use(monkeypatch, None)
    assert answers(ended, "/auth/users/me") == (200, None), "with no extension core takes the token as it always has"

    toy.use(monkeypatch, SimpleNamespace(access_refusal=access_refusal))
    # /kernels/flavours sits behind the kernel router's sign-in and, unlike /kernels/, answers without Docker.
    for route in ("/auth/users/me", "/catalog/namespaces", "/kernels/flavours"):
        assert answers(kept, route) == (200, None), route
        assert answers(ended, route) == (401, "This sign-in ended"), route
    with get_db_context() as db:
        assert core_jwt.get_current_user_sync(kept, db).username == "local_user"
        with pytest.raises(HTTPException) as refused:
            core_jwt.get_current_user_sync(ended, db)
        assert refused.value.detail == "This sign-in ended"
        with pytest.raises(HTTPException):
            core_jwt.get_user_or_internal_service(ended, None, None, db)

    asked.clear()
    internal = {"X-Internal-Token": core_jwt.get_internal_token()}
    assert client.get("/catalog/namespaces", headers=internal).status_code == 200
    assert client.get("/auth/users/me").status_code == 401
    assert asked == [], "a caller that is no person, and a token core refuses itself, are not put to the extension"


@pytest.fixture
def catalog_client(monkeypatch):
    """The catalog as the local user reads it, on a server whose own scheduler is not running."""
    from fastapi.testclient import TestClient

    from flowfile_core.auth.jwt import create_access_token
    from flowfile_core.routes import catalog as catalog_routes
    from flowfile_core.schemas.catalog_schema import SchedulerStatusOut

    monkeypatch.setattr(toy, "calls", [])
    monkeypatch.setattr(toy, "answers", {})
    monkeypatch.setattr(catalog_routes, "_scheduler_status", lambda db: SchedulerStatusOut(active=False))
    return TestClient(core_main.app, headers={"Authorization": f"Bearer {create_access_token({'sub': 'local_user'})}"})


def _asked_for_a_note() -> set:
    return {call for call in toy.calls if call[0] == "schedules_note"}


def _schedules_notes(client) -> set:
    """The note of this server's own scheduler on each route that tells its state: one when they agree."""
    overview = client.get("/catalog/overview").json()
    told = [client.get("/catalog/scheduler/status").json(), overview["scheduler"], overview["schedulers"][0]]
    return {status["note"] for status in [*told, client.get("/catalog/schedulers").json()[0]]}


def test_the_extension_says_where_schedules_run_wherever_the_scheduler_s_state_is_read(monkeypatch, catalog_client):
    toy.use(monkeypatch, toy)
    toy.answers["schedules_note"] = " Schedules made here run on team-1 after a publish. "

    assert _schedules_notes(catalog_client) == {"Schedules made here run on team-1 after a publish."}
    assert _asked_for_a_note() == {("schedules_note", 1)}, "it is asked with the reader's id"


@pytest.mark.parametrize("answer", [None, "", "  ", 7, {"note": "x"}, RuntimeError("no answer"), HTTPException(503)])
def test_an_extension_that_fails_or_says_no_sentence_leaves_the_scheduler_s_state_as_it_is(
    monkeypatch, catalog_client, answer
):
    toy.use(monkeypatch, toy)
    toy.answers["schedules_note"] = answer

    assert _schedules_notes(catalog_client) == {None}
    assert _asked_for_a_note() == {("schedules_note", 1)}


@pytest.mark.parametrize("extension", [None, SimpleNamespace(identity=lambda: None)])
def test_without_the_hook_nothing_is_said_about_where_schedules_run(monkeypatch, catalog_client, extension):
    toy.use(monkeypatch, extension)

    assert _schedules_notes(catalog_client) == {None}


def test_a_scheduler_stopped_by_hand_says_so_until_it_is_started_again(monkeypatch, catalog_client):
    from flowfile_core.routes import catalog as catalog_routes

    class Embedded:
        async def start(self):
            pass

        async def stop(self):
            pass

    held = [Embedded()]
    monkeypatch.setattr(catalog_routes, "_stopped_by_hand", False)
    monkeypatch.setattr(catalog_routes, "FlowScheduler", Embedded)
    monkeypatch.setattr(catalog_routes, "get_scheduler", lambda: held[0])
    monkeypatch.setattr(catalog_routes, "set_scheduler", lambda scheduler: held.__setitem__(0, scheduler))

    def told() -> bool:
        return catalog_client.get("/catalog/scheduler/status").json()["stopped_by_hand"]

    assert told() is False, "one that never ran here was not stopped here"
    assert catalog_client.post("/catalog/scheduler/stop").status_code == 200
    assert told() is True
    assert catalog_client.post("/catalog/scheduler/start").status_code == 200
    assert told() is False


def test_a_running_scheduler_is_not_talked_over_by_the_extension(monkeypatch, catalog_client):
    from flowfile_core.routes import catalog as catalog_routes
    from flowfile_core.schemas.catalog_schema import SchedulerStatusOut

    monkeypatch.setattr(catalog_routes, "_scheduler_status", lambda db: SchedulerStatusOut(active=True))
    toy.use(monkeypatch, toy)
    toy.answers["schedules_note"] = "Schedules made here run on team-1 after a publish."

    assert _schedules_notes(catalog_client) == {None}
    assert _asked_for_a_note() == set()


@pytest.fixture
def stubbed_server(monkeypatch):
    """``run`` up to the point it serves: the server records the sockets it is handed, and the process is not marked
    as serving."""
    served = []

    class Server:
        def __init__(self, config):
            self.config = config

        def run(self, sockets=None):
            served.append((self.config, sockets))

    monkeypatch.setattr(core_main, "_Server", Server)
    monkeypatch.setattr(core_main.signal, "signal", lambda *args: None)
    monkeypatch.setattr(core_main, "start_parent_death_watcher", lambda stop: None)
    monkeypatch.setattr(core_main, "install_access_log_redaction", lambda: None)
    monkeypatch.setattr(core_main.compute_registry, "mark_serving", lambda: None)
    return served


def test_core_serves_on_the_socket_its_extension_s_last_step_answers(monkeypatch, stubbed_server):
    bound = socket.socket()
    bound.bind(("127.0.0.1", 0))
    port = bound.getsockname()[1]
    steps = []
    extension = SimpleNamespace(
        before_serving=lambda service, host, port, app: steps.append((service, host, port, app)) or bound
    )
    toy.use(monkeypatch, extension)

    with bound:
        core_main.run(host="127.0.0.1", port=port)

        ((config, sockets),) = stubbed_server
        assert sockets == [bound]
    assert steps == [("core", "127.0.0.1", port, core_main.app)]
    assert core_main.serving_port is None


def test_without_a_socket_from_its_extension_uvicorn_binds_core_s_port_as_it_always_has(monkeypatch, stubbed_server):
    toy.use(monkeypatch, SimpleNamespace(before_serving=lambda service, host, port, app: None))

    core_main.run(host="127.0.0.1", port=64002)

    ((config, sockets),) = stubbed_server
    assert (config.host, config.port, sockets) == ("127.0.0.1", 64002, None)


def test_a_last_step_that_stops_core_serves_nothing(monkeypatch, stubbed_server):
    def refuse(service, host, port, app):
        raise SystemExit(2)

    toy.use(monkeypatch, SimpleNamespace(before_serving=refuse))

    with pytest.raises(SystemExit) as stopped:
        core_main.run(host="127.0.0.1", port=64002)

    assert stopped.value.code == 2
    assert stubbed_server == []


def test_a_storage_dir_marked_for_another_extension_is_not_served(monkeypatch, stubbed_server, tmp_path):
    marker = tmp_path / server_extension.MARKER_FILE
    marker.write_text("an_extension_not_loaded\n", encoding="utf-8")
    monkeypatch.setattr(server_extension, "_marker", lambda: marker)
    toy.use(monkeypatch, None)

    with pytest.raises(SystemExit) as stopped:
        core_main.run(host="127.0.0.1", port=64002)

    assert stopped.value.code == 2
    assert stubbed_server == []


@pytest.mark.parametrize("named,mounted", [(TOY, True), (None, False)], ids=["named", "not named"])
def test_core_mounts_the_routes_of_the_extension_its_configuration_names_and_of_no_other(tmp_path, named, mounted):
    code = (
        "import logging\n"
        "logging.getLogger('passlib').setLevel(logging.ERROR)\n"
        "import flowfile_core.main as core_main\n"
        "print('/toy/hello' in core_main.app.openapi()['paths'])\n"
    )
    env = {
        **os.environ,
        "FLOWFILE_STORAGE_DIR": str(tmp_path / "storage"),
        "FLOWFILE_USER_DATA_DIR": str(tmp_path / "user"),
        "FLOWFILE_DB_PATH": str(tmp_path / "catalog.db"),
        "FLOWFILE_SECURE_STORAGE_PATH": str(tmp_path / "secure"),
        "FLOWFILE_TELEMETRY": "0",
        "TESTING": "True",
    }
    env.pop(server_extension.VARIABLE, None)
    if named:
        env[server_extension.VARIABLE] = named

    done = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=600)

    assert done.returncode == 0, done.stderr
    assert done.stdout.split()[-1] == str(mounted)
