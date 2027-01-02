"""On a server joined with keys of its own, an editor call that reaches one of the hub's servers carries the token of
the person who made it, never that of the person the server's row belongs to.

``worker:team`` belongs to ``ana``; the person signed in to core is ``dee``. The server is a loopback stand-in that
records the token of each request and holds nothing.
"""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import jwt
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.ai import diff as ai_diff
from flowfile_core.assistant import routes as assistant_routes
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import ConfiguredBackend
from flowfile_core.flowfile.execution import registry
from flowfile_core.flowfile.execution.protocol import JobHandle, ResultRef
from flowfile_core.flowfile.flow_data_engine.subprocess_operations import handshake
from flowfile_core.hub_client import node_tokens, session
from flowfile_core.routes import flow_merge, hub_client, user_defined_components
from flowfile_core.routes.routes import editor_call, flow_file_handler
from shared.compute_protocol import local_capabilities
from shared.server_extension import Identity
from shared.tests import toy_server_extension
from tests.conftest import _set_protocol
from tests.flowfile.execution.graph_helpers import add_manual_input, make_graph, ranks
from tests.hub_client.conftest import HUB_URL, compute_node, sign_in_through_hub

ANA = 41
TEAM = "worker:team"


class StandInServer:
    """Records ``(method, path, who the token is for)`` of each request; it answers its capabilities and 404 to the rest."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str]] = []
        outer, capabilities = self, local_capabilities().model_dump_json().encode()

        class Handler(BaseHTTPRequestHandler):
            def _answer(self):
                self.rfile.read(int(self.headers.get("Content-Length") or 0))
                sub = jwt.decode(self.headers["X-Flowfile-Internal"], options={"verify_signature": False})["sub"]
                outer.calls.append((self.command, self.path, sub))
                body = capabilities if self.path.endswith("/capabilities") else b"{}"
                self.send_response(200 if body is capabilities else 404)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = do_DELETE = _answer

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def last(self) -> tuple[str, str]:
        return self.calls[-1][:2]

    def people(self) -> set[str]:
        return {person for _, _, person in self.calls}


@pytest.fixture
def server():
    stand_in = StandInServer()
    yield stand_in
    stand_in.server.shutdown()
    stand_in.server.server_close()


@pytest.fixture
def api(store) -> TestClient:
    c = TestClient(main.app)
    c.headers["Authorization"] = f"Bearer {c.post('/auth/token').json()['access_token']}"
    return c


@pytest.fixture
def dee(api, hub, server, monkeypatch) -> int:
    """The id of the person signed in to core, ``dee`` on the hub; ``ana`` is signed in too and the row is hers."""
    _set_protocol(monkeypatch, True)
    monkeypatch.setattr(node_tokens, "_tokens", {})
    own = Identity(name="core-1", url=HUB_URL, issuer=None, joined=True)
    toy_server_extension.use(monkeypatch, SimpleNamespace(identity=lambda: own))
    registry.reset()
    user_id = api.get("/auth/users/me").json()["id"]
    hub.nodes = [compute_node(3, "team", worker_url=server.url)]
    hub.accounts["dee"] = "s3cret"
    sign_in_through_hub(hub, ANA, "ana")
    sign_in_through_hub(hub, user_id, "dee")
    with get_db_context() as db:
        db.add(ConfiguredBackend(id=TEAM, url=server.url, remote_id=3, account_user_id=ANA))
        db.commit()
    yield user_id
    with get_db_context() as db:
        db.query(ConfiguredBackend).delete()
        db.commit()
    registry.reset()
    handshake.reset_handshake()


@pytest.fixture
def flow(dee, tmp_path):
    """A flow open in ``dee``'s session whose step 1 holds a result on ``team``."""
    flow_id = flow_file_handler.add_flow(name="dees", flow_path=str(tmp_path / "dees.yaml"), user_id=dee)
    opened = flow_file_handler.get_flow(flow_id)
    add_manual_input(opened, 1, ranks(3))
    opened.get_node(1).results.result_ref = ResultRef(TEAM, "held", {}, 3, "materialised", b"{}")
    yield opened
    if flow_file_handler.get_flow(flow_id) is not None:
        opened.flow_settings.is_running = False
        flow_file_handler.delete_flow(flow_id)


def test_cancelling_a_run_reaches_the_server_as_the_person_who_cancels(api, server, flow):
    flow.flow_settings.is_running = True
    flow.get_node(1)._submit_in_flight = JobHandle(TEAM, "job-1")

    response = api.post("/flow/cancel/", params={"flow_id": flow.flow_id})

    assert response.status_code == 200, response.text
    assert server.last() == ("POST", "/v1/jobs/job-1/cancel") and server.people() == {"dee"}


def test_deleting_a_step_releases_its_result_as_the_person_who_deletes(api, server, flow):
    response = api.post("/editor/delete_node/", params={"flow_id": flow.flow_id, "node_id": 1})

    assert response.status_code == 200, response.text
    assert server.last() == ("DELETE", "/v1/results/held") and server.people() == {"dee"}


def test_closing_a_flow_releases_its_results_as_the_person_who_closes(api, server, flow):
    response = api.post("/editor/close_flow/", params={"flow_id": flow.flow_id})

    assert response.status_code == 200, response.text
    assert server.last() == ("DELETE", "/v1/results/held") and server.people() == {"dee"}


def test_a_batch_of_edits_releases_a_steps_result_as_the_person_who_edits(api, server, flow):
    operations = [{"op": "delete_node", "node_id": 1}]

    response = api.post(
        "/editor/apply_operations/", json={"flow_id": flow.flow_id, "label": "Remove", "operations": operations}
    )

    assert response.status_code == 200, response.text
    assert server.last() == ("DELETE", "/v1/results/held") and server.people() == {"dee"}


def test_accepting_an_ai_change_releases_a_steps_result_as_the_person_who_accepts(api, server, flow, dee):
    deletion = ai_diff.StagedDeletion(delete_node_id=1, settings_digest=flow.get_node(1).settings_digest())
    change = ai_diff.GraphDiff(session_id="staged", flow_id=flow.flow_id, user_id=dee, deletions=[deletion])

    response = api.post(f"/ai/diff/{ai_diff.register_diff(change)}/accept", json={"flow_id": flow.flow_id})

    assert response.status_code == 200, response.text
    assert ("DELETE", "/v1/results/held", "dee") in server.calls and server.people() == {"dee"}


@pytest.mark.parametrize(
    "module, path",
    [
        (flow_merge, "/editor/merge/resolve/"),
        (hub_client, "/merge"),
        (user_defined_components, "/update_user_defined_node"),
        (user_defined_components, "/dry-run"),
        (assistant_routes, "/tasks/{task_id}/add"),
    ],
)
def test_an_editor_route_kept_in_another_module_is_an_editor_call_too(module, path):
    route = next(route for route in module.router.routes if route.path == path)

    assert editor_call in [dependency.dependency for dependency in route.dependencies]


def test_a_person_signed_out_of_the_hub_closes_a_flow_and_nobody_elses_token_is_sent(api, server, flow, dee, hub):
    session.clear(dee)

    response = api.post("/editor/close_flow/", params={"flow_id": flow.flow_id})

    assert response.status_code == 200, response.text
    assert server.calls == [] and hub.minted == []


def test_a_run_with_nobody_in_an_editor_carries_the_token_of_the_person_it_is_for(server, dee):
    graph = make_graph(9971, execution_location=TEAM)
    add_manual_input(graph, 1, ranks(3))

    with registry.acting_for(dee):
        graph.run_graph()

    assert server.calls and server.people() == {"dee"}


def test_a_call_for_nobody_outside_a_run_keeps_the_token_of_the_rows_person_and_says_so(server, dee, caplog):
    with caplog.at_level("INFO", logger=node_tokens.logger.name):
        registry.backend(TEAM).cancel(JobHandle(TEAM, "job-1"))

    assert server.people() == {"ana"}
    assert "is made for nobody" in caplog.text


def test_a_run_for_nobody_is_refused_and_sends_nothing(server, dee):
    graph = make_graph(9972, execution_location=TEAM)
    add_manual_input(graph, 1, ranks(3))

    assert graph.run_graph().success is False
    assert server.calls == []
