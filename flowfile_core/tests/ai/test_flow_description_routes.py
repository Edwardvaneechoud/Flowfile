"""``POST /ai/flow_description`` drafts a description from the flow's structure alone, on every model, and stores
nothing: the open flow keeps the text it had and the record says what was sent, never the draft. A reply is taken
without a fence or a model's thinking around it, and one that cannot be used is a 503 with one sentence."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import call, flow_description_routes, record
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, PROVIDERS
from flowfile_core.ai.providers.base import ChatResponse
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import FlowRegistration
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema
from flowfile_core.schemas.flow_description import flow_summary
from tests.ai.fake_providers import ScriptedProvider
from tests.semantic.world import build_world, drop_world, say

FLOW_ID = 9_951
DRAFT = "Keeps the sales of one region. It answers which orders came from there.\n\n- One row per order."


def _as(user_id: int) -> None:
    main.app.dependency_overrides[get_current_active_user] = lambda: PydanticUser(id=user_id, username="local_user")


@pytest.fixture
def client() -> Iterator[TestClient]:
    _as(1)
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


def _open(flow: FlowGraph) -> FlowGraph:
    flow_file_handler._flows[FLOW_ID] = flow
    flow_file_handler._register_user_session(1, FLOW_ID)
    return flow


def _empty_flow(name: str = "regional sales") -> FlowGraph:
    settings = schemas.FlowSettings(
        flow_id=FLOW_ID, name=name, execution_mode="Performance", execution_location="local"
    )
    return FlowGraph(flow_settings=settings, name=name)


def _filter_on(flow: FlowGraph, formula: str) -> None:
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=FLOW_ID,
            node_id=2,
            depending_on_id=1,
            description="keeps NOTECANARY-7",
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter=formula),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))


@pytest.fixture
def flow() -> Iterator[FlowGraph]:
    """A Manual input step holding a row canary, and a filter comparing a column with a literal canary."""
    graph = _empty_flow()
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="region", data_type="String")],
                data=[["ROWCANARY-71", "US"]],
            ),
        )
    )
    _filter_on(graph, "[region]=='LITCANARY-42'")
    _open(graph)
    try:
        yield graph
    finally:
        flow_file_handler._flows.pop(FLOW_ID, None)
        flow_file_handler._unregister_user_session(1, FLOW_ID)


def _model(monkeypatch: pytest.MonkeyPatch, *replies: str, name: str = "openai") -> ScriptedProvider:
    provider = ScriptedProvider(replies)
    provider.name = name
    monkeypatch.setattr(flow_description_routes, "resolve", lambda *_a, **_k: provider)
    return provider


def _post(client: TestClient, **extra: Any):
    return client.post("/ai/flow_description", json={"flow_id": FLOW_ID, **extra})


@pytest.fixture
def register() -> Iterator[Any]:
    """Registers a file for person 1 and answers the registration's id."""
    made: list[int] = []

    def _register(path: Any, name: str = "Sales by region") -> int:
        with get_db_context() as db:
            row = FlowRegistration(name=name, flow_path=str(path), owner_id=1)
            db.add(row)
            db.commit()
            made.append(row.id)
            return row.id

    yield _register
    with get_db_context() as db:
        db.query(FlowRegistration).filter(FlowRegistration.id.in_(made)).delete()
        db.commit()


def _post_saved(client: TestClient, registration_id: int, **extra: Any):
    return client.post("/ai/flow_description", json={"registration_id": registration_id, **extra})


def test_a_saved_flow_is_described_from_its_file_open_or_not(client, flow, register, tmp_path, monkeypatch):
    path = tmp_path / "saved.yaml"
    flow.save_flow(str(path))
    registration = register(path)
    before, open_flows = path.read_bytes(), set(flow_file_handler._flows)
    _filter_on(flow, "[unsaved_column]=='x'")
    provider = _model(monkeypatch, DRAFT, DRAFT)

    while_open = _post_saved(client, registration)
    flow_file_handler._flows.pop(FLOW_ID)
    response = _post_saved(client, registration)

    for answer in (while_open, response):
        assert answer.status_code == 200, answer.text
        assert answer.json()["description"] == DRAFT
    for messages in provider.calls:
        everything = "\n".join(m.content or "" for m in messages)
        assert "Flow name: `Sales by region`" in everything and "region" in everything
        for absent in ("unsaved_column", "ROWCANARY-71", "LITCANARY-42", "NOTECANARY-7", str(path)):
            assert absent not in everything, absent
    assert path.read_bytes() == before
    assert set(flow_file_handler._flows) == open_flows - {FLOW_ID}, "the flow was put in a session"
    kept = record.read(1, response.json()["record_id"])
    assert (kept["kind"], kept["flow_name"], kept["sent"]["level"]) == (
        "flow_description",
        "Sales by region",
        "structure",
    )
    [source] = kept["sent"]["sources"]
    assert (source["name"], source.get("open")) == ("Sales by region", None)


def test_a_saved_flow_that_cannot_be_described_asks_no_model(client, register, tmp_path, monkeypatch):
    provider = _model(monkeypatch, DRAFT)
    empty = tmp_path / "empty.yaml"
    _empty_flow().save_flow(str(empty))
    broken = tmp_path / "broken.yaml"
    broken.write_text("nodes: [", encoding="utf-8")
    for path, says in (
        (empty, flow_description_routes.NO_STEPS),
        (broken, flow_description_routes.UNREADABLE),
        (tmp_path / "gone.yaml", flow_description_routes.UNREADABLE),
    ):
        response = _post_saved(client, register(path))
        assert (response.status_code, response.json()["detail"]) == (422, says), path
    assert _post_saved(client, 987_654_321).status_code == 404
    assert _post_saved(client, 1, flow_id=FLOW_ID).status_code == 422
    assert client.post("/ai/flow_description", json={}).status_code == 422
    assert provider.calls == []


def test_a_draft_is_answered_and_nothing_is_stored(client, flow, monkeypatch):
    flow.flow_settings.description = "The text it had."
    revision, steps = flow.revision, len(flow.nodes)
    provider = _model(monkeypatch, DRAFT)

    response = _post(client)

    assert response.status_code == 200, response.text
    answer = response.json()
    assert answer["description"] == DRAFT
    assert flow_summary(answer["description"]) == (
        "Keeps the sales of one region. It answers which orders came from there."
    )
    assert (flow.flow_settings.description, flow.revision, len(flow.nodes)) == ("The text it had.", revision, steps)
    [sent] = provider.calls
    asked = sent[-1].content
    assert "region" in asked and "Flow name: `regional sales`" in asked and "## Description request" in asked
    assert provider.surfaces == ["flow_description"] and provider.tools == [[]]

    kept = record.read(1, answer["record_id"])
    assert (kept["kind"], kept["status"], kept["outcome"]) == ("flow_description", "done", "answered")
    assert (kept["sent"]["level"], kept["sent"]["calls"]) == ("structure", ["flow_description"])
    assert [(s["name"], s["kind"]) for s in kept["sent"]["sources"]] == [("regional sales", "flow")]
    assert kept["usage"]["calls"] == 1
    assert "one region" not in str(kept)


@pytest.mark.parametrize("name", ["openai", LOCAL_PROVIDER_ID])
def test_no_data_value_goes_to_any_model_also_when_the_request_asks_for_it(client, flow, monkeypatch, name):
    provider = _model(monkeypatch, DRAFT, name=name)

    response = _post(client, send_values=True)

    assert response.status_code == 200, response.text
    everything = "\n".join(m.content or "" for m in provider.calls[0])
    assert "region" in everything
    for canary in ("ROWCANARY-71", "LITCANARY-42", "NOTECANARY-7"):
        assert canary not in everything, canary


@pytest.mark.parametrize("saved", [False, True])
def test_a_column_kept_from_ai_is_named_nowhere_not_even_in_the_flows_name(
    client, monkeypatch, register, tmp_path, saved
):
    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        graph = _empty_flow("card_number checks")
        graph.add_catalog_reader(
            input_schema.NodeCatalogReader(flow_id=FLOW_ID, node_id=1, catalog_table_id=world.orders_id)
        )
        _filter_on(graph, "[card_number] != ''")
        provider = _model(monkeypatch, DRAFT)
        if saved:
            graph.save_flow(str(tmp_path / "kept.yaml"))
            response = _post_saved(client, register(tmp_path / "kept.yaml", "card_number checks"))
        else:
            _open(graph)
            response = _post(client)
    finally:
        flow_file_handler._flows.pop(FLOW_ID, None)
        flow_file_handler._unregister_user_session(1, FLOW_ID)
        drop_world(world)
    assert response.status_code == 200, response.text
    everything = "\n".join(m.content or "" for m in provider.calls[0])
    assert "region" in everything and "card_number" not in everything


@pytest.mark.parametrize(
    "reply",
    [f"```markdown\n{DRAFT}\n```", f"```\n{DRAFT}\n```\n", f"<think>Which region?</think>\n\n{DRAFT}", f"\n{DRAFT}\n"],
)
def test_what_a_model_puts_around_the_draft_is_taken_off(client, flow, monkeypatch, reply):
    _model(monkeypatch, reply)
    assert _post(client).json()["description"] == DRAFT


def test_a_code_block_inside_the_draft_stays(client, flow, monkeypatch):
    draft = "Keeps one region.\n\n```\nregion = 'x'\n```"
    _model(monkeypatch, draft)
    assert _post(client).json()["description"] == draft


@pytest.mark.parametrize(
    ("reply", "finish", "reason", "says"),
    [
        ("  ", "stop", "empty_response", "The model's answer was empty."),
        ("Keeps the sales of", "length", "cut_off", "The model's answer was cut off before it was finished."),
        ("x" * 10_001, "stop", "too_long", "The model's answer was too long for a description."),
    ],
)
def test_a_reply_that_cannot_be_used_is_a_503_with_one_sentence_and_a_failed_record(
    client, flow, monkeypatch, reply, finish, reason, says
):
    class _Replying(ScriptedProvider):
        async def chat(self, *_a: Any, **_kw: Any) -> ChatResponse:
            return ChatResponse(model=self.model, content=reply, finish_reason=finish)

    monkeypatch.setattr(flow_description_routes, "resolve", lambda *_a, **_k: _Replying())
    failed: list[tuple[str, str]] = []
    real = flow_description_routes.fail_record
    monkeypatch.setattr(
        flow_description_routes, "fail_record", lambda opened, *why: (failed.append(why), real(opened, *why))
    )

    response = _post(client)

    assert (response.status_code, response.json()["detail"]) == (503, says)
    assert failed == [(reason, says)]


def test_a_provider_that_fails_is_a_503_that_quotes_nothing_of_it(client, flow, monkeypatch):
    class _Failing(ScriptedProvider):
        async def chat(self, *_a: Any, **_kw: Any) -> ChatResponse:
            raise RuntimeError("secret detail of the provider")

    monkeypatch.setattr(flow_description_routes, "resolve", lambda *_a, **_k: _Failing())

    response = _post(client)

    assert response.status_code == 503
    assert response.json()["detail"] == "The AI provider call failed (RuntimeError)."


def test_a_flow_without_steps_or_not_open_here_is_a_422_and_asks_no_model(client, monkeypatch):
    provider = _model(monkeypatch, DRAFT)
    assert _post(client).json()["detail"] == "This flow is not open."
    _open(_empty_flow())
    try:
        empty = _post(client)
        _as(2)
        another = _post(client)
    finally:
        flow_file_handler._flows.pop(FLOW_ID, None)
        flow_file_handler._unregister_user_session(1, FLOW_ID)
    assert (empty.status_code, empty.json()["detail"]) == (422, flow_description_routes.NO_STEPS)
    assert (another.status_code, another.json()["detail"]) == (422, "This flow is not open.")
    assert provider.calls == []


def test_nothing_set_up_an_unknown_provider_and_ai_off_answer_as_every_ai_place(client, flow, monkeypatch):
    monkeypatch.setattr(call, "_local_status", lambda: (False, True))
    monkeypatch.setattr(call, "detect_env_fallback", lambda _name: False)
    nothing = _post(client, provider="local")
    assert nothing.status_code == 409 and nothing.json()["detail"]["code"] == "AI_NOT_SET_UP"
    assert _post(client, provider="imaginary").status_code == 404
    FEATURE_FLAG_AI.set(False)
    assert _post(client).status_code == 503


def test_every_provider_has_a_model_for_it():
    assert [name for name, cls in PROVIDERS.items() if "flow_description" not in cls.surface_models] == []


def test_importing_the_route_does_not_import_litellm():
    code = "import sys, flowfile_core.ai.flow_description_routes; sys.exit('litellm' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], check=False, timeout=120).returncode == 0
