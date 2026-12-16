"""The staged agent with a strong model writes the whole flow in one call, and the notebook stages the difference."""

from __future__ import annotations

import ast
import json
import re
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes, diff, record, sessions
from flowfile_core.ai.agents import one_call
from flowfile_core.ai.local_model import code_build
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.notebook import reconcile
from flowfile_core.notebook.runner import install_notebook_runner
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.semantic.world import build_world, drop_world, say

_FLOW_ID = 9821
_USER = PydanticUser(id=1, username="local_user")
_STRONG = "openai/gpt-6-luna"
_BLOCK = re.compile(r"## Current flow\n```python\n(.*?)\n```", re.DOTALL)


class _Scripted:
    """An OpenAI provider whose replies come from ``reply(messages)``; it keeps every call's messages and options."""

    name = "openai"
    supports_tools = True
    supports_streaming = False

    def __init__(self, model: str, reply: Callable[[list[Any]], str]) -> None:
        self.model = model
        self.reply = reply
        self.calls: list[tuple[list[Any], dict[str, Any]]] = []

    async def chat(self, messages, **kwargs) -> ChatResponse:  # type: ignore[no-untyped-def]
        self.calls.append((list(messages), kwargs))
        return ChatResponse(
            model=self.model,
            content=self.reply(messages),
            finish_reason="stop",
            usage=Usage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
        )


def _editing(edit: Callable[[str], str]) -> Callable[[list[Any]], str]:
    """A reply that sends back the canvas block it was shown, changed by ``edit``."""

    def reply(messages: list[Any]) -> str:
        block = _BLOCK.search(messages[-1].content)
        return f"```python\n# Changed as asked.\n{edit(block.group(1) if block else '')}\n```"

    return reply


def _settings() -> schemas.FlowSettings:
    return schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_agent_one_call"
    )


def _plain_canvas() -> FlowGraph:
    """A manual input, a filter and a sort: one chained statement in the notebook."""
    graph = FlowGraph(flow_settings=_settings(), name="one_call")
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="region", data_type="String"),
                    input_schema.MinimalFieldInfo(name="amount", data_type="Int64"),
                ],
                data=[["EU", "US", "EU"], [1, 2, 9]],
            ),
        )
    )
    graph.add_filter(
        input_schema.NodeFilter(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[amount] > 1"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    graph.add_sort(
        input_schema.NodeSort(
            flow_id=_FLOW_ID,
            node_id=3,
            depending_on_id=2,
            sort_input=[transform_schema.SortByInput(column="amount", how="desc")],
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(2, 3))
    return graph


@pytest.fixture
def opened() -> Iterator[Callable[[FlowGraph], FlowGraph]]:
    install_notebook_runner()
    sessions.clear_for_tests()
    diff.clear_for_tests()

    def open_flow(graph: FlowGraph) -> FlowGraph:
        flow_file_handler._flows[_FLOW_ID] = graph
        flow_file_handler._register_user_session(_USER.id, _FLOW_ID)
        return graph

    try:
        yield open_flow
    finally:
        flow_file_handler._flows.pop(_FLOW_ID, None)
        flow_file_handler._unregister_user_session(_USER.id, _FLOW_ID)
        sessions.clear_for_tests()
        diff.clear_for_tests()


@pytest.fixture
def client() -> Iterator[TestClient]:
    main.app.dependency_overrides[get_current_active_user] = lambda: _USER
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


def _start(client: TestClient, monkeypatch, provider: _Scripted, **body: Any) -> list[tuple[str, dict[str, Any]]]:
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: provider)
    response = client.post(
        "/ai/agent/start",
        json={"flow_id": _FLOW_ID, "prompt": "change the flow", "surface": "agent_staged", "provider": "openai", **body},
    )
    assert response.status_code == 200, response.text
    events = []
    for block in response.text.split("\n\n"):
        lines = block.splitlines()
        names = [line[len("event: ") :] for line in lines if line.startswith("event: ")]
        data = "".join(line[len("data: ") :] for line in lines if line.startswith("data: "))
        if names and data:
            events.append((names[0], json.loads(data)))
    return events


def _closing(events: list[tuple[str, dict[str, Any]]]) -> dict[str, Any]:
    [payload] = [payload for name, payload in events if name in ("complete", "awaiting_user_input")]
    return payload


def _staged(events: list[tuple[str, dict[str, Any]]]) -> dict[str, Any]:
    complete = _closing(events)
    assert complete["path"] == "one_call" and complete["diff_id"], complete
    return complete["diff_payload"]


def _uses_one_call(provider: _Scripted) -> bool:
    return any(messages[0].content == one_call.system_prompt() for messages, _ in provider.calls)


def test_an_edited_line_changes_that_node_and_the_canvas_only_on_accept(client, opened, monkeypatch):
    flow = opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert [m["node_id"] for m in staged["modifications"]] == [2]
    assert not (staged["additions"] or staged["deletions"] or staged["connections_added"])
    assert flow.get_node(2).setting_input.filter_input.advanced_filter == "[amount] > 1"
    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    assert "5" in flow.get_node(2).setting_input.filter_input.advanced_filter
    assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3]


def test_a_removed_line_stages_the_removal_of_its_node(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(
        _STRONG,
        _editing(lambda b: "# removes: ordered_3\n" + b.replace('    .sort(["amount"], descending=[True])\n', "")),
    )

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert [d["delete_node_id"] for d in staged["deletions"]] == [3]
    assert not (staged["additions"] or staged["modifications"])
    assert staged["rationale"] == "Removes 1 step. Changed as asked."


def test_an_added_line_stages_a_step_wired_to_the_live_node(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ntop = ordered_3.head(1)"))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    [addition] = staged["additions"]
    assert addition["insertion_context"]["upstream_node_ids"] == [3]
    assert not (staged["modifications"] or staged["deletions"] or staged["connections_added"])


def test_two_statements_on_one_line_stage_one_step_each(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ntop = ordered_3.head(2); first = top.head(1)"))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert len(staged["additions"]) == 2, staged["additions"]
    assert staged["additions"][0]["insertion_context"]["upstream_node_ids"] == [3]
    assert not (staged["modifications"] or staged["deletions"])


_READER_FALLBACK = "A one-step change cannot edit a Read from Catalog step, so it went step by step."


@pytest.fixture
def world() -> Iterator[Any]:
    built = build_world(owner_id=_USER.id)
    try:
        yield built
    finally:
        drop_world(built)


def _reader_canvas(world: Any) -> FlowGraph:
    """A Read from Catalog step on the world's orders, as the drawer leaves it, and a filter."""
    graph = FlowGraph(flow_settings=_settings(), name="reader")
    graph.add_catalog_reader(
        input_schema.NodeCatalogReader(
            flow_id=_FLOW_ID,
            node_id=1,
            catalog_table_id=world.orders_id,
            catalog_table_name="orders",
            catalog_namespace_id=world.sales_id,
            node_reference="orders",
        )
    )
    graph.add_filter(
        input_schema.NodeFilter(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter='[region] == "West"'),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    return graph


def test_where_sharing_is_on_a_canvas_with_a_catalog_reader_takes_the_stages_and_says_why(client, opened, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    graph = FlowGraph(flow_settings=_settings(), name="reader")
    graph.add_catalog_reader(input_schema.NodeCatalogReader(flow_id=_FLOW_ID, node_id=1, sql_query="SELECT 1 AS x"))
    opened(graph)
    provider = _Scripted(_STRONG, lambda _messages: "Nothing to add.")

    events = _start(client, monkeypatch, provider, send_values=True, skip_plan=True)

    assert provider.calls and not _uses_one_call(provider)
    assert provider.calls[0][1].get("tools")
    assert any(name == "info" and "Read from Catalog" in payload["message"] for name, payload in events)
    assert _closing(events)["fallback_reason"] == _READER_FALLBACK


def test_on_a_desktop_a_canvas_reading_a_catalog_table_takes_one_call_and_keeps_the_reader(
    client, opened, monkeypatch, world
):
    flow = opened(_reader_canvas(world))
    reader_before = flow.get_node(1).setting_input.model_dump()
    provider = _Scripted(_STRONG, _editing(lambda b: f'{b}\nregions = orders.select(["region"]).unique(["region"])'))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert len(provider.calls) == 1 and _uses_one_call(provider)
    assert 'orders = ff.read_catalog_table("orders"' in provider.calls[0][0][-1].content
    assert sorted(a["node_type"] for a in staged["additions"]) == ["select", "unique"]
    assert not (staged["modifications"] or staged["deletions"] or staged["connections_removed"])
    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    assert flow.get_node(1).setting_input.model_dump() == reader_before
    assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3, 4]


def test_a_step_chained_onto_an_unchanged_catalog_read_leaves_the_reader_as_it_is(client, opened, monkeypatch, world):
    flow = opened(_reader_canvas(world))
    reader_before = flow.get_node(1).setting_input.model_dump()
    chained = _editing(lambda b: re.sub(r"(namespace_id=\d+\))", r"\1.head(50)", b, count=1))
    provider = _Scripted(_STRONG, chained)

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert len(provider.calls) == 1
    assert [a["node_type"] for a in staged["additions"]] == ["sample"]
    assert not (staged["modifications"] or staged["deletions"])
    assert flow.get_node(1).setting_input.model_dump() == reader_before


def test_a_catalog_table_with_a_column_kept_back_takes_the_stages_and_the_name_reaches_no_prompt(
    client, opened, monkeypatch, world
):
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    opened(_reader_canvas(world))
    provider = _Scripted(_STRONG, lambda _messages: "Nothing to add.")

    events = _start(client, monkeypatch, provider, send_values=True, skip_plan=True)

    assert provider.calls and not _uses_one_call(provider)
    assert _closing(events)["fallback_reason"] == one_call.KEPT_BACK
    sent = [str(m.content or "") for messages, _ in provider.calls for m in messages]
    assert any("region" in text for text in sent)
    assert not [text for text in sent if "card_number" in text]


@pytest.mark.parametrize("table", ["gone", "another"])
def test_a_reader_whose_table_cannot_be_told_takes_the_stages_before_any_model_call(opened, world, table):
    flow = opened(_reader_canvas(world))
    other = world.orders_id + 10_000 if table == "gone" else world.customers_id
    flow.get_node(1).setting_input.catalog_table_id = other
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=_USER.id,
        user_prompt="keep the west",
        send_values=True,
        provider_name="openai",
        snapshot=sessions.capture_graph_snapshot(flow),
    )

    with pytest.raises(one_call.FallBack) as fell_back:
        one_call.prepare(flow, session)

    assert fell_back.value.reason == one_call.CANNOT_TELL


def test_a_new_catalog_read_in_the_reply_is_refused_and_the_run_takes_the_stages(client, opened, monkeypatch, world):
    opened(_reader_canvas(world))
    new_read = f'customers = ff.read_catalog_table("customers", namespace_id={world.crm_id})'
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\n{new_read}"))

    events = _start(client, monkeypatch, provider, send_values=True, skip_plan=True)

    assert _closing(events)["fallback_reason"] == one_call.DID_NOT_BUILD
    repair = provider.calls[1][0][-1].content
    assert repair.startswith("Your script failed") and one_call.CATALOG_READ_REASON in repair


def test_a_catalog_read_is_taken_only_as_the_canvas_has_it():
    canvas = 'orders = ff.read_catalog_table("orders", namespace_id=6)'
    read = ast.parse(canvas).body[0].value
    prepared = one_call.Prepared(fingerprint="", imports="", catalog_reads={code_build._statement_key(read)})
    one_call.check_catalog_reads(f"import flowfile as ff\n{canvas}\nwest = orders.head(2)", prepared)

    for line in (
        'orders = ff.read_catalog_table("customers", namespace_id=6)',
        'orders = ff.read_catalog_table("orders", namespace_id=7)',
        'orders = ff.read_catalog_table("orders", namespace_id=6, delta_version=1)',
        'orders = ff.read_catalog_sql("SELECT * FROM orders")',
        "read = ff.read_catalog_table",
        'other = flowfile.read_catalog_table("orders", namespace_id=6)',
    ):
        with pytest.raises(code_build.CodeBuildRefusal):
            one_call.check_catalog_reads(f"import flowfile as ff\n{canvas}\n{line}", prepared)


def test_a_listed_catalog_table_is_read_and_joined_in_one_call(client, opened, monkeypatch, world):
    flow = opened(_reader_canvas(world))
    call = f'ff.read_catalog_table("customers", namespace_full_name="{world.catalog}.crm")'
    join = 'with_customers = orders.join(customers, left_on="customer_id", right_on="customer_id", how="left")'
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ncustomers = {call}\n{join}"))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True, prompt="join with customers"))

    assert len(provider.calls) == 1 and f"`{call}`" in provider.calls[0][0][-1].content
    additions = {a["node_type"]: a for a in staged["additions"]}
    assert sorted(additions) == ["catalog_reader", "join"]
    reader = additions["catalog_reader"]["settings"]
    assert reader["catalog_table_id"] == world.customers_id and reader["cdc_mode"] == "off"
    assert reader["delta_version"] is None and reader["sql_query"] is None
    assert additions["join"]["insertion_context"]["right_input_node_id"] == reader["node_id"]
    assert not (staged["modifications"] or staged["deletions"])
    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    assert sorted(n.node_type for n in flow.nodes) == ["catalog_reader", "catalog_reader", "filter", "join"]


def test_a_new_catalog_read_is_taken_only_as_the_listed_call():
    listed = 'ff.read_catalog_table("customers", namespace_full_name="shop.crm")'
    key = code_build._statement_key(ast.parse(listed, mode="eval").body)
    prepared = one_call.Prepared(fingerprint="", imports="", offered={key: 5})
    one_call.check_catalog_reads(f"import flowfile as ff\ncustomers = {listed}", prepared)

    for line in (
        'customers = ff.read_catalog_table("customers", namespace_full_name="shop.crm", delta_version=1)',
        'customers = ff.read_catalog_table("customers", namespace_id=6)',
        'customers = ff.read_catalog_table("orders", namespace_full_name="shop.crm")',
        'customers = ff.read_catalog_sql("SELECT * FROM customers")',
    ):
        with pytest.raises(code_build.CodeBuildRefusal, match="listed"):
            one_call.check_catalog_reads(f"import flowfile as ff\n{line}", prepared)


def test_a_small_model_takes_the_stages(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted("openai/gpt-4o-mini", lambda _messages: "Nothing to add.")

    events = _start(client, monkeypatch, provider, send_values=True, skip_plan=True)

    assert provider.calls[0][1].get("tools")
    assert not any(name == "started" and payload.get("path") == "one_call" for name, payload in events)
    assert "fallback_reason" not in _closing(events)


def test_the_started_and_complete_events_carry_the_path_and_the_record(client, opened, monkeypatch):
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    script = 'import flowfile as ff\norders = ff.read_csv("orders.csv")\npaid = orders.filter(ff.col("status") == "paid")'
    provider = _Scripted(_STRONG, lambda _messages: f"```python\n# Reads orders.csv and keeps paid orders.\n{script}\n```")
    asked_after_chat = (
        "The user previously had this chat conversation in the AI drawer:\n\n"
        "User: what is in orders?\n\nAssistant: It holds CHATCANARY-5.\n\n---\n\n"
        "User's latest message: keep the paid orders\n\nUse the conversation above as the context for what to build."
    )

    events = _start(client, monkeypatch, provider, prompt=asked_after_chat)

    names = [name for name, _ in events]
    started = next(payload for name, payload in events if name == "started")
    assert started["path"] == "one_call" and names.index("started") < names.index("complete")
    complete = _closing(events)
    assert complete["path"] == "one_call" and complete["record_id"]
    kept = record.read(_USER.id, complete["record_id"])
    assert kept["kind"] == "agent" and kept["sent"]["calls"] == [one_call.SURFACE]
    assert kept["request"]["prompt"] == "keep the paid orders"


def test_a_rejection_with_no_reason_ends_a_one_call_run_without_asking_the_model(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))
    first = _closing(_start(client, monkeypatch, provider, send_values=True))
    asked = len(provider.calls)

    ended = _closing(_follow_up(client, first["session_id"], action="rejected_diff", rejected_diff_id=first["diff_id"]))

    assert len(provider.calls) == asked
    assert ended["diff_id"] is None and ended["diff_payload"] is None and "no reason" in ended["rationale"]


def test_with_values_off_a_strong_model_sends_no_script_and_takes_the_stages(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, lambda _messages: "Nothing to add.")

    events = _start(client, monkeypatch, provider, skip_plan=True)

    assert provider.calls
    assert not any("## Current flow" in str(m.content) for messages, _ in provider.calls for m in messages)
    assert _closing(events)["fallback_reason"] == one_call.VALUES_OFF


def test_with_values_off_the_repair_round_quotes_no_line_of_a_file(client, opened, monkeypatch, tmp_path):
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    data = tmp_path / "sec.csv"
    data.write_text("HEADERCANARY-17,x\n1,2\n")
    script = (
        f"import flowfile as ff\nsec = ff.read_csv({str(data)!r})\n"
        'totals = sec.group_by(["customer"]).agg(ff.col("amount").sum().alias("t"))'
    )
    replies = [f"```python\n# Totals per customer.\n{script}\n```"] * 2

    provider = _Scripted(_STRONG, lambda _messages: replies.pop(0) if replies else "Nothing to add.")
    _start(client, monkeypatch, provider, skip_plan=True)

    repair = provider.calls[1][0][-1].content
    assert repair.startswith("Your script failed")
    assert "HEADERCANARY" not in repair and "left out" in repair


def _follow_up(client: TestClient, session_id: str, **body: Any) -> list[tuple[str, dict[str, Any]]]:
    response = client.post(f"/ai/agent/{session_id}/followup", json=body)
    assert response.status_code == 200, response.text
    events = []
    for block in response.text.split("\n\n"):
        lines = block.splitlines()
        names = [line[len("event: ") :] for line in lines if line.startswith("event: ")]
        data = "".join(line[len("data: ") :] for line in lines if line.startswith("data: "))
        if names and data:
            events.append((names[0], json.loads(data)))
    return events


def test_a_follow_up_of_a_one_call_run_stays_on_the_one_call_path(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))
    first = _closing(_start(client, monkeypatch, provider, send_values=True))

    rejected = _follow_up(
        client,
        first["session_id"],
        action="rejected_diff",
        message="keep amounts above 3",
        rejected_diff_id=first["diff_id"],
        send_values=True,
    )
    asked = provider.calls[-1][0][-1].content
    assert "change the flow" in asked
    assert "The person rejected the last proposed change. Their reason: keep amounts above 3." in asked
    assert _closing(rejected)["path"] == "one_call" and _closing(rejected)["diff_id"]

    typed = _follow_up(
        client, first["session_id"], action="user_message", message="sort the other way", send_values=True
    )
    asked = provider.calls[-1][0][-1].content
    assert asked.endswith("## Request\nsort the other way")
    assert _closing(typed)["path"] == "one_call"
    assert len(provider.calls) == 3
    assert all(messages[0].content == one_call.system_prompt() for messages, _ in provider.calls)


def _named_canvas() -> FlowGraph:
    """The plain canvas with its steps named source, kept and answer: one statement per step."""
    graph = _plain_canvas()
    for node_id, name in ((1, "source"), (2, "kept"), (3, "answer")):
        graph.get_node(node_id).setting_input.node_reference = name
    return graph


def _without_kept_answer_rebound(block: str) -> str:
    """The canvas block with the filter left out and ``answer`` rebound to a new step on the source."""
    kept = [s for s in block.split("\n") if not s.startswith(("kept = ", "answer = ", "    ", ")"))]
    return "\n".join([*kept, "answer = source.head(1)"])


def test_a_step_leaves_only_when_the_reply_names_it(client, opened, monkeypatch):
    flow = opened(_named_canvas())
    provider = _Scripted(_STRONG, _editing(_without_kept_answer_rebound))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    [addition] = staged["additions"]
    assert addition["insertion_context"]["upstream_node_ids"] == [1]
    assert addition["settings"]["node_reference"] is None
    assert not (staged["deletions"] or staged["modifications"] or staged["connections_removed"])
    assert "Changed as asked" not in staged["rationale"]
    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3, 4]
    assert flow.get_node(3).setting_input.node_reference == "answer"


def test_a_data_question_keeps_every_step_the_reply_leaves_out_or_renames(client, opened, monkeypatch):
    flow = opened(_named_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: "# removes: kept, answer\n" + _without_kept_answer_rebound(b)))

    plain = _staged(_start(client, monkeypatch, provider, send_values=True))
    assert sorted(d["delete_node_id"] for d in plain["deletions"]) == [2, 3]

    staged = _staged(_start(client, monkeypatch, provider, send_values=True, adds_only=True))

    [addition] = staged["additions"]
    assert addition["insertion_context"]["upstream_node_ids"] == [1]
    assert addition["settings"]["node_reference"] is None
    assert not (staged["deletions"] or staged["modifications"] or staged["connections_removed"])
    assert staged["rationale"] == one_call.KEPT_EVERY_STEP
    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3, 4]
    names = [n.setting_input.node_reference for n in flow.nodes]
    assert names.count("answer") == 1 and flow.get_node(3).setting_input.node_reference == "answer"


def test_a_change_that_would_still_alter_a_step_of_a_data_question_is_refused():
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=_USER.id,
        user_prompt="how many?",
        provider_name="openai",
        snapshot=sessions.GraphSnapshot(flow_id=_FLOW_ID, node_ids=()),
        adds_only=True,
    )
    flow = _named_canvas()
    plan = reconcile.ReconcilePlan(operations=[schemas.DeleteNodeOperation(op="delete_node", node_id=2)])

    with pytest.raises(code_build.CodeBuildRefusal) as refused:
        one_call.stage(flow, session, one_call.Prepared(fingerprint="", imports=""), plan, None)
    assert refused.value.message == one_call.KEEP_EVERY_STEP


def test_a_follow_up_message_after_a_data_question_may_change_steps_again(client, opened, monkeypatch):
    opened(_named_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ncount = source.head(1)"))
    first = _closing(_start(client, monkeypatch, provider, send_values=True, adds_only=True))
    assert sessions.get_session(first["session_id"]).adds_only is True

    _follow_up(client, first["session_id"], action="user_message", message="drop the filter", send_values=True)

    assert sessions.get_session(first["session_id"]).adds_only is False


def test_an_added_step_never_takes_the_name_of_a_step_that_stays(client, opened, monkeypatch):
    flow = opened(_named_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\nanswer = answer.head(1)"))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    [addition] = staged["additions"]
    assert addition["insertion_context"]["upstream_node_ids"] == [3]
    assert addition["settings"]["node_reference"] is None
    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    names = [n.setting_input.node_reference for n in flow.nodes]
    assert names.count("answer") == 1 and flow.get_node(3).setting_input.node_reference == "answer"


def test_a_script_that_changes_nothing_ends_with_the_apps_note_and_the_models_own_line(client, opened, monkeypatch):
    opened(_plain_canvas())
    reason = "The filter already keeps amounts above 1, so the flow stays as it is."

    def unchanged(messages: list[Any]) -> str:
        block = _BLOCK.search(messages[-1].content).group(1)
        return f"```python\n# {reason}\n{block}\n```"

    complete = _closing(_start(client, monkeypatch, _Scripted(_STRONG, unchanged), send_values=True))

    assert complete["path"] == "one_call" and complete["diff_id"] is None and complete["op_count"] == 0
    assert complete["note"] == one_call.UNCHANGED and complete["rationale"] == reason
    told = sessions.get_session(complete["session_id"]).rationale
    assert told.startswith(one_call.UNCHANGED) and told.endswith(reason)


def test_a_run_that_only_adds_steps_with_a_step_selected_takes_one_call_and_names_the_selected_statement(
    client, opened, monkeypatch
):
    opened(_named_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\nrows = kept.head(1)"))

    events = _start(client, monkeypatch, provider, send_values=True, adds_only=True, selected_node_ids=[2])
    staged = _staged(events)

    assert len(provider.calls) == 1 and _uses_one_call(provider)
    selected = provider.calls[0][0][-1].content.partition("## Selected on the canvas\n")[2]
    assert "`kept`" in selected and "`answer`" not in selected
    assert [s["kind"] for s in _closing(events)["sent"]["sources"]] == ["flow", "node"]
    [addition] = staged["additions"]
    assert addition["insertion_context"]["upstream_node_ids"] == [2]
    assert not (staged["deletions"] or staged["modifications"] or staged["connections_removed"])


def test_one_call_reads_and_builds_on_a_listed_virtual_table_without_running_its_producer(
    client, opened, monkeypatch, world
):
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable, CatalogTableReadLink, FlowRegistration
    from flowfile_core.flowfile.flow_graph import catalog_resolution

    with get_db_context() as db:
        view = CatalogTable(
            name="biggest-sales-city",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
            storage_format="delta",
            schema_json=json.dumps([{"name": "City", "dtype": "String"}, {"name": "total_sales", "dtype": "Float64"}]),
            table_type="virtual",
            is_optimized=True,
            column_count=2,
        )
        producer = FlowRegistration(
            name="restricted_view_producer",
            flow_path="/tmp/restricted_view_producer.yaml",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
        )
        db.add_all([view, producer])
        db.flush()
        db.add(CatalogTableReadLink(table_id=world.orders_id, registration_id=producer.id))
        restricted_view = CatalogTable(
            name="restricted_orders_view",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
            storage_format="delta",
            schema_json=json.dumps([{"name": "region", "dtype": "String"}]),
            table_type="virtual",
            producer_registration_id=producer.id,
            column_count=1,
        )
        db.add(restricted_view)
        db.commit()
        view_id, restricted_view_id, producer_id = view.id, restricted_view.id, producer.id

    try:
        from flowfile_core.flowfile.flow_graph.builders import catalog as catalog_builder

        def _fail_resolve(*_a, **_kw):
            raise AssertionError("virtual table producer must not run during one-call planning")

        monkeypatch.setattr(catalog_resolution, "_resolve_virtual_table", _fail_resolve)
        monkeypatch.setattr(catalog_builder, "_resolve_virtual_table", _fail_resolve)

        # 1. Empty flow: add virtual table and sort on its column in one call.
        opened(FlowGraph(flow_settings=_settings(), name="empty"))
        call = f'ff.read_catalog_table("biggest-sales-city", namespace_full_name="{world.catalog}.sales")'
        script = (
            f"```python\nimport flowfile as ff\ncities = {call}\n"
            'top = cities.sort("total_sales", descending=True)\n```'
        )
        provider = _Scripted(_STRONG, lambda _messages: script)

        events = _start(
            client,
            monkeypatch,
            provider,
            send_values=True,
            prompt="Can you add biggest-sales-city to a flow and sort by total_sales?",
        )
        staged = _staged(events)
        assert len(provider.calls) == 1 and f"`{call}` (virtual table)" in provider.calls[0][0][-1].content
        additions = {a["node_type"]: a for a in staged["additions"]}
        assert sorted(additions) == ["catalog_reader", "sort"]
        reader = additions["catalog_reader"]["settings"]
        assert reader["catalog_table_id"] == view_id
        assert reader["catalog_full_table_name"] == f"{world.catalog}.sales.biggest-sales-city"

        accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
        assert accepted.status_code == 200, accepted.text

        # 2. Existing flow holding a clean virtual table reader: follow-up edit also succeeds in one call.
        provider2 = _Scripted(_STRONG, _editing(lambda b: f"{b}\nfirst_five = top.head(5)"))
        events2 = _start(client, monkeypatch, provider2, send_values=True, prompt="Keep only the top 5")
        staged2 = _staged(events2)
        assert _closing(events2)["path"] == "one_call"
        assert [a["node_type"] for a in staged2["additions"]] == ["sample"]

        # 3. Existing flow holding a virtual table derived from a restricted table falls back with KEPT_BACK.
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        restricted_flow = FlowGraph(flow_settings=_settings(), name="restricted_virtual")
        restricted_flow.add_catalog_reader(
            input_schema.NodeCatalogReader(
                flow_id=_FLOW_ID,
                node_id=1,
                catalog_table_id=restricted_view_id,
                catalog_table_name="restricted_orders_view",
                catalog_namespace_id=world.sales_id,
                catalog_full_table_name=f"{world.catalog}.sales.restricted_orders_view",
            )
        )
        opened(restricted_flow)
        session = sessions.AgentSession(
            flow_id=_FLOW_ID,
            user_id=_USER.id,
            user_prompt="keep the west",
            send_values=True,
            provider_name="openai",
            snapshot=sessions.capture_graph_snapshot(restricted_flow),
        )
        with pytest.raises(one_call.FallBack) as fell_back:
            one_call.prepare(restricted_flow, session)
        assert fell_back.value.reason == one_call.KEPT_BACK
    finally:
        with get_db_context() as db:
            db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id == producer_id).delete()
            db.query(CatalogTable).filter(CatalogTable.id.in_([view_id, restricted_view_id])).delete()
            db.query(FlowRegistration).filter(FlowRegistration.id == producer_id).delete()
            db.commit()


class _Tooled(_Scripted):
    """The staged agent's replies: each a list of tool calls or a closing text, in order, whenever tools are offered."""

    def __init__(self, model: str, steps: list[Any]) -> None:
        super().__init__(model, lambda _messages: "Nothing to add.")
        self.steps = list(steps)

    async def chat(self, messages, **kwargs) -> ChatResponse:  # type: ignore[no-untyped-def]
        if not kwargs.get("tools"):
            return await super().chat(messages, **kwargs)
        self.calls.append((list(messages), kwargs))
        step = self.steps.pop(0) if self.steps else "Done."
        calls = step if isinstance(step, list) else []
        return ChatResponse(
            model=self.model,
            content=None if calls else step,
            tool_calls=calls,
            finish_reason="tool_calls" if calls else "stop",
            usage=Usage(),
        )


def _classify(kind: str) -> list[ToolCall]:
    return [ToolCall(id=f"c-{kind}", name="flowfile.meta.classify_intent", arguments={"op_kind": kind, "rationale": kind})]


@pytest.mark.parametrize(
    ("model", "body"),
    [(_STRONG, {}), ("openai/gpt-4o-mini", {"send_values": True}), (_STRONG, {"surface": "agent_complex"})],
    ids=["values_off_falls_back", "small_model", "single_shot_full"],
)
def test_a_data_question_on_the_staged_agent_stages_no_removal_of_a_step(client, opened, monkeypatch, model, body):
    flow = opened(_plain_canvas())
    delete = [ToolCall(id="d", name="flowfile.graph.delete_node", arguments={"flow_id": _FLOW_ID, "node_id": 3})]
    steps = (
        [delete, "Removed the sort."]
        if body.get("surface") == "agent_complex"
        else [_classify("delete"), delete, _classify("other"), "Removed the sort."]
    )
    provider = _Tooled(model, steps)

    complete = _closing(_start(client, monkeypatch, provider, adds_only=True, skip_plan=True, **body))

    assert not (complete.get("diff_payload") or {}).get("deletions")
    session = sessions.get_session(complete["session_id"])
    refusals = [m.content for m in session.messages if m.role == "tool" and m.name == "flowfile.graph.delete_node"]
    assert refusals and "only adds steps" in refusals[0]
    assert "## Keep every step" in session.messages[1].content
    assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3]


def test_a_data_question_on_the_staged_agent_stages_no_settings_change(client, opened, monkeypatch):
    flow = opened(_plain_canvas())
    new = flow.get_node(2).setting_input.model_dump(mode="json")
    new["filter_input"]["advanced_filter"] = "[amount] > 5"
    update = [
        ToolCall(
            id="u",
            name="flowfile.graph.update_node_settings",
            arguments={"flow_id": _FLOW_ID, "node_id": 2, "settings": new},
        )
    ]
    provider = _Tooled(_STRONG, [_classify("modify"), update, _classify("other"), "Changed the filter."])

    complete = _closing(_start(client, monkeypatch, provider, adds_only=True, skip_plan=True))

    assert not (complete.get("diff_payload") or {}).get("modifications")
    assert flow.get_node(2).setting_input.filter_input.advanced_filter == "[amount] > 1"


def test_one_call_keeps_the_cache_and_backend_of_a_changed_step(client, opened, monkeypatch):
    flow = opened(_plain_canvas())
    flow.get_node(2).setting_input.cache_results = True
    flow.get_node(2).setting_input.execution_location = "worker:gpu"
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    [mod] = staged["modifications"]
    assert (mod["new_settings"]["cache_results"], mod["new_settings"]["execution_location"]) == (True, "worker:gpu")


def test_a_second_accept_of_one_diff_finds_it_decided_and_a_failed_accept_leaves_it(client, opened, monkeypatch):
    flow = opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ntop = ordered_3.head(1)"))
    diff_id = _staged(_start(client, monkeypatch, provider, send_values=True))["diff_id"]

    def failing(_flow, _diff):
        raise diff.DiffDriftError([99])

    with monkeypatch.context() as patched:
        patched.setattr(diff, "apply_diff", failing)
        assert client.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": _FLOW_ID}).status_code == 409
    assert diff.get_diff(diff_id) is not None

    real = diff.apply_diff
    answers: list[int] = []

    def accept_during(flow_, diff_):
        answers.append(client.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": _FLOW_ID}).status_code)
        return real(flow_, diff_)

    monkeypatch.setattr(diff, "apply_diff", accept_during)
    assert client.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": _FLOW_ID}).status_code == 200
    assert answers == [404]
    assert client.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": _FLOW_ID}).status_code == 404
    assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3, 4]


def test_a_save_as_moves_the_staged_change_and_the_session_to_the_new_flow_id(client, opened, monkeypatch):
    flow = opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ntop = ordered_3.head(1)"))
    complete = _closing(_start(client, monkeypatch, provider, send_values=True))
    new_id = _FLOW_ID + 1
    try:
        flow.flow_id = new_id
        flow_file_handler.rekey_flow(_FLOW_ID, new_id, _USER.id)

        assert diff.get_diff(complete["diff_id"]).flow_id == new_id
        session = sessions.get_session(complete["session_id"])
        assert (session.flow_id, session.snapshot.flow_id) == (new_id, new_id)
        accepted = client.post(f"/ai/diff/{complete['diff_id']}/accept", json={"flow_id": new_id})
        assert accepted.status_code == 200, accepted.text
        assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3, 4]
    finally:
        flow_file_handler._flows.pop(new_id, None)
        flow_file_handler._unregister_user_session(_USER.id, new_id)
