"""The staged agent with a strong model writes the whole flow in one call, and the notebook stages the difference."""

from __future__ import annotations

import ast
import json
import re
from collections.abc import Callable, Iterator
from typing import Any

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes, diff, diff_checks, record, sessions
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
    assert staged["rationale"] == (
        "Removes 1 step: Sort data (Sort by amount desc).\nThe model's note: Changed as asked."
    )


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


@pytest.mark.parametrize("mode", ["electron", "docker"])
def test_a_canvas_reading_a_catalog_table_takes_one_call_and_keeps_the_reader_in_every_mode(
    client, opened, monkeypatch, world, mode
):
    monkeypatch.setenv("FLOWFILE_MODE", mode)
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
    assert "## Request\nsort the other way\n" in f"{asked}\n"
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
    assert staged["rationale"].endswith(f"\n{one_call.KEPT_EVERY_STEP}")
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


def _unchanged(messages: list[Any]) -> str:
    return f"```python\n# Not possible with these calls.\n{_BLOCK.search(messages[1].content).group(1)}\n```"


@pytest.mark.parametrize("asked_twice", [False, True])
def test_a_request_the_calls_cannot_do_goes_on_with_the_agent_that_sees_every_step(
    client, opened, monkeypatch, asked_twice
):
    flow = opened(_plain_canvas())

    def reply(messages: list[Any]) -> str:
        if messages[0].content != one_call.system_prompt():
            return "Which step should I add?"
        if not asked_twice:
            return '```json\n{"needs_other_steps": "Puts two tables under each other."}\n```'
        return _unchanged(messages)

    provider = _Scripted(_STRONG, reply)
    closing = _closing(_start(client, monkeypatch, provider, send_values=True, skip_plan=True))

    asked = [messages for messages, _ in provider.calls if messages[0].content == one_call.system_prompt()]
    assert len(asked) == (2 if asked_twice else 1)
    assert closing["path"] == "staged" and closing["fallback_reason"] == one_call.OTHER_STEPS
    session = sessions.get_session(closing["session_id"])
    assert session.surface == "agent_complex" and session.path == "staged"
    offered = {tool.name for tool in provider.calls[-1][1]["tools"]}
    assert "flowfile.graph.place_step" in offered and len(flow.nodes) == 3


def test_a_script_that_changes_nothing_ends_with_the_apps_note_and_the_models_own_line(client, opened, monkeypatch):
    opened(_plain_canvas())
    reason = "The filter already keeps amounts above 1, so the flow stays as it is."

    def unchanged(messages: list[Any]) -> str:
        if messages[-1].content == one_call.NOTHING_CHANGED:
            return '```json\n{"already_gives": "filtered"}\n```'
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


@pytest.mark.parametrize("send_values", [True, False])
def test_the_whole_chat_reaches_a_run_and_its_follow_up_as_the_values_rule_allows(
    client, opened, monkeypatch, send_values
):
    flow = opened(FlowGraph(flow_settings=_settings(), name="empty"))
    provider = _Scripted(_STRONG, lambda messages: '```json\n{"answer": "Which file?"}\n```')
    history = [
        {"role": role, "content": f"{word} {i}"} for i in range(8) for role, word in (("user", "ask"), ("assistant", "say"))
    ]

    closing = _closing(_start(client, monkeypatch, provider, send_values=send_values, history=history))
    asked = provider.calls[-1][0][-1].content
    _follow_up(
        client,
        closing["session_id"],
        action="user_message",
        message="the csv",
        history=[*history, {"role": "user", "content": "ask 8"}],
        send_values=send_values,
    )
    followed = provider.calls[-1][0][-1].content

    assert not flow.nodes and closing["path"] == "one_call"
    for text in (asked, followed):
        assert all(f"User: ask {i}" in text for i in range(8))
        assert all((f"Assistant: say {i}" in text) is send_values for i in range(8))
    assert "User's latest message: change the flow" in asked
    assert "User: ask 8" in followed and "the csv" in followed


@pytest.mark.parametrize("send_values", [True, False])
def test_a_follow_up_of_a_session_that_keeps_its_messages_gets_what_was_said_since(
    client, opened, monkeypatch, send_values
):
    opened(_plain_canvas())

    def reply(messages: list[Any]) -> str:
        if messages[0].content == one_call.system_prompt():
            return '```json\n{"needs_other_steps": "Puts two tables under each other."}\n```'
        return "Which step should I add?"

    provider = _Scripted(_STRONG, reply)
    first = _closing(_start(client, monkeypatch, provider, send_values=True, skip_plan=True))
    history = [
        {"role": "user", "content": "[Agent] change the flow"},
        {"role": "assistant", "content": "Which step should I add?"},
        {"role": "user", "content": "What does big mean here?"},
        {"role": "assistant", "content": "Bob ordered for 900."},
    ]

    _follow_up(
        client,
        first["session_id"],
        action="user_message",
        message="a filter on the big ones",
        history=history,
        send_values=send_values,
    )
    asked = [m.content for m in provider.calls[-1][0] if m.role == "user"][-1]
    assert "User: What does big mean here?" in asked and "a filter on the big ones" in asked
    assert ("Bob ordered for 900." in asked) is send_values
    typed = sessions.get_session(first["session_id"]).own_words
    assert typed.endswith("a filter on the big ones") and "What does big mean" not in typed


def test_a_reply_that_names_a_column_kept_back_goes_to_no_agent_run(client, opened, monkeypatch, world):
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    opened(_reader_canvas(world))
    provider = _Scripted(_STRONG, lambda _messages: "Which step should I add?")
    history = [
        {"role": "user", "content": "What is in it?"},
        {"role": "assistant", "content": "card_number is 4111 for West."},
        {"role": "assistant", "content": "It has a region."},
    ]

    first = _closing(_start(client, monkeypatch, provider, send_values=True, skip_plan=True, history=history))
    later = [{"role": "user", "content": "change the flow"}, *history]
    body = {"action": "user_message", "message": "go on", "history": later, "send_values": True}
    _follow_up(client, first["session_id"], **body)

    sent = [str(m.content or "") for messages, _ in provider.calls for m in messages]
    assert any("It has a region." in text for text in sent)
    assert not [text for text in sent if "card_number" in text or "4111" in text]


class _Tools(_Scripted):
    """Calls the tools ``steps`` name, one a round, then answers in words."""

    def __init__(self, *steps: tuple[str, dict[str, Any]]) -> None:
        super().__init__(_STRONG, lambda _messages: "Done.")
        self.steps = list(steps)

    async def chat(self, messages, **kwargs) -> ChatResponse:  # type: ignore[no-untyped-def]
        response = await super().chat(messages, **kwargs)
        if self.steps:
            name, arguments = self.steps.pop(0)
            response.content = ""
            response.tool_calls = [ToolCall(id=f"c{len(self.calls)}", name=name, arguments=arguments)]
        return response

    def sent(self) -> list[str]:
        return [str(m.content or "") for messages, _ in self.calls for m in messages]


@pytest.mark.parametrize("named_by", ["id", "full name", "name", "sql"])
def test_a_catalog_table_the_run_adds_or_was_given_keeps_its_kept_back_column_from_the_model(
    client, opened, monkeypatch, world, named_by
):
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    reader = {
        "id": {"catalog_table_id": world.orders_id},
        "full name": {"catalog_full_table_name": f"{world.catalog}.sales.orders"},
        "name": {"catalog_table_name": "orders", "catalog_namespace_id": world.sales_id},
        "sql": {"sql_query": "select * from orders"},
    }[named_by]
    provider = _Tools(("flowfile.graph.add_catalog_reader", reader))
    history = [
        {"role": "user", "content": "Who paid the most?"},
        {"role": "assistant", "content": "card_number 4111 paid the most."},
    ]

    _start(
        client,
        monkeypatch,
        provider,
        send_values=True,
        surface="agent_complex",
        table_ids=[world.orders_id],
        history=history,
    )

    assert len(provider.calls) == 2 and any("status: staged" in text for text in provider.sent())
    assert not [text for text in provider.sent() if "card_number" in text or "4111" in text]


def test_how_a_step_is_set_up_is_told_whole_when_a_column_kept_back_has_a_fields_name(client, opened, monkeypatch):
    opened(_plain_canvas())
    monkeypatch.setattr(agent_routes, "kept_columns", lambda *_a: frozenset({"name"}))
    provider = _Tools(("flowfile.schema.describe_step", {"node_type": "random_split"}))

    _start(client, monkeypatch, provider, send_values=True, surface="agent_complex")

    [told] = [m.content for m in provider.calls[-1][0] if m.role == "tool"]
    assert '"name"' in told and "<kept back>" not in told


def test_a_reply_written_with_no_data_goes_with_values_off_and_the_record_says_when_values_went(
    client, opened, monkeypatch
):
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    provider = _Scripted(_STRONG, lambda _messages: '```json\n{"answer": "Which file?"}\n```')
    history = [
        {"role": "assistant", "content": "Add a Drop duplicates step.", "values": False},
        {"role": "assistant", "content": "Bob earns 90000."},
    ]

    closed = _closing(_start(client, monkeypatch, provider, send_values=False, history=history))
    asked = provider.calls[-1][0][-1].content
    assert "Add a Drop duplicates step." in asked and "90000" not in asked
    assert closed["sent"]["level"] == "nothing"

    closed = _closing(_start(client, monkeypatch, provider, send_values=True, history=history))
    assert "90000" in provider.calls[-1][0][-1].content and closed["sent"]["level"] == "values"

    # the switch goes off for the follow-up: the figure stays behind, and so does the mark
    body = {"action": "user_message", "message": "the csv", "history": history, "send_values": False}
    closed = _closing(_follow_up(client, closed["session_id"], **body))
    asked = provider.calls[-1][0][-1].content
    assert "Add a Drop duplicates step." in asked and "90000" not in asked
    assert closed["sent"]["level"] == "nothing"


@pytest.mark.parametrize("surface", ["agent_staged", "agent_complex"])
def test_a_rejection_with_a_reason_gets_what_was_said_since_the_run(client, opened, monkeypatch, surface):
    opened(_plain_canvas())
    if surface == "agent_staged":
        provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))
    else:
        provider = _Tools(("flowfile.graph.add_sample", {"sample_size": 3, "depending_on_id": 3}))
    first = _closing(_start(client, monkeypatch, provider, send_values=True, surface=surface))
    history = [
        {"role": "user", "content": "change the flow"},
        {"role": "assistant", "content": "I staged a change to the flow for you to accept or reject."},
        {"role": "user", "content": "Big means 100 or more."},
    ]

    provider.reply = lambda _messages: '```json\n{"answer": "Which one?"}\n```'
    body = {"message": "use what I just said", "rejected_diff_id": first["diff_id"], "send_values": True}
    _follow_up(client, first["session_id"], action="rejected_diff", history=history, **body)

    asked = [m.content for m in provider.calls[-1][0] if m.role == "user"][-1]
    assert "User: Big means 100 or more." in asked and "use what I just said" in asked

    # a second rejection sends what came after the first, not the same turns again
    history += [{"role": "user", "content": "[Rejected] use what I just said"}, {"role": "assistant", "content": "Ok."}]
    history += [{"role": "user", "content": "Small means under 10."}]
    _follow_up(client, first["session_id"], action="rejected_diff", message="now this", history=history)
    everything = "\n".join(str(m.content or "") for m in provider.calls[-1][0])
    assert "Small means under 10." in everything and everything.count("Big means 100 or more.") == 1


def test_a_rejected_change_keeps_no_data_value_once_the_switch_goes_off_and_keeps_the_persons_words(
    client, opened, monkeypatch
):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))
    history = [{"role": "user", "content": "Big means 100 or more."}]
    first = _closing(_start(client, monkeypatch, provider, send_values=True, history=history))
    history += [{"role": "user", "content": "change the flow"}, {"role": "assistant", "content": "I staged a change."}]
    history += [{"role": "user", "content": "Who earns most?"}, {"role": "assistant", "content": "Bob earns 90000."}]

    second = _closing(
        _follow_up(client, first["session_id"], action="rejected_diff", message="no", history=history, send_values=True)
    )
    assert "90000" in provider.calls[-1][0][-1].content and second["sent"]["turns"] == 5
    provider.reply = lambda _messages: "Which one?"
    before = len(provider.calls)
    third = _closing(
        _follow_up(client, first["session_id"], action="rejected_diff", message="no", history=history, send_values=False)
    )

    sent = [str(m.content or "") for messages, _ in provider.calls[before:] for m in messages]
    assert sent and not [text for text in sent if "90000" in text]
    assert any("Big means 100 or more." in text for text in sent) and third["sent"]["level"] != "values"
    assert "90000" not in sessions.get_session(first["session_id"]).user_prompt


def test_a_follow_up_with_a_file_line_still_finds_where_its_session_stood(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, lambda _messages: "Which step should I add?")
    first = _closing(_start(client, monkeypatch, provider, send_values=True, surface="agent_complex"))
    history = [{"role": "user", "content": "change the flow"}, {"role": "assistant", "content": "Which step?"}]
    follow = {"action": "user_message", "send_values": True}

    files = "\n\nFiles in context: /data/a.csv"
    asked = {"message": f"add a filter{files}", "asked": "add a filter", "history": history}
    _follow_up(client, first["session_id"], **follow, **asked)
    said = ["[Agent] add a filter", "Which step?", "Big means 100 or more.", "Noted."]
    history += [{"role": role, "content": text} for role, text in zip(["user", "assistant"] * 2, said, strict=True)]
    asked = {"message": f"keep the big ones{files}", "asked": "keep the big ones", "history": history}
    _follow_up(client, first["session_id"], **follow, **asked)

    sent = [m.content for m in provider.calls[-1][0] if m.role == "user"][-1]
    assert "User: Big means 100 or more." in sent and "keep the big ones" in sent
    assert sessions.get_session(first["session_id"]).own_words == "change the flow\nadd a filter\nkeep the big ones"


def test_a_script_that_cannot_be_fixed_may_hand_the_request_over_in_its_repair_round(client, opened, monkeypatch):
    opened(_plain_canvas())

    def reply(messages: list[Any]) -> str:
        if messages[0].content != one_call.system_prompt():
            return "Which step should I add?"
        if one_call.CANNOT_FIX in messages[-1].content:
            return '```json\n{"needs_other_steps": "Groups by the month of a date."}\n```'
        return "```python\n# Groups by month.\nimport flowfile as ff\nprint(1)\n```"

    closing = _closing(_start(client, monkeypatch, _Scripted(_STRONG, reply), send_values=True, skip_plan=True))

    assert closing["fallback_reason"] == one_call.OTHER_STEPS


def _with_code_step() -> FlowGraph:
    """The plain canvas with a Polars code step under its sort."""
    graph = _plain_canvas()
    graph.add_polars_code(
        input_schema.NodePolarsCode(
            flow_id=_FLOW_ID,
            node_id=4,
            depending_on_ids=[3],
            polars_code_input=transform_schema.PolarsCodeInput(
                polars_code="output_df = input_df.with_columns(pl.lit('SECRET').alias('tag'))"
            ),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(3, 4))
    return graph


def test_a_code_step_stands_as_one_fixed_line_and_the_run_stays_on_one_call(client, opened, monkeypatch):
    graph = opened(_with_code_step())
    provider = _Scripted(_STRONG, _editing(lambda block: f'{block}\nfirst = {_name_of_fixed(block)}.head(1)'))
    staged = _staged(_start(client, monkeypatch, provider, prompt="keep one row", send_values=True))
    asked = provider.calls[0][0][-1].content
    assert "ff.fixed_step(" in asked and "SECRET" not in asked and "def _polars" not in asked
    assert [a["node_type"] for a in staged["additions"]] == ["sample"]
    assert staged["additions"][0]["insertion_context"]["upstream_node_ids"] == [4]
    assert not (staged["deletions"] or staged["modifications"] or staged["connections_removed"])
    assert graph.get_node(4).setting_input.polars_code_input.polars_code.startswith("output_df")


def _name_of_fixed(block: str) -> str:
    return re.search(r"^(\w+) = ff\.fixed_step\(", block, re.MULTILINE).group(1)


def test_a_fixed_line_is_never_changed_or_removed(opened):
    flow = opened(_with_code_step())
    session = sessions.AgentSession(
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        user_prompt="x",
        send_values=True,
        provider_name="openai",
        snapshot=sessions.capture_graph_snapshot(flow),
    )
    prepared = one_call.prepare(flow, session)
    name = _name_of_fixed(prepared.block)
    script = re.sub(r"\s*# .*", "", prepared.block)
    one_call.check_fixed(script, prepared)
    for wrong in (script.replace("ff.fixed_step(", "ff.fixed_step(1, "), f"# removes: {name}\n{script}"):
        with pytest.raises(code_build.CodeBuildRefusal, match="stays exactly as it is"):
            one_call.check_fixed(wrong, prepared)


def test_a_script_that_does_less_than_its_comment_is_asked_again_and_then_taken(client, opened, monkeypatch):
    opened(_plain_canvas())

    def reply(messages: list[Any]) -> str:
        block = _BLOCK.search(next(m.content for m in messages if m.role == "user")).group(1)
        return f"```python\n# Renames region to area and keeps one row.\n{block}\nfirst = {_last_name(block)}.head(1)\n```"

    provider = _Scripted(_STRONG, reply)
    staged = _staged(_start(client, monkeypatch, provider, prompt="rename region to area, keep one row", send_values=True))
    assert len(provider.calls) == 2
    assert "says it renames a column" in provider.calls[1][0][-1].content
    assert staged["rationale"].startswith("Adds 1 step: Take Sample (First 1 rows).\nThe model's note: ")


def _last_name(block: str) -> str:
    return re.findall(r"^(\w+) = ", block, re.MULTILINE)[-1]


def test_a_script_that_only_reads_is_asked_for_the_rest(client, opened, monkeypatch, tmp_path):
    path = tmp_path / "customers.csv"
    path.write_text("id,segment\n1,Enterprise\n2,SMB\n")
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    read = f'import flowfile as ff\ncustomers = ff.read_csv({str(path)!r})'
    whole = f'{read}\nvip = customers.filter(ff.col("segment") == "Enterprise")'

    def reply(messages: list[Any]) -> str:
        return f"```python\n# Reads customers.csv and marks the VIPs.\n{whole if len(messages) > 2 else read}\n```"

    provider = _Scripted(_STRONG, reply)
    staged = _staged(_start(client, monkeypatch, provider, prompt=f"read {path} and mark the vips", send_values=True))
    assert [a["node_type"] for a in staged["additions"]] == ["read", "filter"]
    assert 'segment (String): only "Enterprise", "SMB"' in provider.calls[0][0][-1].content


def test_a_named_files_values_stay_out_with_values_off(client, opened, monkeypatch, tmp_path):
    path = tmp_path / "customers.csv"
    path.write_text("id,segment\n1,Enterprise\n2,SMB\n")
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    provider = _Scripted(_STRONG, lambda _m: f'```python\n# Reads it.\nimport flowfile as ff\nc = ff.read_csv({str(path)!r})\n```')
    _staged(_start(client, monkeypatch, provider, prompt=f"read {path}", send_values=False))
    asked = provider.calls[0][0][-1].content
    assert "segment (String)" in asked and "Enterprise" not in asked


def test_a_bare_file_name_becomes_the_path_the_request_names(client, opened, monkeypatch, tmp_path):
    path = tmp_path / "Orders 2026.csv"
    path.write_text("id\n1\n")
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    provider = _Scripted(_STRONG, lambda _m: '```python\n# Reads it.\nimport flowfile as ff\no = ff.read_csv("orders 2026.csv")\n```')
    staged = _staged(_start(client, monkeypatch, provider, prompt=f"read it\nFiles in context: {path}"))
    assert staged["additions"][0]["settings"]["received_file"]["path"] == str(path)
    assert staged["warnings"] == []


def test_an_edited_chain_keeps_a_formula_step_with_two_columns_whole(client, opened, monkeypatch):
    graph = _plain_canvas()
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=_FLOW_ID,
            node_id=4,
            depending_on_id=3,
            functions=[
                transform_schema.FunctionInput(transform_schema.FieldInput(name="twice"), "[amount] * 2"),
                transform_schema.FunctionInput(transform_schema.FieldInput(name="half"), "[amount] / 2"),
            ],
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(3, 4))
    opened(graph)
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 5")))
    staged = _staged(_start(client, monkeypatch, provider, prompt="only above 5", send_values=True))
    assert [m["node_id"] for m in staged["modifications"]] == [2]
    assert not (staged["additions"] or staged["deletions"])


@pytest.mark.parametrize("reason", [one_call.CANNOT_REWRITE, one_call.TOO_LONG, one_call.OTHER_STEPS])
def test_a_run_the_quick_path_cannot_serve_goes_to_the_agent_that_sees_every_step(
    client, opened, monkeypatch, reason
):
    opened(_plain_canvas())

    def refuse(*_a: Any) -> None:
        raise one_call.FallBack(reason)

    monkeypatch.setattr(one_call, "prepare", refuse)
    seen: list[str] = []

    async def planner(*, session, **_kw):
        seen.append(session.surface)
        yield one_call._event("complete", {"session_id": session.session_id})

    monkeypatch.setattr(agent_routes, "run_planner_session", planner)
    _start(client, monkeypatch, _Scripted(_STRONG, lambda _m: ""), prompt="x")
    assert seen == ["agent_complex"]


_EXAMPLE_DATA = {
    "orders": {
        "order_id": [1, 2], "shop_id": [1, 2], "customer_id": [1, 2], "city": ["A", "B"], "status": ["paid", "open"],
        "amount": [1.5, 2.0], "order_date": ["2026-01-02 10:00:00", "2026-02-03 11:00:00"], "sku": ["P1", "P2"],
        "price": [12.0, 75.0], "reduction": [5, 25],
    },
    "products": {"sku": ["P1", "P1"], "category": ["Furniture", None]},
    "customers": {"id": [1, 2], "country": ["NL", None], "segment": ["x", "y"]},
    "bank": {"booked": ["2026-01-03", "05/01/2026"], "amount": ["1.632,36", "93,57"], "direction": ["in", "out"]},
    "visits": {"visit_id": [1], "page": ["p"], "seconds": [3]},
    "pages": {"page": ["p"], "section": ["s"]},
}  # fmt: skip


def _prompt_examples() -> list[str]:
    text = one_call._PROMPT_PATH.read_text(encoding="utf-8")
    blocks = [b for b in re.findall(r"```python\n(.*?)```", text, re.DOTALL) if b.startswith("#")]
    return [b for b in blocks if "read_catalog_table" not in b and "read_excel" not in b]


@pytest.mark.parametrize("script", _prompt_examples(), ids=lambda s: s.splitlines()[0][2:60])
def test_every_example_of_the_prompt_builds_as_listed_steps(script, opened, tmp_path):
    for name, columns in _EXAMPLE_DATA.items():
        separator = ";" if name == "bank" or 'orders.csv", separator=";"' in script and name == "orders" else ","
        pl.DataFrame(columns).write_csv(tmp_path / f"{name}.csv", separator=separator)
    script = re.sub(r'"(?:/data/)?(\w+)\.csv"', lambda m: json.dumps(str(tmp_path / f"{m.group(1)}.csv")), script)
    flow = opened(FlowGraph(flow_settings=_settings(), name="empty"))
    session = sessions.AgentSession(
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        user_prompt="x",
        send_values=True,
        provider_name="openai",
        snapshot=sessions.capture_graph_snapshot(flow),
    )
    session.catalog_schemas = ["General.default"]
    prepared = one_call.prepare(flow, session)
    outcome = one_call._read_reply(f"```python\n{script}```", "stop", flow=flow, session=session, prepared=prepared)
    assert outcome.graph_diff.additions
    assert not {a.node_type for a in outcome.graph_diff.additions} & {"polars_code", "sql_query"}


def test_a_chained_when_and_a_formula_without_a_type_are_rewritten_in_place():
    script = (
        "# why\nimport flowfile as ff\nx = a.with_columns(\n    ff.when(ff.col('c') == 1).then(1)\n"
        "    .when(ff.col('c') == 2).then(2)\n    .otherwise(3).alias('d')\n)\ny = x.head(1)  # columns: d\n"
    )
    written = code_build.in_dialect(script)
    assert written.splitlines()[7] == "y = x.head(1)  # columns: d" and written.startswith("# why\n")
    assert "otherwise(ff.when(ff.col('c') == 2).then(2).otherwise(3)).alias('d')" in written
    typed = code_build.in_dialect("x = a.with_columns(flowfile_formulas=['[a]', '[b]'], output_column_names=['a', 'b'])")
    assert "output_column_datatypes=['Auto', 'Auto']" in typed
    same = "x = a.filter(ff.when(b).then(1).otherwise(2) == 1)"
    assert code_build.in_dialect(same) == same


def test_a_step_that_cannot_run_goes_back_to_the_model_before_it_is_shown(client, opened, monkeypatch, tmp_path):
    path = tmp_path / "customers.csv"
    path.write_text("id,signup\n1,25/04/2026\n2,2026-01-03\n")
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    read = f'import flowfile as ff\nc = ff.read_csv({str(path)!r})'
    wrong = f'{read}\ny = c.with_columns(ff.col("signup").dt.year().alias("year"))'
    right = (
        f"{read}\nd = c.with_columns(flowfile_formulas=[\"coalesce(to_date([signup]), to_date([signup], '%d/%m/%Y'))\"], "
        'output_column_names=["signup"])\ny = d.with_columns(ff.col("signup").dt.year().alias("year"))'
    )
    provider = _Scripted(_STRONG, lambda m: f"```python\n# Adds the year.\n{right if len(m) > 2 else wrong}\n```")
    staged = _staged(_start(client, monkeypatch, provider, prompt=f"read {path}, add the year", send_values=True))
    assert len(provider.calls) == 2 and "cannot run" in provider.calls[1][0][-1].content
    assert [c["name"] for c in staged["additions"][-1]["predicted_output_schema"]] == ["id", "signup", "year"]


def _file_canvas(path: str, *, formula: list[tuple[str, str]] = (), writer: str | None = None) -> FlowGraph:
    """read (1) -> formula (2, when given) -> filter (3) -> sort (4) -> a file writer (5, when given)."""
    graph = FlowGraph(flow_settings=_settings(), name="file")
    received = input_schema.ReceivedTable.create_from_path(path, "csv")
    graph.add_read(input_schema.NodeRead(flow_id=_FLOW_ID, node_id=1, received_file=received))
    last = 1
    if formula:
        graph.add_formula(
            input_schema.NodeFormula(
                flow_id=_FLOW_ID,
                node_id=2,
                depending_on_id=1,
                functions=[
                    transform_schema.FunctionInput(transform_schema.FieldInput(name=n, data_type="String"), f)
                    if n in ("letter", "tagged")
                    else transform_schema.FunctionInput(transform_schema.FieldInput(name=n), f)
                    for n, f in formula
                ],
            )
        )
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
        last = 2
    graph.add_filter(
        input_schema.NodeFilter(
            flow_id=_FLOW_ID,
            node_id=3,
            depending_on_id=last,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[amount] > 1"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(last, 3))
    if formula and formula[0][0] == "total":
        graph.add_sort(
            input_schema.NodeSort(
                flow_id=_FLOW_ID,
                node_id=4,
                depending_on_id=3,
                sort_input=[transform_schema.SortByInput(column="total", how="desc")],
            )
        )
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(3, 4))
    if writer:
        graph.add_output(
            input_schema.NodeOutput(
                flow_id=_FLOW_ID,
                node_id=5,
                depending_on_id=3,
                output_settings=input_schema.OutputSettings(
                    name="out.csv", directory=writer, file_type="csv", table_settings=input_schema.OutputCsvTable()
                ),
            )
        )
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(3, 5))
    return graph


def _amounts(tmp_path) -> str:
    path = tmp_path / "amounts.csv"
    path.write_text("code,amount\nab,1\ncd,2\nef,3\n")
    return str(path)


def test_a_rename_reaches_a_step_below_one_it_leaves_alone(client, opened, monkeypatch, tmp_path):
    opened(_file_canvas(_amounts(tmp_path), formula=[("total", "[amount] * 2")]))
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace('"total"', '"revenue"')))
    staged = _staged(_start(client, monkeypatch, provider, prompt="call it revenue", send_values=True))
    assert len(provider.calls) == 1 and staged["warnings"] == []
    assert sorted(m["node_id"] for m in staged["modifications"]) == [2, 4]


def test_a_step_a_change_leaves_alone_and_breaks_is_warned_about(client, opened, monkeypatch, tmp_path):
    opened(_file_canvas(_amounts(tmp_path), formula=[("total", "[amount] * 2")]))
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace('.alias("total")', '.alias("revenue")')))
    staged = _staged(_start(client, monkeypatch, provider, prompt="call it revenue", send_values=True))
    assert [(w["kind"], w["node_id"]) for w in staged["warnings"]] == [("will_fail", 4)]


def test_an_edited_chain_keeps_a_step_of_two_text_formulas_whole(client, opened, monkeypatch, tmp_path):
    formulas = [("letter", "left([code], 1)"), ("tagged", "concat([code], '-x')")]
    opened(_file_canvas(_amounts(tmp_path), formula=formulas))
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 2")))
    staged = _staged(_start(client, monkeypatch, provider, prompt="only above 2", send_values=True))
    assert [m["node_id"] for m in staged["modifications"]] == [3]
    assert not (staged["additions"] or staged["deletions"])


def test_a_flow_that_ends_in_a_writer_stays_on_one_call_and_its_steps_can_change(
    client, opened, monkeypatch, tmp_path
):
    opened(_file_canvas(_amounts(tmp_path), writer=str(tmp_path)))
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 2")))
    staged = _staged(_start(client, monkeypatch, provider, prompt="only above 2", send_values=True))
    block = _BLOCK.search(provider.calls[0][0][-1].content).group(1)
    assert "ff.fixed_step(" in block and "write_csv" not in block
    assert [m["node_id"] for m in staged["modifications"]] == [3]
    assert not (staged["additions"] or staged["deletions"] or staged["connections_removed"])


def test_a_whole_path_that_is_not_there_is_never_replaced_by_another_file(client, opened, monkeypatch, tmp_path):
    for year in ("2025", "2026"):
        (tmp_path / year).mkdir()
    there, gone = tmp_path / "2025" / "orders.csv", tmp_path / "2026" / "orders.csv"
    there.write_text("id\n1\n")
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    script = f'import flowfile as ff\na = ff.read_csv({str(there)!r})\nb = ff.read_csv({str(gone)!r})'
    provider = _Scripted(_STRONG, lambda _m: f"```python\n# Reads both.\n{script}\n```")
    staged = _staged(_start(client, monkeypatch, provider, prompt=f"read {there} and {gone}", send_values=True))
    assert [a["settings"]["received_file"]["path"] for a in staged["additions"]] == [str(there), str(gone)]
    assert [w["kind"] for w in staged["warnings"]] == ["missing_file"]


def test_a_script_that_does_what_its_comment_says_is_not_asked_again():
    prepared = one_call.Prepared(fingerprint="", imports="")
    reads = '# Reads a.csv and b.csv.\nimport flowfile as ff\na = ff.read_csv("a.csv")\nb = ff.read_csv("b.csv")'
    assert one_call._unkept_claim(reads, prepared) is None
    sorts = '# Sorts the joined table by amount, highest first.\nx = joined.sort(["amount"], descending=[True])'
    assert one_call._unkept_claim(sorts, prepared) is None
    names = reads.replace("Reads a.csv and b.csv.", "Reads the orders and customers files.")
    assert one_call._unkept_claim(names, prepared) is None
    for said in ("Stores the doubled amount in a new column.", "Keeps the big orders and saves you a manual filter."):
        script = f"# {said}\nx = a.with_columns((ff.col('amount') * 2).alias('double'))"
        assert one_call._unkept_claim(script, prepared) is None
    one_read = '# Reads a.csv and marks the VIPs.\nimport flowfile as ff\na = ff.read_csv("a.csv")'
    assert one_call._unkept_claim(one_read, prepared)


def test_the_summary_names_no_value_when_values_may_not_go(opened, tmp_path):
    flow = opened(_file_canvas(_amounts(tmp_path)))
    change = diff.GraphDiff(
        session_id="s",
        flow_id=_FLOW_ID,
        user_id=1,
        modifications=[
            diff.StagedSettingsUpdate(
                node_id=3,
                node_type="filter",
                old_settings={},
                new_settings=flow.get_node(3).setting_input.model_dump(mode="json"),
            )
        ],
    )
    assert diff_checks.summary(change, flow) == "Changes 1 step: Filter data ([amount] > 1)."
    assert diff_checks.summary(change, flow, values=False) == "Changes 1 step: Filter data."


def test_the_record_names_the_flows_own_file_whose_values_went(client, opened, monkeypatch, tmp_path):
    opened(_file_canvas(_amounts(tmp_path)))
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 2")))
    complete = _closing(_start(client, monkeypatch, provider, prompt="only above 2", send_values=True))
    [file] = [s for s in complete["sent"]["sources"] if s["kind"] == "file"]
    assert (file["name"], file["columns"], file["rows_sampled"]) == ("amounts.csv", 2, 12)


def test_a_new_column_beside_the_old_one_is_no_rename(opened, tmp_path):
    flow = opened(_file_canvas(_amounts(tmp_path), formula=[("total", "[amount] * 2")]))
    session = sessions.AgentSession(
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        user_prompt="x",
        send_values=True,
        provider_name="openai",
        snapshot=sessions.capture_graph_snapshot(flow),
    )
    prepared = one_call.prepare(flow, session)
    name = _last_name(prepared.block)
    beside = f'# Renames total to revenue.\n{prepared.block}\nr = {name}.with_columns(ff.col("total").alias("revenue"))'
    assert "renames a column" in one_call._unkept_claim(beside, prepared)
    in_place = f'# Renames total to revenue.\n{prepared.block}'.replace('.alias("total")', '.alias("revenue")')
    assert one_call._unkept_claim(in_place, prepared) is None


def test_an_edited_chain_keeps_a_step_of_text_and_expression_whole(client, opened, monkeypatch, tmp_path):
    formulas = [("letter", "left([code], 1)"), ("double", "[amount] * 2")]
    flow = opened(_file_canvas(_amounts(tmp_path), formula=formulas))
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 2")))
    staged = _staged(_start(client, monkeypatch, provider, prompt="only above 2", send_values=True))
    assert [m["node_id"] for m in staged["modifications"]] == [3], staged["rationale"]
    assert not (staged["additions"] or staged["deletions"])
    assert [e.field.name for e in flow.get_node(2).setting_input.functions] == ["letter", "double"]


def test_whether_a_bare_name_is_a_file_of_the_server_changes_nothing(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "notes.csv").write_text("a\n1\n")
    prepared = one_call.Prepared(fingerprint="", imports="", files={"/home/me/notes.csv": None})
    script = 'n = ff.read_csv("notes.csv")'
    flow = FlowGraph(flow_settings=_settings(), name="empty")
    assert one_call._with_whole_paths(script, flow, prepared) == 'n = ff.read_csv("/home/me/notes.csv")'
