"""The staged agent with a strong model writes the whole flow in one call, and the notebook stages the difference."""

from __future__ import annotations

import ast
import itertools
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
from flowfile_core.ai.context import catalog_targets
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
        block = _BLOCK.search(messages[-1].content.rpartition(f"{one_call.REQUEST_HEADING}\n")[2])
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


def _is_one_call(messages: list[Any]) -> bool:
    """Whether a call's system message is the one-call path's, whichever of its sections it carries."""
    return messages[0].content.startswith(one_call.prompt_sections()[0][1])


def _uses_one_call(provider: _Scripted) -> bool:
    return any(_is_one_call(messages) for messages, _ in provider.calls)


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
    assert repair.rpartition("\n\n")[2].startswith("Your script failed") and one_call.CATALOG_READ_REASON in repair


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
    assert repair.rpartition("\n\n")[2].startswith("Your script failed")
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
    assert all(_is_one_call(messages) for messages, _ in provider.calls)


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
        if not _is_one_call(messages):
            return "Which step should I add?"
        if not asked_twice:
            return '```json\n{"needs_other_steps": "Puts two tables under each other.", "steps": ["union"]}\n```'
        return _unchanged(messages)

    provider = _Scripted(_STRONG, reply)
    closing = _closing(_start(client, monkeypatch, provider, send_values=True, skip_plan=True))

    asked = [messages for messages, _ in provider.calls if _is_one_call(messages)]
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
        if _is_one_call(messages):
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
        if not _is_one_call(messages):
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
        "order_id": [1, 2], "shop_id": [1, 2], "city": ["A", "B"], "status": ["paid", "open"], "amount": [1.5, 2.0],
        "order_date": ["2026-01-02 10:00:00", "2026-02-03 11:00:00"],
    },
    "rides": {
        "started": ["2024-03-01 06:12:00", "2025-08-30 21:40:00"], "station": ["ST-A", "ST-B"], "fare": [2.4, 18.0],
        "concession": [0, 20],
    },
    "stations": {"station": ["ST-A", "ST-A"], "district": ["Harbour", None]},
    "tickets": {"id": [1, 2], "team": ["Supp", None], "channel": ["x", "y"]},
    "bills": {
        "sent": ["2025-11-28", "25/11/2025"], "billed": ["2.480,00", "316,75"], "document": ["invoice", "credit note"],
    },
    "visits": {"visit_id": [1], "page": ["p"], "seconds": [3]},
    "pages": {"page": ["p"], "section": ["s"]},
}  # fmt: skip
_SEMICOLON_FILES = {"rides", "bills"}


def _prompt_examples() -> list[str]:
    text = one_call._PROMPT_PATH.read_text(encoding="utf-8")
    blocks = [b for b in re.findall(r"```python\n(.*?)```", text, re.DOTALL) if b.startswith("#")]
    return [b for b in blocks if "read_catalog_table" not in b and "read_excel" not in b]


@pytest.mark.parametrize("script", _prompt_examples(), ids=lambda s: s.splitlines()[0][2:60])
def test_every_example_of_the_prompt_builds_as_listed_steps(script, opened, tmp_path):
    for name, columns in _EXAMPLE_DATA.items():
        separator = ";" if name in _SEMICOLON_FILES else ","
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


def test_the_examples_read_the_files_the_test_writes_for_them():
    read = {name for script in _prompt_examples() for name in re.findall(r'"(?:/data/)?(\w+)\.csv"', script)}
    assert read == set(_EXAMPLE_DATA)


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


@pytest.mark.parametrize(
    ("rule", "said"),
    [
        ({}, "Removes 1 step: Sort data (Sort by amount desc)."),
        ({"send_values": False}, "Removes 1 step: Sort data."),
        ({"kept_columns": ["amount"]}, "Removes 1 step: Sort data."),
    ],
)
def test_a_one_call_change_quotes_settings_only_while_values_may_go_and_nothing_is_kept_back(opened, rule, said):
    """The rationale goes back to a model as chat history, so the rule is asked again when the change is closed."""
    flow = opened(_plain_canvas())
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=1,
        user_prompt="drop the sort",
        provider_name="openai",
        snapshot=sessions.GraphSnapshot(flow_id=_FLOW_ID, node_ids=(1, 2, 3)),
        send_values=True,
    )
    prepared = one_call.prepare(flow, session)
    for name, value in rule.items():
        setattr(session, name, value)
    script = next(iter(prepared.cells)).code.replace('.sort(["amount"], descending=[True])', "")
    reply = f"```python\n# Leaves out the sort.\n# removes: ordered_3\nimport flowfile as ff\n{script}\n```"

    change = one_call._read_reply(reply, "stop", flow=flow, session=session, prepared=prepared).graph_diff

    assert change.summary == said and change.model_note == "Leaves out the sort."
    assert change.rationale == f"{said}\nThe model's note: Leaves out the sort."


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


def _prepared(flow: FlowGraph, prompt: str = "x", **given: Any) -> one_call.Prepared:
    session = sessions.AgentSession(
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        user_prompt=prompt,
        provider_name="openai",
        snapshot=sessions.capture_graph_snapshot(flow),
        **{"send_values": True, **given},
    )
    return one_call.prepare(flow, session)


def _reads(*paths: str) -> FlowGraph:
    graph = FlowGraph(flow_settings=_settings(), name="reads")
    for node_id, path in enumerate(paths, 1):
        received = input_schema.ReceivedTable.create_from_path(path, "csv")
        graph.add_read(input_schema.NodeRead(flow_id=_FLOW_ID, node_id=node_id, received_file=received))
    return graph


def test_the_sections_of_the_prompt_are_those_the_code_chooses_from():
    marks = {when for when, _ in one_call.prompt_sections()}
    every = one_call.applying(None)
    whole = one_call.Prepared(
        fingerprint="",
        imports="",
        block="x",
        menu="(String)",
        fixed={"x": "x"},
        facts="x",
        values_shown=True,
        schemas=["General.default"],
        provenance={"a": [("read", 1), ("catalog_writer", 2)]},
    )
    assert every == marks == one_call.applying(whole) | {"save"}
    assert "<!--" not in one_call.system_prompt()
    assert _marks(one_call.system_prompt()) == marks
    first, second = one_call.system_prompt(whole), one_call.of_the_message(whole)
    assert _marks(first) | _marks(second) == marks - {"save"} and _marks(second) == {"menu", "facts", "values"}
    assert not _marks(first) & _marks(second) and second.startswith(f"{one_call.MORE_HEADING}\nThese apply because")
    assert "\n\nIt is read from the sources themselves" in second and "\n- Leave the section out" in second
    assert not one_call._OF_THE_DATA - marks and one_call._unsent_rules(whole) == ""


def _marks(text: str) -> set[str]:
    """The conditions of the prompt whose parts ``text`` holds."""
    return {when for when, part in one_call.prompt_sections() if part.strip("\n") in text}


def test_no_section_of_the_prompt_is_empty():
    """A marker with no text under it is a condition that decides nothing."""
    assert all(part.strip() for _, part in one_call.prompt_sections())


_OF_AN_EMPTY_CANVAS = {"dates", "look_up", "typed_text"}
"""What an empty canvas gets beside the general rules: what it will read cannot be told, since its request may name a
file without the whole path, type its tables or name a kind of file that is not read."""


def test_an_empty_canvas_gets_no_rules_for_a_flow_and_keeps_the_general_ones(opened):
    prepared = _prepared(opened(FlowGraph(flow_settings=_settings(), name="empty")))
    assert one_call.applying(prepared) == {"always", *_OF_AN_EMPTY_CANVAS}
    assert one_call.of_the_message(prepared) == ""
    text = one_call.system_prompt(prepared)
    for general in (
        "in the language the request is written in",
        "To count the rows of a step",
        "skips missing values",
        "gives 0 for the group where it is missing",
        "A join does not keep the order of the rows",
        "gives 1 to 12, the same in every year",
        'write_mode="error"',
        "`<name>` is the last step that holds what was asked",
        '"steps": ["union"]',
        "does not say how a rate is written",
        'priced.join(stations, left_on="station", right_on="station", how="left")',
        "coalesce(to_date([sent]), to_date([sent], '%d/%m/%Y'))",
    ):
        assert general in text, general
    for of_a_flow in ("`# removes: name`", "ff.fixed_step(", "**Undo** in the toolbar"):
        assert of_a_flow not in text, of_a_flow
    for of_shown_data in ("It is read from the sources themselves", "Read a rate's values here", "put the spellings"):
        assert of_shown_data not in text, of_shown_data


def test_no_language_and_none_of_three_removed_sentences_is_named():
    text = one_call.system_prompt()
    for gone in ("Dutch", "catalogus", "a period without rows", "$1,200.50", "The first and the last of two words"):
        assert gone not in text, gone
    assert "- .rename(" in text


@pytest.mark.parametrize(
    ("columns", "applies"),
    [
        ({"id": [1, 2], "amount": [1.5, 2.5]}, set()),
        ({"id": [1, 2], "city": ["Utrecht", "Delft"]}, {"spelling"}),
        ({"id": [1, 2], "item": ["K1", "K2"]}, {"spelling", "dates"}),
        ({"id": [1, 2], "paid": ["$1,200", "$3"]}, {"spelling", "dates", "typed_text"}),
        ({"id": [1, 2], "price": ["12 EUR", "7 EUR"]}, {"spelling", "dates", "typed_text"}),
        ({"id": [1, 2], "seen": ["3 Jan 2026", "4 Jan 2026"]}, {"spelling", "dates", "typed_text"}),
        ({"id": [1, 2], "seen": ["Jan 3, 2026", "Feb 4, 2026"]}, {"spelling", "dates", "typed_text"}),
        ({"id": [1, 2], "seen": ["March 2026", "April 2026"]}, {"spelling", "dates", "typed_text"}),
        ({"id": [1, 2], "price": ["EUR 12", "USD 1200"]}, {"spelling", "dates", "typed_text"}),
        ({"id": [1, 2], "price": ["kr 100", "kr 7"]}, {"spelling", "dates", "typed_text"}),
        ({"id": [1, 2], "room": ["ST-12", "A4"]}, {"spelling", "dates"}),
        ({"id": [1, 2], "gone": [None, None], "city": ["a", "b"]}, {"spelling", "dates", "typed_text"}),
    ],
)
def test_the_examples_follow_what_the_sources_hold(opened, tmp_path, columns, applies):
    path = tmp_path / "one.csv"
    pl.DataFrame(columns).write_csv(path)
    prepared = _prepared(opened(_reads(str(path))))
    assert one_call.applying(prepared) == {"always", "canvas", "facts", "values", *applies}
    assert _marks(one_call.system_prompt(prepared)) == one_call.applying(prepared)
    assert one_call.of_the_message(prepared) == ""

    both = _prepared(opened(_reads(str(path), str(path))))
    assert one_call.applying(both) == {"always", "canvas", "facts", "values", "look_up", *applies}
    assert "look_up" in _marks(one_call.system_prompt(both)) and one_call.of_the_message(both) == ""


def test_a_date_column_brings_what_a_month_number_is_and_no_example_on_text(opened, tmp_path):
    import datetime

    path = tmp_path / "days.parquet"
    days = [datetime.date(2025, 1, 2), datetime.date(2026, 1, 3)]
    pl.DataFrame({"day": days, "amount": [1.5, 2.5]}).write_parquet(path)
    graph = FlowGraph(flow_settings=_settings(), name="days")
    received = input_schema.ReceivedTable.create_from_path(str(path), "parquet")
    graph.add_read(input_schema.NodeRead(flow_id=_FLOW_ID, node_id=1, received_file=received))
    prepared = _prepared(opened(graph))
    assert one_call.applying(prepared) == {"always", "canvas", "facts", "values", "dates"}
    text = one_call.system_prompt(prepared)
    assert "gives 1 to 12, the same in every year" in text
    assert not _EXAMPLES & _marks(text)


def test_how_to_read_the_data_goes_only_with_the_data(opened, tmp_path):
    path = tmp_path / "one.csv"
    pl.DataFrame({"id": [1, 2], "amount": [1.5, 2.5]}).write_csv(path)
    flow = opened(_reads(str(path)))
    told = _prepared(flow)
    assert told.facts and "facts" in one_call.applying(told)
    for said in ("It is read from the sources themselves", "the key of a join repeats", "Read a rate's values here"):
        assert said in one_call.system_prompt(told), said
    assert "**Undo** in the toolbar" in one_call.system_prompt(told)
    with pytest.MonkeyPatch.context() as patched:
        patched.setattr(one_call.source_facts, "facts_of", lambda *_a, **_kw: {})
        untold = _prepared(flow)
    assert not untold.facts and "facts" not in one_call.applying(untold)
    assert "It is read from the sources themselves" not in one_call.system_prompt(untold)
    assert "Leave the section out of your reply." not in one_call.system_prompt(untold)


_EXAMPLES = {"look_up", "spelling", "typed_text"}
_MAY_NEED = _EXAMPLES | {"dates"}


def test_a_source_that_is_not_told_of_sends_the_examples_it_may_need(opened, tmp_path, monkeypatch):
    path = tmp_path / "one.csv"
    pl.DataFrame({"id": [1, 2]}).write_csv(path)
    flow = opened(_reads(str(path)))
    assert not _MAY_NEED & one_call.applying(_prepared(flow))
    monkeypatch.setattr(one_call.source_facts, "facts_of", lambda *_a, **_kw: {})
    assert _MAY_NEED <= one_call.applying(_prepared(flow))
    monkeypatch.undo()
    monkeypatch.setattr(one_call.source_facts, "MAX_COLUMNS", 1)
    assert _MAY_NEED <= one_call.applying(_prepared(flow))


def test_a_named_file_that_cannot_be_read_sends_the_examples_it_may_need(opened, tmp_path):
    path = tmp_path / "one.csv"
    pl.DataFrame({"id": [1, 2]}).write_csv(path)
    prepared = _prepared(opened(_reads(str(path))), f"join {tmp_path / 'gone.csv'} to it")
    assert not prepared.files
    assert _MAY_NEED <= one_call.applying(prepared)


def test_a_writer_at_the_end_hides_no_data_and_a_code_step_does(opened, tmp_path):
    path = tmp_path / "amounts.csv"
    pl.DataFrame({"id": [1, 2], "amount": [1.5, 2.5]}).write_csv(path)
    written = _prepared(opened(_file_canvas(str(path), writer=str(tmp_path))))
    assert written.fixed and not written.hidden and written.all_told
    assert one_call.applying(written) == {"always", "canvas", "steps", "fixed", "facts", "values"}

    coded = _prepared(opened(_with_code_step()))
    assert coded.fixed and coded.hidden and not coded.all_told
    assert _MAY_NEED <= one_call.applying(coded)


def test_every_choice_of_sections_reads_as_one_document(monkeypatch):
    marks = sorted({when for when, _ in one_call.prompt_sections()} - {"always"})
    monkeypatch.setattr(one_call, "other_steps", lambda: "`union`.")
    monkeypatch.setattr(one_call, "available_calls", lambda _saves=True: "calls")
    for size in range(len(marks) + 1):
        for some in itertools.combinations(marks, size):
            if ("fixed" in some and "canvas" not in some) or ("values" in some and "facts" not in some):
                continue
            monkeypatch.setattr(one_call, "applying", lambda _p, some=some: {"always", *some})
            text = one_call.system_prompt()
            assert text.count("```") % 2 == 0, some
            assert not re.search(r"[^\n]\n(?:## (?!Current|Request|What|Catalog)|User:)", text), some
            assert not re.search(r"\n\n\n", text), some


def test_the_sections_do_not_tell_of_values_that_may_not_go(opened, tmp_path):
    chosen = []
    for name, held in (("plain", "Utrecht"), ("dated", "2026-01-02")):
        path = tmp_path / f"{name}.csv"
        path.write_text(f"id,seen\n1,x{held}\n")
        flow = opened(FlowGraph(flow_settings=_settings(), name="empty"))
        prepared = _prepared(flow, f"read {path}", send_values=False)
        chosen.append(one_call.applying(prepared))
        assert "Leave the section out of your reply." in one_call.of_the_message(prepared)
        sent = one_call.system_prompt(prepared) + one_call.of_the_message(prepared)
        assert "Trust it over the name of a column" not in sent and "Read a rate's values here" not in sent
    assert chosen[0] == chosen[1] == {"always", "facts", *_MAY_NEED}


def test_an_empty_canvas_gets_one_system_message_whatever_its_request_names(opened, tmp_path):
    numbers, texts = tmp_path / "one.csv", tmp_path / "two.csv"
    pl.DataFrame({"id": [1, 2], "paid": [1.5, 2.5]}).write_csv(numbers)
    pl.DataFrame({"id": [1, 2], "seen": ["25/11/2025", "2025-11-28"]}).write_csv(texts)
    flow = opened(FlowGraph(flow_settings=_settings(), name="empty"))
    typed = _prepared(flow, "make a table of two depots: Gouda 4, Venlo 7")
    assert not typed.facts and one_call.applying(typed) == {"always", *_OF_AN_EMPTY_CANVAS}
    bare = _prepared(flow, "read one.csv and orders.xlsx and add the city to each order")
    assert not bare.facts and one_call.applying(bare) == {"always", *_MAY_NEED}
    named = _prepared(flow, f"read {numbers} and total paid")
    assert named.facts and one_call.applying(named) == {"always", "facts", "values", *_OF_AN_EMPTY_CANVAS}
    dated = _prepared(flow, f"read {texts} and count per month")
    assert one_call.applying(dated) == {"always", "facts", "values", *_MAY_NEED}
    gone = _prepared(flow, f"read {tmp_path / 'gone.csv'} and total paid")
    assert not gone.facts and one_call.applying(gone) == {"always", *_MAY_NEED}

    asked = (typed, bare, named, dated, gone)
    assert len({one_call.system_prompt(prepared) for prepared in asked}) == 1
    assert _marks(one_call.system_prompt(typed)) == {"always", *_OF_AN_EMPTY_CANVAS}
    brought = [_marks(one_call.of_the_message(prepared)) for prepared in asked]
    assert brought == [set(), {"spelling"}, {"facts", "values"}, {"facts", "values", "spelling"}, {"spelling"}]


def _offered(flow: FlowGraph, prompt: str = "x") -> one_call.Prepared:
    table = {"id": 5, "name": "supplier", "schema": "Samples.tpch", "columns": [("s_key", "Int64"), ("s_day", "Date")]}
    return _prepared(flow, prompt, catalog_offered=[table])


def test_what_only_the_message_brings_leaves_the_system_message_as_the_flow_makes_it(opened, tmp_path):
    numbers, looked_up = tmp_path / "one.csv", tmp_path / "two.csv"
    pl.DataFrame({"id": [1, 2], "paid": [1.5, 2.5]}).write_csv(numbers)
    pl.DataFrame({"id": [1, 2], "city": ["Utrecht", "Delft"]}).write_csv(looked_up)
    flow = opened(_reads(str(numbers)))
    plain = _prepared(flow, "total paid")
    of_the_flow = {"always", "canvas", "facts", "values"}
    assert one_call.applying(plain) == of_the_flow and one_call.of_the_message(plain) == ""

    named = _prepared(flow, f"add the city from {looked_up}")
    assert one_call.applying(named) == {*of_the_flow, "look_up", "spelling"}
    gone = _prepared(flow, f"add the city from {tmp_path / 'gone.csv'}")
    assert one_call.applying(gone) == {*of_the_flow, *_MAY_NEED}
    listed = _offered(flow, "join with supplier")
    assert listed.menu and one_call.applying(listed) == {*of_the_flow, "menu", "look_up", "dates"}

    asked = ((named, {"look_up", "spelling"}), (gone, _MAY_NEED), (listed, {"menu", "look_up", "dates"}))
    for prepared, brought in asked:
        assert one_call.system_prompt(prepared) == one_call.system_prompt(plain)
        more = one_call.of_the_message(prepared)
        assert _marks(more) == brought and more.startswith(f"{one_call.MORE_HEADING}\nThese apply because of a file")
        assert "is an example of another flow with its reply, not this request." in more.splitlines()[1]
        assert more.count("```") % 2 == 0 and "\n\n\n" not in more and "<!--" not in more
    assert "`## Catalog tables you may read` section" in one_call.of_the_message(listed)
    assert "`## Catalog tables you may read` section" not in one_call.system_prompt(listed)

    both = _prepared(opened(_reads(str(numbers), str(looked_up))), f"add the city from {looked_up}")
    assert {"look_up", "spelling"} <= _marks(one_call.system_prompt(both)) and one_call.of_the_message(both) == ""


@pytest.mark.parametrize(
    ("formula", "made"),
    [
        ([], False),
        ([("total", "[amount] * 2")], False),
        ([("letter", "left([code], 1)")], True),
        ([("code", "concat([code], '-', to_string([amount]))")], True),
    ],
)
def test_text_a_step_makes_sends_what_is_about_text(opened, tmp_path, formula, made):
    prepared = _prepared(opened(_file_canvas(_amounts(tmp_path), formula=formula)))
    about_text = {"dates", "typed_text"}
    assert prepared.made_text is made and prepared.all_told
    assert one_call.applying(prepared) == {"always", "canvas", "steps", "facts", "values", "spelling"} | (
        about_text if made else set()
    )
    assert ("coalesce(to_date([sent])" in one_call.system_prompt(prepared)) is made
    assert one_call.of_the_message(prepared) == ""


@pytest.mark.parametrize(("new_name", "cast", "made"), [("id", True, True), ("team", True, True), ("id", False, False)])
def test_a_number_cast_to_text_counts_as_made_also_under_a_name_a_source_holds_as_text(
    opened, tmp_path, new_name, cast, made
):
    left, right = tmp_path / "a.csv", tmp_path / "b.csv"
    left.write_text("id,team\nab,x\ncd,y\n")
    right.write_text("id,team\n20260103,x\n20260104,y\n")
    flow = _reads(str(left), str(right))
    kept = transform_schema.SelectInput(old_name="team", new_name="team", keep=new_name != "team")
    typed = {"data_type": "String", "data_type_change": True} if cast else {}
    number = transform_schema.SelectInput(old_name="id", new_name=new_name, **typed)
    flow.add_select(input_schema.NodeSelect(flow_id=_FLOW_ID, node_id=3, depending_on_id=2, select_input=[kept, number]))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3))
    prepared = _prepared(opened(flow))
    assert prepared.all_told and prepared.made_text is made
    assert ({"dates", "typed_text"} <= one_call.applying(prepared)) is made


def test_a_step_whose_columns_are_not_known_sends_what_is_about_text(opened, tmp_path, monkeypatch):
    from flowfile_core.notebook import push

    flow = opened(_file_canvas(_amounts(tmp_path)))
    assert not {"dates", "typed_text"} & one_call.applying(_prepared(flow))
    known = push.node_schemas
    monkeypatch.setattr(push, "node_schemas", lambda node: {} if node.node_type == "filter" else known(node))
    unknown = _prepared(flow)
    assert unknown.made_text and {"dates", "spelling", "typed_text"} <= one_call.applying(unknown)


def test_two_requests_on_one_flow_share_one_system_message(client, opened, monkeypatch, tmp_path):
    opened(_file_canvas(_amounts(tmp_path)))
    looked_up = tmp_path / "names.csv"
    looked_up.write_text("code,name\nab,Utrecht\ncd,Delft\n")
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 2")))
    prompts = ("only above 2", "zet dit in de catalogus en tel de rijen per maand", f"add the name from {looked_up}")
    for prompt in prompts:
        _staged(_start(client, monkeypatch, provider, prompt=prompt, send_values=True))
    first, second, third = (messages for messages, _ in provider.calls)
    assert first[0].content == second[0].content == third[0].content
    assert [m.role for m in first] == [m.role for m in third] == ["system", "user"]
    assert "look_up" not in _marks(first[0].content) and one_call.MORE_HEADING not in first[1].content
    more, asked = third[1].content.split(f"\n\n{one_call.REQUEST_HEADING}\n")
    assert asked.startswith("## Current flow\n") and "name (String)" in asked and catalog_targets.HEADING in asked
    assert _marks(more) == {"look_up"} and more.startswith(f"{one_call.MORE_HEADING}\n") and not _marks(asked)
    assert more.endswith("```") and f"under `{one_call.REQUEST_HEADING}`." in more.splitlines()[1]
    assert prompts[2] in asked and one_call.REQUEST_HEADING not in first[1].content + first[0].content
    assert "drop the column selection" in first[0].content and "`ff.fixed_step" not in first[0].content
    assert catalog_targets.HEADING in first[1].content and catalog_targets.NO_SCHEMA_HEADING not in first[1].content
    assert f"- .{one_call.SAVE_CALL}\n" in first[0].content


@pytest.mark.parametrize(
    ("asked", "told"),
    [
        ("add the fee from trips.csv", False),
        ("add the fee from my trips.csv", False),
        ("add the fee from data/trips.csv", False),
        ("add the fee from {folder}/trips.xlsx", False),
        ("add the fee from {folder}/two words/my trips.XLSX", False),
        ("add the fee from trips.jsonl", False),
        ("add the fee from https://example.com/amounts.csv", False),
        ("add the fee from {folder}/other/amounts.csv", False),
        ("add the fee from old_amounts.csv", False),
        ("add the fee from amounts.csv.gz", False),
        ("only the rows of amounts.csv above 2", True),
        ("only the rows of (Amounts.csv). And above 2", True),
        ("only the rows of {folder}/amounts.csv above 2", True),
        ("only the rows above 2, to save as .csv later", True),
        ("only the rows above 2", True),
    ],
)
def test_a_file_the_facts_do_not_tell_of_sends_what_it_may_need_and_leaves_the_system_message(
    opened, tmp_path, asked, told
):
    flow = opened(_file_canvas(_numbers(tmp_path)))
    plain = _prepared(flow, "only the rows above 2")
    prepared = _prepared(flow, asked.format(folder=tmp_path))
    assert prepared.all_told is told and prepared.own_told
    assert one_call.system_prompt(prepared) == one_call.system_prompt(plain)
    if told:
        assert not (one_call._OF_THE_DATA - {"look_up"}) & one_call.applying(prepared)
    else:
        assert _marks(one_call.of_the_message(prepared)) == _MAY_NEED


def _numbers(tmp_path) -> str:
    path = tmp_path / "amounts.csv"
    path.write_text("id,amount\n1,1\n2,2\n3,3\n")
    return str(path)


def test_a_file_named_earlier_in_the_chat_does_not_count_as_named_now(opened, tmp_path):
    from flowfile_core.ai.memory import ChatTurn, agent_prompt

    flow = opened(_file_canvas(_numbers(tmp_path)))
    prompt = agent_prompt("only the rows above 2", [ChatTurn(role="user", content="join trips.xlsx")])
    assert "trips.xlsx" in prompt and _prepared(flow, prompt).all_told


def test_the_kinds_of_file_counted_are_those_the_app_reads():
    from flowfile_core.ai.context import source_facts
    from flowfile_core.routes.file_manager import ALLOWED_EXTENSIONS

    for ending in (*ALLOWED_EXTENSIONS, "xlsm", *(e[1:] for e in source_facts._FILE_TYPES)):
        assert source_facts.names_a_file(f"read orders.{ending} now"), ending
    for no_file in ("save it as .csv", "read orders.docx", "read orders.csvx", "use json", "folder/.csv", ".csv", ""):
        assert not source_facts.names_a_file(no_file), no_file


def test_a_refused_script_brings_the_parts_that_were_not_sent_once_and_before_what_failed(
    client, opened, monkeypatch, tmp_path
):
    opened(_file_canvas(_numbers(tmp_path)))

    def reply(messages: list[Any]) -> str:
        block = _BLOCK.search(messages[1].content).group(1)
        return f"```python\n# Adds the fee.\n{block}\nprint({_last_name(block)})\n```"

    provider = _Scripted(_STRONG, reply)
    prompt = "add the fee of each id: 1 costs 4, 2 costs 7"
    _start(client, monkeypatch, provider, prompt=prompt, send_values=True, skip_plan=True)
    first, second = (messages for messages, _ in provider.calls[:2])
    assert not _marks(first[0].content + first[1].content) & _MAY_NEED
    assert second[0].content == first[0].content and second[1].content == first[1].content
    brought, failed = second[-1].content.split("\n\nYour script failed")
    assert _marks(brought) == _MAY_NEED and brought.startswith(f"{one_call.UNSENT_HEADING}\n")
    assert "is an example of another flow with its reply, not this request." in brought.splitlines()[1]
    assert failed.endswith(one_call.CANNOT_FIX) and not _marks(failed)


def test_a_refused_script_brings_only_what_the_first_call_left_out(opened, tmp_path):
    texts = tmp_path / "two.csv"
    pl.DataFrame({"id": [1, 2], "city": ["Utrecht", "Delft"]}).write_csv(texts)
    some = _prepared(opened(_reads(str(texts))))
    assert _marks(one_call._unsent_rules(some)) == _MAY_NEED - {"spelling"}
    every = _prepared(opened(_reads(str(texts))), "join trips.xlsx")
    assert one_call._unsent_rules(every) == ""


def test_the_calls_listed_are_the_ones_this_path_takes():
    simple = code_build.render_dialect_block().splitlines()
    saving, reading = (one_call.available_calls(saves).splitlines() for saves in (True, False))
    assert "ff.len" in simple[0] and "ff.len" not in saving[0] and "ff.when" in saving[0]
    formula, save = f"- .{one_call.FORMULA_CALL}", f"- .{one_call.SAVE_CALL}"
    assert saving[saving.index('- .with_columns(<expr>.alias("name"), ...)') + 1] == formula
    assert save in saving and save not in reading and formula in reading
    assert saving[saving.index(save) + 1].startswith("Expression methods")
    assert reading[-1] == simple[-1] == code_build.REFUSED_CALLS_LINE
    assert saving[-1] == (
        "Nothing else exists. ff.concat, collect(), every other write_* and sink_*, polars_code, sql and database or "
        "cloud readers are refused."
    )
    assert set(simple) - {simple[0]} <= set(reading)

    writes = one_call.Prepared(fingerprint="", imports="", schemas=["General.default"])
    assert one_call.system_prompt(writes).endswith(f"{one_call.available_calls(True)}\n")
    assert one_call.system_prompt(one_call.Prepared(fingerprint="", imports="")).endswith(f"{chr(10).join(reading)}\n")


def test_a_person_with_no_schema_to_write_to_is_told_under_a_heading_of_its_own(client, opened, monkeypatch):
    from flowfile_core.catalog import table_sources

    monkeypatch.setattr(table_sources, "local_catalog_offered", lambda *_a: False)
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 2")))
    _start(client, monkeypatch, provider, send_values=True)
    system, asked = (message.content for message in provider.calls[0][0])
    assert asked.endswith(f"\n{catalog_targets.NO_SCHEMA_HEADING}\n{catalog_targets.KEPT_ON_A_HUB}")
    assert catalog_targets.HEADING not in asked and catalog_targets.NO_SCHEMA_HEADING != catalog_targets.HEADING
    assert "When the message has no such section, send the `answer` block and say why: the message tells it" in system
    assert one_call.SAVE_CALL not in system.split("## Available calls")[1]


_SAVE_HEADING = "## When the request asks to save the result in the catalog"


@pytest.mark.parametrize(
    ("line", "sent"),
    [
        ('saved = {name}.write_catalog_table("x", namespace_full_name="No.where")', True),
        ('saved = {name}.write_parquet("x.parquet")', False),
        ("print({name})", False),
    ],
)
def test_a_refused_save_brings_the_whole_section_on_saving(client, opened, monkeypatch, line, sent):
    opened(_plain_canvas())

    def reply(messages: list[Any]) -> str:
        block = _BLOCK.search(messages[1].content).group(1)
        return f"```python\n# Saves it.\n{block}\n{line.format(name=_last_name(block))}\n```"

    provider = _Scripted(_STRONG, reply)
    _start(client, monkeypatch, provider, send_values=True, skip_plan=True)
    first, second = (messages for messages, _ in provider.calls[:2])
    assert _SAVE_HEADING not in first[0].content and "Saving a result in the catalog" in first[0].content
    assert second[0].content == first[0].content
    assert (_SAVE_HEADING in second[-1].content) is sent
    assert ("Finance.reports" in second[-1].content) is sent
    assert one_call.CANNOT_FIX in second[-1].content and second[-1].content.count("Keep the same steps.") == 1
    assert "Output only one" not in second[-1].content
    assert second[-1].content.startswith("Your script failed")


def test_a_flow_that_saves_a_table_gets_the_whole_section_on_saving_only_after_a_refused_save():
    prepared = one_call.Prepared(fingerprint="", imports="", provenance={"a": [("catalog_writer", 1)]})
    assert "save" not in one_call.applying(prepared)
    system = one_call.system_prompt(prepared)
    assert _SAVE_HEADING not in system and "## Saving a result in the catalog" in system
    assert _SAVE_HEADING in one_call._save_rules('saved = a.write_catalog_table("x")')
    assert one_call._save_rules('saved = a.write_csv("x.csv")') == ""


@pytest.fixture
def custom() -> Iterator[str]:
    from flowfile_core.configs import node_store
    from flowfile_core.flowfile.node_designer.custom_node import CustomNodeBase

    class QuickShout(CustomNodeBase):
        node_name: str = "Quick Shout"

        def process(self, *inputs):
            return inputs[0]

    node_type = QuickShout().item
    node_store.add_to_custom_node_store(QuickShout)
    try:
        yield node_type
    finally:
        node_store.remove_from_custom_node_store(node_type)


def test_the_steps_without_a_call_are_listed_and_a_reply_may_name_them(custom):
    from flowfile_core.ai.tools.meta_ops import PICKABLE_NODE_TYPES

    listed = one_call.other_steps()
    offered = {t for t in PICKABLE_NODE_TYPES if t not in ("user_defined", "external_source")}
    assert one_call._HAS_A_CALL <= offered and one_call._STEP_WORDS.keys() <= offered - one_call._HAS_A_CALL
    named = set(re.findall(r"`(\w+)`", listed))
    assert named == offered - one_call._HAS_A_CALL | {custom} | (named & one_call._custom_nodes().keys())
    assert f"`{custom}` (Quick Shout)" in listed and f"`{custom}` (Quick Shout)" in one_call.system_prompt()

    def steps(given: Any) -> tuple[str, ...]:
        return one_call._steps_named(json.dumps({"needs_other_steps": "x", "steps": given}))

    assert steps(["union", "Union data", "quick shout", "`Fuzzy_Match`"]) == ("union", custom, "fuzzy_match")
    assert steps("window_functions") == ("window_functions",)
    assert steps(["teleport", 3, None, "output", "python_script"]) == () == steps(None) == steps({"a": 1})


def test_no_more_than_so_many_custom_nodes_are_listed(monkeypatch):
    many = {f"n{i}": "t" for i in range(one_call.CUSTOM_NODES_LISTED + 2)}
    monkeypatch.setattr(one_call, "_custom_nodes", lambda: many)
    assert one_call.other_steps().count("(t)") == one_call.CUSTOM_NODES_LISTED
    assert "and 2 more" in one_call.other_steps()


def test_every_call_of_the_script_makes_a_step_that_is_not_listed_as_missing():
    makes = {
        "filter": "filter", "select": "select", "rename": "select", "drop": "select", "with_columns": "formula",
        "group_by": "group_by", "sort": "sort", "unique": "unique", "head": "sample", "sample": "sample",
        "join": "join", "pivot": "pivot", "unpivot": "unpivot", "text_to_rows": "text_to_rows",
        "with_row_index": "record_id", "data_cleansing": "data_cleansing",
    }  # fmt: skip
    readers = {"read", "manual_input", "catalog_reader", "catalog_writer"}
    assert makes.keys() == code_build._FRAME_SIGNATURES.keys()
    assert {*makes.values(), *readers} == one_call._HAS_A_CALL


def test_a_reply_that_needs_other_steps_hands_their_names_on_and_a_failed_repair_none(client, opened, monkeypatch):
    raised: list[one_call.FallBack] = []
    kept = one_call.FallBack.__init__

    def noted(self, *args: Any, **kwargs: Any) -> None:
        kept(self, *args, **kwargs)
        raised.append(self)

    monkeypatch.setattr(one_call.FallBack, "__init__", noted)
    for content in (
        '```json\n{"needs_other_steps": "Stacks them.", "steps": ["union", "teleport"]}\n```',
        "```python\n# Prints.\nimport flowfile as ff\nprint(1)\n```",
    ):
        opened(_plain_canvas())
        reply = lambda m, content=content: content if _is_one_call(m) else "Which?"  # noqa: E731
        _start(client, monkeypatch, _Scripted(_STRONG, reply), send_values=True, skip_plan=True)
    assert [(f.reason, f.steps) for f in raised] == [(one_call.OTHER_STEPS, ("union",)), (one_call.DID_NOT_BUILD, ())]


def test_a_hand_over_takes_what_was_read_of_the_sources_named_by_their_step(client, opened, monkeypatch, tmp_path):
    raised: list[one_call.FallBack] = []
    kept = one_call.FallBack.__init__

    def noted(self, *args: Any, **kwargs: Any) -> None:
        kept(self, *args, **kwargs)
        raised.append(self)

    monkeypatch.setattr(one_call.FallBack, "__init__", noted)
    opened(_file_canvas(_amounts(tmp_path)))
    names = tmp_path / "names.csv"
    names.write_text("code;name\nab;Utrecht\ncd;Delft\n")
    needs = '```json\n{"needs_other_steps": "Stacks them.", "steps": ["union"]}\n```'
    provider = _Scripted(_STRONG, lambda m: needs if _is_one_call(m) else "Which?")
    body = {"prompt": f"put {names} under it", "send_values": True, "skip_plan": True}
    closing = _closing(_start(client, monkeypatch, provider, **body))

    assert closing["path"] == "staged" and [f.reason for f in raised] == [one_call.OTHER_STEPS]
    handed = raised[0].facts
    assert handed.splitlines()[:2] == [one_call.FACTS_HEADING, one_call._FACTS_INTRO]
    assert f'- the file `{names}`, separator=";": 2 rows' in handed and "- amounts.csv (id=1): 3 rows" in handed
    assert '  - code (String): only "ab", "cd", "ef"; no value repeats' in handed and "ff.read_csv" not in handed
    asked = provider.calls[0][0][-1].content
    name = '  - name (String): only "Utrecht", "Delft"; no value repeats'
    assert name in asked and name in handed and "(id=1)" not in asked
    session = sessions.get_session(closing["session_id"])
    assert session.source_facts_text == handed and session.needed_steps == ["union", "read"]

    _follow_up(client, closing["session_id"], action="user_message", message="and now?", send_values=False)
    assert sessions.get_session(closing["session_id"]).source_facts_text == ""


def _hand_over_a_named_file(client, monkeypatch, tmp_path, **body: Any) -> tuple[_Tooled, dict[str, Any]]:
    """A run on an empty canvas whose one-call reply hands over; the staged run adds the file and quotes a cell."""
    names = tmp_path / "names.csv"
    names.write_text("code;name\nab;Zutphen\ncd;Delft\n")
    received = input_schema.ReceivedTable.create_from_path(str(names), "csv")
    received.table_settings.delimiter = ";"
    read = ToolCall(id="r", name="flowfile.graph.add_read", arguments={"received_file": received.model_dump(mode="json")})
    steps = [[read], "The first name is Zutphen."]
    if not body["send_values"]:
        steps = [_classify("add"), [_picks("read")], [read], _classify("other"), "Added the file."]
    provider = _Tooled(_STRONG, steps)
    provider.reply = lambda _messages: '```json\n{"needs_other_steps": "Stacks them.", "steps": ["union"]}\n```'
    started = _start(client, monkeypatch, provider, prompt=f"stack {names} twice", skip_plan=True, **body)
    return provider, _closing(started)


def _picks(node_type: str) -> ToolCall:
    return ToolCall(id="p", name="flowfile.meta.pick_node_type", arguments={"node_type": node_type, "rationale": "x"})


def test_the_record_of_a_follow_up_still_says_values_after_a_hand_over_that_showed_them(
    client, opened, monkeypatch, tmp_path
):
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    provider, first = _hand_over_a_named_file(client, monkeypatch, tmp_path, send_values=True)
    assert first["path"] == "staged" and first["sent"]["level"] == "values"
    ran = len(provider.calls)

    body = {"action": "user_message", "message": "and now?"}
    second = _closing(_follow_up(client, first["session_id"], send_values=True, **body))

    assert any("The first name is Zutphen." in str(m.content) for m in provider.calls[ran][0])
    for sent in (first["sent"], second["sent"], record.read(_USER.id, second["record_id"])["sent"]):
        [file] = [s for s in sent["sources"] if s["kind"] == "file"]
        assert (sent["level"], file["name"], file["columns"], file["rows_sampled"]) == ("values", "names.csv", 2, 12)

    ran = len(provider.calls)
    off = _closing(_follow_up(client, first["session_id"], send_values=False, **body))
    assert not [m for messages, _ in provider.calls[ran:] for m in messages if "Zutphen" in str(m.content)]
    assert off["sent"]["level"] != "values" and not any(s["rows_sampled"] for s in off["sent"]["sources"])


def test_the_record_of_a_follow_up_keeps_the_rows_shown_of_a_source_on_the_canvas(
    client, opened, monkeypatch, tmp_path
):
    opened(_file_canvas(_amounts(tmp_path)))
    needs = '```json\n{"needs_other_steps": "Stacks them.", "steps": ["union"]}\n```'
    provider = _Scripted(_STRONG, lambda m: needs if _is_one_call(m) else "Which?")
    first = _closing(_start(client, monkeypatch, provider, prompt="stack it", send_values=True, skip_plan=True))
    body = {"action": "user_message", "message": "and now?", "send_values": True}
    second = _closing(_follow_up(client, first["session_id"], **body))

    assert first["path"] == "staged"
    for sent in (first["sent"], second["sent"]):
        [file] = [s for s in sent["sources"] if s["kind"] == "file"]
        assert (sent["level"], file["name"], file["rows_sampled"]) == ("values", "amounts.csv", 12)


def test_the_record_of_a_follow_up_says_structure_when_the_hand_over_showed_no_values(
    client, opened, monkeypatch, tmp_path
):
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    provider, first = _hand_over_a_named_file(client, monkeypatch, tmp_path, send_values=False)
    second = _closing(
        _follow_up(client, first["session_id"], action="user_message", message="and now?", send_values=False)
    )

    assert first["path"] == "staged" and "Zutphen" not in str(provider.calls)
    [file] = second["sent"]["sources"]
    assert (second["sent"]["level"], file["name"], file["rows_sampled"]) == ("structure", "names.csv", 0)


def test_a_run_that_could_not_be_prepared_hands_over_no_facts(client, opened, monkeypatch):
    opened(_plain_canvas())

    def refuse(*_a: Any) -> None:
        raise one_call.FallBack(one_call.CANNOT_REWRITE)

    monkeypatch.setattr(one_call, "prepare", refuse)
    closing = _closing(_start(client, monkeypatch, _Scripted(_STRONG, lambda _m: "Which?"), skip_plan=True))
    assert closing["path"] == "staged" and sessions.get_session(closing["session_id"]).source_facts_text == ""


def test_with_values_off_the_facts_handed_over_name_columns_only(opened, tmp_path):
    path = tmp_path / "customers.csv"
    path.write_text("id,segment\n1,Enterprise\n2,SMB\n")
    flow = opened(FlowGraph(flow_settings=_settings(), name="empty"))
    prepared = _prepared(flow, f"read {path}", send_values=False)
    assert prepared.facts_by_step.splitlines() == [
        one_call.FACTS_HEADING, one_call._NAMES_INTRO, f"- the file `{path}`", "  - id (Int64)", "  - segment (String)"
    ]  # fmt: skip
    assert _prepared(flow, "read customers.csv").facts_by_step == ""


def test_a_section_the_prompt_points_at_goes_with_the_part_that_points_at_it(opened):
    whole = one_call.system_prompt()
    headings = set(re.findall(r"^## (.+)$", whole, re.MULTILINE))
    least = one_call.system_prompt(_prepared(opened(FlowGraph(flow_settings=_settings(), name="empty"))))
    pointed = {quoted for quoted in re.findall(r'"([^"\n]+)"', whole) if quoted in headings}
    assert pointed == {
        "Available calls",
        "Saving a result in the catalog",
        "Steps the calls have no way to make",
        "Text, dates and numbers written as text",
    }
    for heading in pointed:
        assert f"\n## {heading}\n" in least, heading
    named = set(re.findall(r"`(## [^`]+)`", whole))
    assert named <= {one_call.FACTS_HEADING, one_call.OFFERED_HEADING, catalog_targets.HEADING, "## Current flow"}
    assert code_build.user_message("x", code_build.CanvasContext(block="y")).startswith("## Current flow\n")


_OF_THE_TEST_FILES = ("discount_pct", "93,57", "483,94", "rebate", "(String), kind (String)", "Old town")
"""Column names and values of the files the paid test runs read, which the prompt's examples once held. A match on
text: it stops these from coming back and cannot tell that a new example holds none of the test data."""


def test_the_examples_hold_none_of_the_test_files_data():
    text = one_call._PROMPT_PATH.read_text(encoding="utf-8")
    for held in _OF_THE_TEST_FILES:
        assert held not in text, held


def test_the_prompts_own_blocks_name_steps_there_are():
    blocks = re.findall(r'^(\{"needs_other_steps".*\})$', one_call.system_prompt(), re.MULTILINE)
    assert [json.loads(b)["steps"] for b in blocks] == [["<step>"], ["union"]]
    assert one_call._steps_named(blocks[1]) == ("union",)


def test_a_wide_source_shows_the_column_the_request_names(opened, tmp_path):
    path = tmp_path / "wide.csv"
    pl.DataFrame({f"col_{i}": [i, i + 1] for i in range(1, 151)}).write_csv(path)
    prepared = _prepared(opened(_file_canvas(str(path))), "what is the total of col_120?", send_values=True)

    shown = re.findall(r"(?m)^  - (col_\d+) ", prepared.facts)
    assert len(shown) == 40 and shown[0] == "col_120" and "col_40" not in shown
    assert "  - 110 more columns are not shown" in prepared.facts and not prepared.all_told
