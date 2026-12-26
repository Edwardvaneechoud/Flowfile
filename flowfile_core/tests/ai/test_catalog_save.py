"""An AI may propose saving a result as a new catalog table, and nothing else that writes."""

from __future__ import annotations

import ast
from types import SimpleNamespace
from typing import Any

import pytest

from flowfile_core.ai import diff, node_policy
from flowfile_core.ai.agents import one_call
from flowfile_core.ai.context import catalog_targets
from flowfile_core.ai.local_model.code_build import CodeBuildRefusal
from flowfile_core.ai.tools.executor import InsertionContext, execute_tool_call
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, CatalogTable
from tests.ai.test_agent_one_call import (  # noqa: F401
    _FLOW_ID,
    _STRONG,
    _USER,
    _editing,
    _plain_canvas,
    _Scripted,
    _staged,
    _start,
    client,
    opened,
)

_ADD = "flowfile.graph.add_catalog_writer"


@pytest.fixture
def default() -> Any:
    """The default schema's row, with no table of this file's names left in it."""
    names = ("ai_saved", "ai_taken")
    with get_db_context() as db:
        general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).one()
        schema = db.query(CatalogNamespace).filter_by(name="default", parent_id=general.id).one()
        schema_id = schema.id
        db.add(CatalogTable(name="ai_taken", namespace_id=schema_id, owner_id=1, file_path="x", table_type="physical"))
        db.commit()
    yield SimpleNamespace(id=schema_id, name="General.default")
    with get_db_context() as db:
        db.query(CatalogTable).filter(CatalogTable.name.in_(names)).delete()
        db.commit()


def _stage(flow: Any, **args: Any) -> Any:
    wired = InsertionContext(upstream_node_ids=[3])
    args = {"flow_id": _FLOW_ID, "node_id": 9, **args}
    return execute_tool_call(
        tool_name=_ADD,
        tool_args=args,
        session_id="s",
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        flow=flow,
        mode="stage",
        insertion_context=wired,
    )


@pytest.mark.parametrize(
    "written",
    [
        {"table_name": "ai_saved", "namespace_full_name": "General.default", "write_mode": "error"},
        {"table_name": "ai_saved", "namespace_full_name": "general.DEFAULT", "write_mode": "overwrite"},
        {"table_name": "General.default.ai_saved"},
        {"table_name": "ai_saved", "namespace_full_name": "default"},
        {"table_name": "ai_saved"},
    ],
)
def test_a_new_table_is_staged_with_its_schema_found_and_the_mode_that_stops(opened, default, written):
    result = _stage(opened(_plain_canvas()), catalog_write_settings=written)
    assert result.status == "staged", result.refusal_detail
    made = result.staged_node_payload["settings"]["catalog_write_settings"]
    assert (made["table_name"], made["namespace_id"], made["namespace_full_name"], made["write_mode"]) == (
        "ai_saved", default.id, "General.default", "error",
    )  # fmt: skip


def test_settings_written_beside_their_object_are_taken(opened, default):
    result = _stage(opened(_plain_canvas()), table_name="ai_saved")
    assert result.status == "staged", result.refusal_detail


@pytest.mark.parametrize(
    ("written", "said"),
    [
        ({"table_name": "ai_taken"}, "already exists"),
        ({"table_name": "AI_Taken"}, "already exists"),
        ({"table_name": "x", "namespace_full_name": "Nowhere.at_all"}, "may write to: `General.default`"),
        ({"table_name": "a/b"}, "no table name"),
        ({"table_name": ""}, "table"),
        ({"table_name": "x", "write_mode": "append"}, "does not add"),
        ({"table_name": "x", "write_mode": "upsert", "merge_keys": ["region"]}, "does not add"),
        ({"table_name": "x", "write_mode": "virtual"}, "does not add"),
    ],
)
def test_any_other_catalog_write_is_refused(opened, default, written, said):
    result = _stage(opened(_plain_canvas()), catalog_write_settings=written)
    assert result.status == "rejected" and said in f"{result.refusal_detail}", result.refusal_detail


@pytest.mark.parametrize("node_type", ["output", "database_writer", "cloud_storage_writer"])
def test_every_other_writer_stays_refused(node_type):
    assert node_policy.refused(node_type, "add", {})


def test_the_policy_holds_the_mode_and_keeps_a_placed_step_the_persons():
    new = {"catalog_write_settings": {"table_name": "x", "write_mode": "error"}}
    assert node_policy.decide("catalog_writer", "add", "staged", new) == "person"
    assert node_policy.decide("catalog_writer", "add", "live", new) == "person"
    assert node_policy.live_choice(SimpleNamespace(nodes=[]), _ADD, new) == "stage"
    for change in ({"write_mode": "overwrite"}, {"source": "hub"}, {"track_changes": True}, {"merge_keys": ["a"]}):
        written = {"catalog_write_settings": {**new["catalog_write_settings"], **change}}
        assert node_policy.refused("catalog_writer", "add", written), change
    assert node_policy.refused("catalog_writer", "update", new) and node_policy.refused("catalog_writer", "delete", new)
    assert node_policy.refused_by_simple_build("catalog_writer", new)
    assert node_policy.refused_by_paste("catalog_writer", new)


def _saving(call: str):
    def edit(block: str) -> str:
        name = [line.split(" = ")[0] for line in block.splitlines() if " = " in line and not line.startswith(" ")][-1]
        return f"{block}\nsaved = {name}{call}"

    return _editing(edit)


def test_the_quick_path_saves_a_new_table_and_the_step_runs_once(client, opened, default, monkeypatch):
    flow = opened(_plain_canvas())
    call = '.write_catalog_table("ai_saved", namespace_full_name="General.default")'
    provider = _Scripted(_STRONG, _saving(call))
    staged = _staged(_start(client, monkeypatch, provider, prompt="save this as ai_saved", send_values=True))
    assert "- `General.default`" in provider.calls[0][0][-1].content
    [step] = staged["additions"]
    assert step["node_type"] == "catalog_writer" and step["insertion_context"]["upstream_node_ids"] == [3]
    assert step["settings"]["catalog_write_settings"]["write_mode"] == "error"
    [note] = staged["warnings"]
    assert note["kind"] == "note" and "Makes the new table General.default.ai_saved." in note["message"]

    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    assert flow.run_graph().success
    with get_db_context() as db:
        assert db.query(CatalogTable).filter_by(name="ai_saved", namespace_id=default.id).count() == 1
    again = flow.run_graph()
    assert not again.success and "exists" in str([r.error for r in again.node_step_result])


def test_a_save_step_on_the_canvas_is_a_line_the_reply_cannot_change(client, opened, default, monkeypatch):
    flow = opened(_plain_canvas())
    provider = _Scripted(_STRONG, _saving('.write_catalog_table("ai_saved")'))
    staged = _staged(_start(client, monkeypatch, provider, send_values=True))
    client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    provider = _Scripted(_STRONG, _editing(lambda block: block.replace("> 1", "> 5")))
    staged = _staged(_start(client, monkeypatch, provider, send_values=True))
    assert "ff.fixed_step(" in provider.calls[0][0][-1].content
    assert [m["node_id"] for m in staged["modifications"]] == [2] and not staged["deletions"]
    assert any(node.node_type == "catalog_writer" for node in flow.nodes)


@pytest.mark.parametrize(
    "call",
    [
        '.write_catalog_table("x", namespace_full_name="Else.where")',
        '.write_catalog_table("x", write_mode="append")',
        '.write_catalog_table("x", merge_keys=["a"])',
        '.write_catalog_table(name)',
    ],
)
def test_the_quick_path_takes_no_other_catalog_write(call):
    with pytest.raises(CodeBuildRefusal, match="new catalog table only as"):
        one_call.check_catalog_writes(f"saved = a{call}", ["General.default"])


@pytest.mark.parametrize(
    "call",
    [
        '("x")',
        '(\n    "x",\n)',
        '(\n    "x"\n)',
        '(\n    "x",\n    namespace_full_name="General.default"\n)',
        '(\n    "x"  # the name\n)',
    ],
)
def test_the_mode_is_written_in_where_the_reply_left_it_out(call):
    written = one_call.check_catalog_writes(f"saved = a.write_catalog_table{call}\nb = a.head(1)", ["General.default"])
    [made, after] = ast.parse(written).body
    assert {k.arg: k.value.value for k in made.value.keywords}["write_mode"] == "error"
    assert ast.unparse(after) == "b = a.head(1)"


@pytest.mark.parametrize("name", ["ai_taken\u200b", "ａｉ＿ｔａｋｅｎ", "AI_TAKEN ", "${table}"])
def test_a_name_that_reads_like_a_taken_one_or_holds_a_parameter_is_refused(opened, default, name):
    result = _stage(opened(_plain_canvas()), catalog_write_settings={"table_name": name})
    assert result.status == "rejected", result.staged_node_payload


def test_an_install_that_keeps_its_tables_on_a_hub_says_so(client, opened, default, monkeypatch):
    from flowfile_core.catalog import table_sources

    monkeypatch.setattr(table_sources, "local_catalog_offered", lambda *_a: False)
    result = _stage(opened(_plain_canvas()), catalog_write_settings={"table_name": "ai_saved"})
    assert result.refusal_detail == catalog_targets.KEPT_ON_A_HUB
    provider = _Scripted(_STRONG, _saving('.write_catalog_table("ai_saved")'))
    _start(client, monkeypatch, provider, prompt="save this", send_values=True)
    assert catalog_targets.KEPT_ON_A_HUB in provider.calls[0][0][-1].content
    assert "Simple build" not in provider.calls[1][0][-1].content


def test_accepting_refuses_a_table_that_was_made_in_the_meantime(client, opened, default, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _saving('.write_catalog_table("ai_saved")'))
    staged = _staged(_start(client, monkeypatch, provider, send_values=True))
    with get_db_context() as db:
        db.add(CatalogTable(name="ai_saved", namespace_id=default.id, owner_id=1, file_path="y", table_type="physical"))
        db.commit()
    refused = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert refused.status_code == 422 and "already exists" in refused.text


def test_the_message_lists_no_more_than_twenty_schemas():
    text = catalog_targets.listed([f"A.s{i}" for i in range(23)])
    assert text.count("\n- `") == 20 and text.endswith("- and 3 more")
    assert catalog_targets.listed([]) == ""


def test_a_stored_change_that_overwrites_is_refused_at_accept(opened, default):
    flow = opened(_plain_canvas())
    settings = {"flow_id": _FLOW_ID, "node_id": 9, "catalog_write_settings": {"table_name": "ai_taken"}}
    change = diff.GraphDiff(
        session_id="s",
        flow_id=_FLOW_ID,
        user_id=1,
        additions=[
            diff.StagedAddition(
                node_type="catalog_writer",
                settings=settings,
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[3]),
            )
        ],
    )
    with pytest.raises(diff.DiffRefusedError):
        diff.recheck_against_flow(flow, change)


def test_a_name_the_person_gave_that_is_taken_is_told_and_never_changed(client, opened, default, monkeypatch):
    opened(_plain_canvas())
    save = _saving('.write_catalog_table("ai_taken")')

    def reply(messages: list[Any]) -> str:
        if len(messages) == 2:
            return save(messages)
        assert "never pick another one" in messages[-1].content and "`answer` block" in messages[-1].content
        return '```json\n{"answer": "General.default.ai_taken already exists. Which name shall I use?"}\n```'

    provider = _Scripted(_STRONG, reply)
    events = _start(client, monkeypatch, provider, prompt="save this as ai_taken", send_values=True)
    [complete] = [payload for name, payload in events if name == "complete"]
    assert complete["diff_id"] is None and "Which name" in complete["rationale"]


@pytest.fixture
def other_schema(default) -> Any:
    """A second schema the person may write to."""
    with get_db_context() as db:
        parent = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).one()
        row = CatalogNamespace(name="ai_other", parent_id=parent.id, level=1, owner_id=1)
        db.add(row)
        db.commit()
        row_id = row.id
    yield SimpleNamespace(id=row_id, name="General.ai_other")
    with get_db_context() as db:
        db.query(CatalogNamespace).filter_by(id=row_id).delete()
        db.commit()


@pytest.mark.parametrize(
    ("given", "named"),
    [
        ({"catalog_write_settings": {"table_name": "ai_renamed"}}, "General.ai_other"),
        ({"catalog_write_settings": {"table_name": "ai_renamed", "namespace_full_name": None}}, "General.ai_other"),
        ({"catalog_write_settings": {"table_name": "ai_renamed", "namespace_full_name": ""}}, "General.ai_other"),
        ({"table_name": "ai_renamed"}, "General.ai_other"),
        ({"table_name": "General.default.ai_renamed"}, "General.default"),
        ({"catalog_write_settings": {"namespace_full_name": "General.default"}}, "General.default"),
        ({"catalog_write_settings": {"namespace_id": "default"}}, "General.default"),
    ],
)
def test_a_proposed_table_keeps_what_a_later_change_does_not_name(opened, default, other_schema, given, named):
    flow = opened(_plain_canvas())
    written = {"table_name": "ai_first", "namespace_full_name": other_schema.name}
    staged = _stage(flow, catalog_write_settings=written).staged_node_payload
    if (given.get("catalog_write_settings") or {}).get("namespace_id"):
        given = {"catalog_write_settings": {"namespace_id": default.id}}

    result = execute_tool_call(
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": _FLOW_ID, "node_id": 9, "settings": given},
        session_id="s",
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        flow=flow,
        mode="stage",
        insertion_context=InsertionContext(),
        staged_steps={9: staged},
    )

    assert result.status == "staged", result.refusal_detail
    made = result.staged_node_payload["settings"]["catalog_write_settings"]
    renamed = "ai_renamed" in str(given)
    assert (made["table_name"], made["namespace_full_name"]) == ("ai_renamed" if renamed else "ai_first", named)


def _below_the_save(flow: Any, tool: str, args: dict[str, Any], upstream: tuple[int, ...] = ()) -> Any:
    save = _stage(flow, catalog_write_settings={"table_name": "ai_saved"}).staged_node_payload
    return execute_tool_call(
        tool_name=f"flowfile.graph.{tool}",
        tool_args={"flow_id": _FLOW_ID, **args},
        session_id="s",
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        flow=flow,
        mode="stage",
        insertion_context=InsertionContext(upstream_node_ids=list(upstream)),
        staged_steps={9: save},
    )


def test_nothing_is_staged_below_a_proposed_save(opened, default):
    flow = opened(_plain_canvas())
    last = flow.get_node(3)
    moved = {**last.setting_input.model_dump(mode="json"), "depending_on_id": 9}
    results = [
        _below_the_save(flow, "add_sample", {"node_id": 10, "sample_size": 5}, (9,)),
        _below_the_save(flow, "connect", {"from_node_id": 9, "to_node_id": 3}),
        _below_the_save(flow, "update_node_settings", {"node_id": 3, "settings": moved}),
    ]
    for result in results:
        assert result.status == "rejected" and "9 (catalog_writer) are sinks" in result.refusal_detail


def test_a_step_with_no_input_named_reads_from_the_step_above_a_proposed_save(opened, default):
    from flowfile_core.ai import sessions
    from flowfile_core.ai.agents.planner.insertion import _resolve_insertion_context
    from flowfile_core.ai.providers.base import ToolCall

    flow = opened(_plain_canvas())
    save = _stage(flow, catalog_write_settings={"table_name": "ai_saved"}).staged_node_payload
    sample = {"node_type": "sample", "settings": {"node_id": 8}, "insertion_context": {"upstream_node_ids": [3]}}
    session = sessions.AgentSession(
        flow_id=_FLOW_ID, user_id=1, user_prompt="x", provider_name="p", snapshot=sessions.capture_graph_snapshot(flow)
    )
    session.staged_results = [
        diff.StagedToolEntry(tool_name="flowfile.graph.add_sample", staged_node_payload=sample),
        diff.StagedToolEntry(tool_name=_ADD, staged_node_payload=save),
    ]
    context, _ = _resolve_insertion_context(session, ToolCall(id="c", name="flowfile.graph.add_sort", arguments={}), flow)
    assert context.upstream_node_ids == [8]


@pytest.mark.parametrize(
    "after",
    [
        's = a.write_catalog_table("x")\nb = s.head(1)',
        's = a.write_catalog_table("x")\nb = ff.concat([a, s])',
        'b = a.write_catalog_table("x").head(1)',
        'a = a.write_catalog_table("x")\nb = a.head(1)',
        's = a.write_catalog_table("x")\nt = s.write_catalog_table("y")',
    ],
)
def test_a_line_of_the_quick_path_that_reads_from_a_save_is_refused(after):
    with pytest.raises(CodeBuildRefusal, match="nothing can read from it") as refused:
        one_call.check_catalog_writes(f'a = ff.read_csv("x")\n{after}', ["General.default"])
    assert refused.value.line == after.count("\n") + 2


@pytest.mark.parametrize(
    "after",
    [
        's = a.write_catalog_table("x")\nb = a.head(1)',
        's = a.head(1).write_catalog_table("x")\ns',
        's = a.write_catalog_table("x")\ns = a.head(1)\nb = s.head(1)',
        'a.write_catalog_table("x")',
    ],
)
def test_a_line_that_reads_from_the_step_above_a_save_is_taken(after):
    assert "write_mode" in one_call.check_catalog_writes(f'a = ff.read_csv("x")\n{after}', ["General.default"])


def test_the_quick_path_tells_the_model_where_to_read_from(client, opened, default, monkeypatch):
    opened(_plain_canvas())
    save = '.write_catalog_table("ai_saved")'
    provider = _Scripted(_STRONG, lambda m: _saving(save if len(m) > 2 else f"{save}\ntop = saved.head(1)")(m[:2]))
    staged = _staged(_start(client, monkeypatch, provider, prompt="save this as ai_saved", send_values=True))
    assert "nothing can read from it" in provider.calls[1][0][-1].content
    assert [step["node_type"] for step in staged["additions"]] == ["catalog_writer"]


@pytest.mark.parametrize("mode", [{}, {"write_mode": "overwrite"}, {"write_mode": "error"}])
def test_a_save_is_never_applied_at_once_whatever_mode_the_call_wrote(opened, default, mode):
    flow = opened(_plain_canvas())
    result = execute_tool_call(
        tool_name=_ADD,
        tool_args={"flow_id": _FLOW_ID, "node_id": 9, "catalog_write_settings": {"table_name": "ai_saved", **mode}},
        session_id="s",
        user_id=_USER.id,
        flow_id=_FLOW_ID,
        flow=flow,
        mode="apply",
        insertion_context=InsertionContext(upstream_node_ids=[3]),
    )
    assert result.status == "rejected" and "Stage it instead" in result.refusal_detail
    assert flow.get_node(9) is None
