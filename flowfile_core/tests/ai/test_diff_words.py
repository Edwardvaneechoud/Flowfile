"""What core says of a staged change, as fields and as one text, and the cases the browser reads it from.

``diff_words_cases.json`` beside this file holds what :func:`flowfile_core.ai.diff_checks.finish` puts on a few
changes, and the undo label core gives each on accept. This suite builds them again and compares; the browser's suite
(``features/ai/diffWordsContract.test.ts``) reads the same file, so a word changed here is a word the browser is
tested with. After an intended change, write the file again with ``python -m tests.ai.test_diff_words``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from flowfile_core.ai import diff, diff_checks, sessions
from flowfile_core.ai.agents import one_call
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema

CASES_FILE = Path(__file__).with_name("diff_words_cases.json")
WORDS = ("rationale", "summary", "stopped_early", "app_note", "model_note")
_LONG = "Keeps the big orders and says why at length. " * 40
SAID: dict[str, dict[str, Any]] = {
    "the summary alone": {},
    "the model's note": {"model_note": "Keeps **big** orders.\nNothing else moves."},
    "what the app did with the reply": {"app_note": one_call.kept_steps(2)},
    "stopped early": {"stopped_early": "max_steps reached"},
    "stopped early with the model's note": {"stopped_early": "max_steps reached", "model_note": "One step is left."},
    "a note cut at the limit": {"model_note": _LONG},
}


def _flow() -> FlowGraph:
    graph = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=9822, execution_mode="Performance", execution_location="local", path="/tmp/test_diff_words"
        ),
        name="words",
    )
    columns = [input_schema.MinimalFieldInfo(name="amount", data_type="Int64")]
    raw = input_schema.RawData(columns=columns, data=[[1, 2, 9]])
    graph.add_manual_input(input_schema.NodeManualInput(flow_id=9822, node_id=1, raw_data_format=raw))
    given = transform_schema.FilterInput(mode="advanced", advanced_filter="[amount] > 1")
    graph.add_filter(input_schema.NodeFilter(flow_id=9822, node_id=2, depending_on_id=1, filter_input=given))
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    return graph


def _session(**given: Any) -> sessions.AgentSession:
    rule = {"send_values": True, **given}
    snapshot = sessions.GraphSnapshot(flow_id=9822, node_ids=[1, 2])
    return sessions.AgentSession(
        flow_id=9822, user_id=1, user_prompt="x", provider_name="openai", snapshot=snapshot, **rule
    )


def _removal() -> diff.GraphDiff:
    return diff.GraphDiff(session_id="s", flow_id=9822, user_id=1, deletions=[diff.StagedDeletion(delete_node_id=2)])


def _case(name: str) -> dict[str, Any]:
    flow, change = _flow(), _removal()
    change.deletions[0].settings_digest = flow.get_node(2).settings_digest()
    diff_checks.finish(change, flow, _session(), **SAID[name])
    sent = change.model_dump(mode="json")
    diff.apply_diff(flow, change)
    label = flow.get_history_state().undo_description
    return {"name": name, "words": {key: sent[key] for key in WORDS}, "history_label": label}


@pytest.mark.parametrize("name", SAID)
def test_the_browsers_cases_are_what_core_says(name: str) -> None:
    [stored] = [case for case in json.loads(CASES_FILE.read_text(encoding="utf-8")) if case["name"] == name]
    assert _case(name) == stored


@pytest.mark.parametrize("name", SAID)
def test_the_rationale_says_the_fields_and_nothing_else(name: str) -> None:
    words = _case(name)["words"]
    note = words["model_note"] and f"{diff_checks.MODEL_NOTE}{words['model_note']}"
    said = [words["summary"], words["stopped_early"], words["app_note"], note]
    assert words["rationale"] == "\n".join(part for part in said if part)
    assert len(words["rationale"]) <= diff_checks.RATIONALE_MAX_LEN
    assert words["summary"] == "Removes 1 step: Filter data ([amount] > 1)."


def test_a_run_that_staged_nothing_has_its_answer_as_the_rationale_and_no_fields() -> None:
    empty = diff.GraphDiff(session_id="s", flow_id=9822, user_id=1)
    diff_checks.finish(empty, _flow(), _session(), model_note="The flow reads three orders.")
    assert empty.rationale == "The flow reads three orders."
    assert not any(getattr(empty, key) for key in WORDS[1:])


@pytest.mark.parametrize("judged", [False, True])
@pytest.mark.parametrize("rule", [{"send_values": False}, {"kept_columns": ["amount"]}])
def test_the_summary_quotes_no_setting_when_values_may_not_go_or_a_column_is_kept_back(judged, rule) -> None:
    change = _removal()
    diff_checks.finish(change, _flow(), _session(**rule), judged=judged)
    assert change.rationale == change.summary == "Removes 1 step: Filter data."


@pytest.mark.parametrize("judged", [False, True])
def test_a_check_that_breaks_costs_no_change_and_the_warnings_come_in_one_order(monkeypatch, judged) -> None:
    """Both ways of building a change, the steps staged one by one and the script (``judged``)."""
    change = _removal()
    change.warnings = [diff.DiffWarning(kind="will_fail", message="fails")]
    stranded = [diff.DiffWarning(kind="note", message="no input")]
    monkeypatch.setattr(diff_checks, "stranded_warnings", lambda *_a: stranded)
    monkeypatch.setattr(diff_checks, "missing_files", lambda *_a: {1: "gone.csv"})
    diff_checks.finish(change, _flow(), _session(), judged=judged)
    assert [w.message for w in change.warnings] == ["fails", "no input", "There is no file at gone.csv."]

    def _breaks(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("no")

    for check in ("warn_broken_steps", "stranded_warnings", "missing_files", "summary"):
        monkeypatch.setattr(diff_checks, check, _breaks)
    change = _removal()
    diff_checks.finish(change, _flow(), _session(), model_note="Dropped it.", judged=judged)
    assert change.summary is None and change.rationale == "The model's note: Dropped it."


if __name__ == "__main__":
    CASES_FILE.write_text(json.dumps([_case(name) for name in SAID], indent=2) + "\n", encoding="utf-8")
