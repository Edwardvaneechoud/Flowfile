"""Explain a flow's failed run, then seed the staged agent with the fix.

The failed node and its error come from the flow's last run. The explanation is what ``/ai/explain_run_failure``
asks for, the same messages in one model call (:func:`model.call`) under the assistant's wall clock
(:func:`model.wall_seconds`); a call that outlasts it abstains with ``timeout``. The answer carries the body that starts
the staged agent on that node, so the fix ends in the diff preview for the person to accept or reject. Each request is
a ``fix_run`` task: the node in its state, the model's words as ``model_said``, the error as its result detail (kept 24
hours), and the person's verdict on it like on an answer. As for ``/ai/explain_run_failure``, the node reference holds
one line for every node type and the whole entry only for the node types the call sends (``reference_for_flow``).

What is sent follows the data rule the ask follows. The flow's structure always goes; where
:func:`flowfile_core.ai.data_rule.may_send_values` says no (the person's switch off for a cloud model, or the server's
switch off for any) the nodes' settings go without the data typed into them (``render_prompt_context(
send_values=...)``). A column ``read_withheld`` keeps from AI in a table a Catalog Reader of the flow reads, by id or
in its SQL, is taken out of the prompt by name, every column of a table kept whole, with every name the flow derives
from one (:func:`flowfile_core.ai.data_rule.kept_columns`). The readers are found in the flow, not in the prompt's
subgraph, which the budget trims. Where values may go and no column is kept back, a few sample rows that a run left in
memory go with each node's columns (never to the on-device model, whose window is small), so the fix can be written
for the values as they are. The error's text, which can quote values, goes only when values may go and no
column is kept back, else only its Polars exception class does, to the model and to the staged agent alike
(:func:`flowfile_core.ai.data_rule.error_for_model`). The record's ``Sent`` says ``values`` when values may go,
``structure`` otherwise, with the flow and the failed node as its sources, the node marked ``error`` when the error's
text went whole.

The chat the fix is asked in (``history``) goes with it, so the fix keeps what the person asked for: to the model that
explains it as ``## The chat so far``, under the data rule, the older replies short and cut to :data:`CHAT_CHARS`
(``memory.remember(short_replies=True)``), and to the staged agent as the
``history`` of its start body, which ``/ai/agent/start`` puts through the same rule. The paths of the files attached in
the chat go to both; a Read step whose file is not there gets the attached file of the same name named as its repair
(:func:`missing_files`).

How a formula reads dates is said to the model that explains only when the failure is about a date
(:func:`date_advice`), in the formula check's own words. The staged agent is not told here: it gets that advice with
the formula functions when it fills a Formula step, or changes a step of a flow that holds formula text.
"""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import Any

from fastapi import HTTPException

from flowfile_core.ai import data_rule, record
from flowfile_core.ai.assist_stream import node_source
from flowfile_core.ai.context import render_prompt_context
from flowfile_core.ai.context.builder import CONTEXT_SAMPLE_ROWS, writes_formula
from flowfile_core.ai.memory import ChatTurn, remember
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.run_failure_routes import _compose_failure_user_message, _resolve_error_message
from flowfile_core.ai.tools.formula_check import FORMULA_PITFALLS, formula_advice
from flowfile_core.assistant import ask, model, tasks
from flowfile_core.fileExplorer import workspace
from shared.path_utils import is_cloud_path, is_url

KIND = "fix_run"
SURFACE = "explain"
MAX_TOKENS = 1000
ERROR_CHARS = 1500
EXPLANATION_CHARS = 2500
AGENT_PROMPT_CHARS = 5000
CHAT_CHARS = 12_000
LOCAL_CHAT_CHARS = 3000
CHAT_TURN_CHARS = 1000
MAX_FILES = 10
KEEP_REQUEST = (
    "The fix must still do what the person asked for in the chat. Do not go back to a version they corrected or "
    "rejected, and do not leave out the part that fails."
)
UNREAD_DATES = "Say so when some values fit none of the formats."
_ABOUT_A_DATE = re.compile(
    r"(?<![A-Za-z])(?i:date)|(?<=[a-z])Date|(?i:strptime|\b(?:year|month|day|week|quarter)\b|\.dt\.|%[dmyhs])"
)
"""The formula check's own date pattern, with ``date`` only where a word starts or a capital starts it inside a name:
``order_date``, ``to_date``, ``Datetime`` and ``OrderDate`` are about a date, ``update`` and ``validate`` are not."""
NEXT_STEP = "Accept or reject the fix the assistant stages."

REASONS: dict[str, tuple[str, str]] = {
    "model_unavailable": ask.REASONS["model_unavailable"],
    "timeout": ("The explanation took too long.", "Run Explain and fix again."),
}
"""Each reason's message and next step, as the person reads them."""


@dataclass(frozen=True)
class Failure:
    """A node that failed in a flow's last run, with the messages that ask the model to explain it: ``error`` as the
    run gave it, for the person, ``error_sent`` as the model that explains it gets it, and ``error_agent`` as the staged
    agent gets it: that agent runs on a cloud model, so it gets values only where a cloud model may have them, and the
    explanation, written with values for the on-device model, goes along only then (``explain_to_agent``).
    ``history``, ``files`` and ``missing`` are the chat, its attached files and the Read steps to point at one."""

    flow_id: int
    node_id: int
    label: str
    error: str
    error_sent: str
    messages: list[Message]
    sent: record.Sent
    error_agent: str = ""
    explain_to_agent: bool = True
    history: list[ChatTurn] = field(default_factory=list)
    files: list[str] = field(default_factory=list)
    missing: list[tuple[int, str, str]] = field(default_factory=list)


def attached_files(files: Sequence[str], user_id: int | None) -> list[str]:
    """The attached paths that are files the person may read here; any other is left out."""
    found = []
    for path in dict.fromkeys(files):
        try:
            checked = workspace.checked_data_path(path, user_id)
        except HTTPException:
            continue
        if os.path.isfile(checked):
            found.append(checked)
    return found[:MAX_FILES]


def missing_files(flow: Any, files: Sequence[str], user_id: int | None) -> list[tuple[int, str, str]]:
    """Each Read step whose local file does not exist while one attached file has its name: the node, the path it
    reads and the attached path. A step that reads a URL or a path the person may not use here is left out before the
    disk is asked, so nothing says whether such a file exists."""
    found = []
    for node in flow.nodes:
        received = getattr(node.setting_input, "received_file", None) if node.node_type == "read" else None
        if received is None or received.scan_mode != "single_file":
            continue
        path = received.abs_file_path or received.path
        if any(is_url(p) or is_cloud_path(p) for p in (path, received.path)):
            continue
        try:
            workspace.require_data_paths(workspace.running_person(user_id), path, shown=received.path)
        except workspace.NotYours:
            continue
        if os.path.exists(path):
            continue
        name = ask._file_name(received.path).lower()
        named = [file for file in files if ask._file_name(file).lower() == name]
        if len(named) == 1:
            found.append((node.node_id, received.path, named[0]))
    return found


def _files_text(files: Sequence[str], missing: Sequence[tuple[int, str, str]]) -> str:
    parts = []
    if files:
        parts.append("Files the person attached in the chat:\n" + "\n".join(f"- {path}" for path in files))
    parts += [
        f"Step {node_id} reads `{read}`, which does not exist. The attached file `{path}` has the same name: set "
        f"`path` and `abs_file_path` of that step's `received_file` to `{path}` and keep its other settings."
        for node_id, read, path in missing
    ]
    return "\n\n".join(parts)


def _texts(value: Any) -> Iterator[str]:
    """The text values in a step's settings, whatever they are nested in; never a field's name."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for inner in value.values():
            yield from _texts(inner)
    elif isinstance(value, list | tuple):
        for inner in value:
            yield from _texts(inner)


def date_advice(node: Any, error: str) -> str:
    """How a Flowfile formula reads dates, for the model that explains a failure, in the formula check's own words:
    only when that check picks its date advice for the run's ``error`` or the text in the failing step's settings, and
    one of the two names a date as a word (:data:`_ABOUT_A_DATE`), so the letters of ``update`` or ``validate`` send
    nothing. Empty for any other failure, and for a step that holds formula text, whose prompt already lists the
    advice with the formula functions. ``error`` is read here and not sent."""
    if writes_formula(node):
        return ""
    settings = getattr(node, "setting_input", None)
    held = " ".join(_texts(settings.model_dump())) if hasattr(settings, "model_dump") else ""
    picked, on_dates = formula_advice(error, held), formula_advice("to_date")
    if picked == FORMULA_PITFALLS or on_dates not in picked or not _ABOUT_A_DATE.search(f"{error} {held}"):
        return ""
    return f"In a Flowfile formula: {on_dates} {UNREAD_DATES}"


def failed_node(flow: Any, node_id: int | None) -> int | None:
    """The first node that failed in the flow's last run, or ``node_id`` when it failed there; ``None`` otherwise."""
    run = flow.latest_run_info
    if run is None:
        return None
    for result in run.node_step_result:
        if result.success is False and result.error and (node_id is None or result.node_id == node_id):
            return result.node_id
    return None


def prepare(
    flow: Any,
    node_id: int,
    provider_name: str,
    *,
    send_values: bool | None,
    user_id: int | None = None,
    history: Sequence[ChatTurn] = (),
    files: Sequence[str] = (),
) -> Failure:
    """The failure, and the messages the run-failure route sends for it with the chat and its attached files before
    the failure, under the data rule."""
    node = flow.get_node(node_id)
    error = _resolve_error_message(flow, node_id, None)
    share = data_rule.may_send_values(send_values, provider_name)
    local = provider_name == LOCAL_PROVIDER_ID
    kept = sorted(data_rule.flow_kept_columns(flow, user_id))
    ctx = render_prompt_context(
        flow,
        [node_id],
        surface="explain",
        samples_mode="regex" if share and not local else "off",
        sample_rows=CONTEXT_SAMPLE_ROWS,
        compact_settings=local,
        max_columns_per_node=12 if local else None,
        local=local,
        send_values=share,
        kept_columns=set(kept),
        user_id=user_id,
        reference_for_flow=True,
    )
    label = getattr(node, "name", None) or getattr(node, "node_type", None) or f"node-{node_id}"
    error_sent = data_rule.without_names(data_rule.error_for_model(error, share, kept), kept)
    chat = remember(
        data_rule.turns_that_may_go(history, share, kept),
        LOCAL_CHAT_CHARS if local else CHAT_CHARS,
        CHAT_TURN_CHARS,
        short_replies=True,
    )
    files = attached_files(files, user_id)
    missing = missing_files(flow, files, user_id)
    dates = date_advice(node, error)
    told = [ask.chat_so_far(chat), KEEP_REQUEST if chat.turns else "", _files_text(files, missing), dates]
    before = "\n\n".join([data_rule.without_names(ctx.user, kept), *(text for text in told if text)])
    user = _compose_failure_user_message(rendered_user=before, node_label=label, node_id=node_id, error_text=error_sent)
    messages = [Message(role="system", content=ctx.system), Message(role="user", content=user)]
    shown = [c for n in ctx.snapshot.nodes for c in n.schema_columns or []]
    columns = {c.name for c in shown} - set(kept)
    source = {
        "name": flow.flow_settings.name or f"flow {flow.flow_id}",
        "kind": "flow",
        "columns": len(columns),
        "rows_sampled": max((len(c.sample or []) for c in shown), default=0),
        "columns_kept_back": len(kept),
        "open": True,
    }
    failed = [node_source(n, flow) for n in ctx.snapshot.nodes if n.node_id == node_id]
    if failed and error_sent == error:
        failed[0]["error"] = True
    sent = record.Sent(level="values" if share else "structure", sources=[source, *failed], calls=["explain"])
    sent.turns = len(chat.turns)
    cloud_share = data_rule.may_send_values(send_values)
    error_agent = data_rule.without_names(data_rule.error_for_model(error, cloud_share, kept), kept)
    return Failure(
        flow.flow_id,
        node_id,
        label,
        error,
        error_sent,
        messages,
        sent,
        error_agent,
        cloud_share or not share,
        history=list(history),
        files=files,
        missing=missing,
    )


def agent_prompt(failure: Failure, explanation: str) -> str:
    """What the staged agent starts from: the failing node, its error as that agent may get it, the attached files and
    the explanation, each cut to fit; the chat goes beside it, as the start body's ``history``."""
    parts = [
        f"Fix node `{failure.label}` (id {failure.node_id}). It failed in the last run with this error:",
        f"```\n{failure.error_agent[:ERROR_CHARS]}\n```",
    ]
    files = _files_text(failure.files, failure.missing)
    if len(files) > ERROR_CHARS:
        files = _files_text([], failure.missing)[:ERROR_CHARS]
    closing = [
        *([files] if files else []),
        *([KEEP_REQUEST] if failure.history else []),
        "Change only what the error needs, so the flow runs.",
    ]
    said = "What went wrong, as explained to the user:\n\n"
    room = AGENT_PROMPT_CHARS - len("\n\n".join([*parts, said, *closing])) - 2
    if explanation and failure.explain_to_agent and room > 0:
        parts.append(f"{said}{explanation[: min(EXPLANATION_CHARS, room)]}")
    return "\n\n".join([*parts, *closing])


async def explain(task_id: tasks.Opened, failure: Failure, provider: Any, user_id: int) -> dict[str, Any] | None:
    """Explain the failure on the task; answer the staged agent's start body, or ``None`` when the model failed or
    outlasted the clock."""
    await asyncio.to_thread(tasks.start, task_id)
    usage = model.new_usage()
    state: dict[str, Any] = {
        "flow_id": failure.flow_id,
        "node_id": failure.node_id,
        "node": failure.label,
        "message": f"{failure.label} failed in the last run.",
    }
    asked = model.call(provider, failure.messages, surface=SURFACE, max_tokens=MAX_TOKENS, user_id=user_id, usage=usage)
    try:
        explanation = (await asyncio.wait_for(asked, model.wall_seconds(provider))).strip()
    except (model.ModelUnavailable, TimeoutError) as exc:
        reason = "timeout" if isinstance(exc, TimeoutError) else "model_unavailable"
        state.update(tasks.reason_fields(REASONS, reason))
        detail = {"detail": str(exc)} if isinstance(exc, model.ModelUnavailable) else None
        await asyncio.to_thread(_finish, task_id, "abstain", state, detail, failure.sent, usage)
        return None
    state.update(model_said={"text": explanation, "model_written": True} if explanation else None, next_step=NEXT_STEP)
    await asyncio.to_thread(_finish, task_id, "explanation", state, {"detail": failure.error}, failure.sent, usage)
    return {
        "surface": "agent_staged",
        "prompt": agent_prompt(failure, explanation),
        "selected_node_ids": list(dict.fromkeys([failure.node_id, *(node_id for node_id, *_ in failure.missing)])),
        "skip_plan": True,
        **({"history": [turn.model_dump() for turn in failure.history]} if failure.history else {}),
    }


def _finish(
    task_id: tasks.Opened,
    outcome: str,
    state: dict[str, Any],
    result: dict[str, Any] | None,
    sent: record.Sent,
    usage: dict[str, int],
) -> None:
    tasks.finish(task_id, outcome=outcome, state=state, result=result, sent=sent, usage=usage)
