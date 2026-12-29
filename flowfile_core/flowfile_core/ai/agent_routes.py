"""HTTP routes for the multi-turn planner agent.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers all
endpoints through the parent ``ai_router``. Sessions are namespaced by
``user_id`` so cross-user access on ``{session_id}/*`` returns ``404``
— **not** ``403`` — to avoid leaking the existence of someone else's
session.

Four endpoints:

* ``POST /ai/agent/start`` — open a session, stream :class:`PlannerEvent`s
  as SSE. The session is registered before the first byte goes out so
  abort/resume routes can find it; the SSE stream itself is the
  planner's primary output.
* ``POST /ai/agent/{session_id}/resume`` — body ``{action: "continue" |
  "discard"}``. ``"continue"`` re-snapshots the graph and resumes the
  generator (SSE response). ``"discard"`` pops the session and frees
  any staged diff (JSON response).
* ``POST /ai/agent/{session_id}/abort`` — flip status to ``aborted``
  so the in-flight generator's next iteration exits cleanly. JSON
  response. Idempotent: aborting an already-completed/aborted session
  is a no-op.
* ``GET /ai/agent/{session_id}`` — status snapshot for re-attach (the
  frontend uses this on page-reload to re-render the in-progress
  state).

Error mapping:

* ``404`` — unknown provider, missing flow, unknown session.
* ``409`` — provider not configured; ``resume`` against a non-paused
  session.
* ``422`` — Pydantic validation; ``surface="agent_complex"`` against a
  ``supports_tools=False`` provider.
* ``503`` — ``FEATURE_FLAG_AI`` off (inherited).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import record, sessions
from flowfile_core.ai.agents import one_call
from flowfile_core.ai.agents.planner import (
    DEFAULT_MAX_RETRIES_PER_STEP,
    DEFAULT_MAX_TOKENS,
    MAX_STEPS_HARD_CAP,
    FollowupAction,
    PlannerEvent,
    inject_followup_message,
    run_planner_session,
)
from flowfile_core.ai.agents.planner.messages import _build_initial_messages
from flowfile_core.ai.call import resolve
from flowfile_core.ai.context import catalog_targets
from flowfile_core.ai.context.catalog import AGENT_MAX_TABLES, agent_menu
from flowfile_core.ai.context.source_facts import ALL_VALUES
from flowfile_core.ai.data_rule import APP_LINES, holds_values, kept_columns, may_send_values, turns_that_may_go
from flowfile_core.ai.memory import ChatTurn, History, agent_prompt, follow_up_prompt, later_request, said_since
from flowfile_core.ai.memory import earlier_turns as _earlier_turns
from flowfile_core.ai.memory import latest_message as _latest_message
from flowfile_core.ai.place_record import (
    Opened,
    close_record,
    fail_record,
    node_name,
    open_record,
    source,
    staged_steps,
)
from flowfile_core.ai.providers.base import Message, Provider
from flowfile_core.ai.providers.registry import LOCAL_PROVIDER_ID, PROVIDERS
from flowfile_core.ai.providers.strength import strength_of
from flowfile_core.ai.replay_buffer import default_replay_buffer
from flowfile_core.ai.streaming import (
    make_streaming_response,
    planner_events_sse,
)
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

logger = logging.getLogger(__name__)

router = APIRouter()


# Request / response shapes


# A run offers at most this many catalog tables, so no more ids are kept.
MAX_TABLE_IDS = AGENT_MAX_TABLES


class AgentContext(BaseModel):
    selected_node_ids: list[int] | None = None
    # Catalog tables the conversation or sources row named (by catalog id) so the run may offer them on any flow.
    table_ids: list[int] | None = None

    @field_validator("table_ids", mode="before")
    @classmethod
    def _table_ids(cls, ids: Any) -> list[int] | None:
        """Positive integer ids, each once, at most :data:`MAX_TABLE_IDS`; anything else is dropped, never a 422."""
        if not isinstance(ids, list):
            return None
        kept = [i for i in ids if isinstance(i, int) and not isinstance(i, bool) and i > 0]
        return list(dict.fromkeys(kept))[:MAX_TABLE_IDS]


class AgentStartRequest(AgentContext):
    """Body for ``POST /ai/agent/start``."""

    model_config = ConfigDict(extra="ignore")

    flow_id: int = Field(ge=0)
    prompt: str = Field(min_length=1, max_length=5_000)
    # The whole chat before ``prompt``, oldest first; ``memory.agent_prompt`` decides what the model gets of it.
    history: History = Field(default_factory=list)
    surface: Literal["agent_complex", "agent_staged", "agent_live"] = "agent_staged"
    samples_mode: Literal["off", "regex"] = "off"
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    send_values: bool | None = None
    max_steps: int | None = Field(default=None, ge=1, le=MAX_STEPS_HARD_CAP)
    max_tokens: int = Field(default=DEFAULT_MAX_TOKENS, ge=64, le=16_384)
    max_retries_per_step: int = Field(default=DEFAULT_MAX_RETRIES_PER_STEP, ge=1, le=8)
    session_id: sessions.SessionId | None = None
    skip_plan: bool = False
    verify_plan_completion: bool = False
    # A question about the data: the run adds the steps that work it out and keeps every step there is.
    adds_only: bool = False
    # The person's own words, without what the app added after them: the record's question; the model gets ``prompt``.
    asked: str | None = Field(default=None, max_length=5_000)


class AgentResumeRequest(BaseModel):
    action: Literal["continue", "discard"]
    send_values: bool | None = None


class AgentFollowupRequest(AgentContext):
    """Body for ``POST /ai/agent/{session_id}/followup``.

    Two action shapes feed the same re-entry path:

    * ``"rejected_diff"`` — the user clicked Reject on the staged diff.
      ``message`` is an optional user-supplied rejection note ("the
      upstream is wrong, use the read node directly"); ``rejected_diff_id``
      is the diff the user just rejected (passed through to the synthetic
      tool-message for diagnostics — can be omitted if the session's own
      ``diff_id`` matches).
    * ``"user_message"`` — the user typed a follow-up message after a
      ``complete`` / ``awaiting_user_input``. ``message`` is required and
      becomes the next user turn in the planner conversation.
    """

    model_config = ConfigDict(extra="ignore")

    action: FollowupAction
    message: str | None = Field(default=None, max_length=5_000)
    # The chat before ``message``, as at the start; a session that keeps its messages reads what is new to it.
    history: History = Field(default_factory=list)
    # The person's own words in ``message``, as at the start.
    asked: str | None = Field(default=None, max_length=5_000)
    rejected_diff_id: str | None = None
    send_values: bool | None = None


class AgentAbortResponse(BaseModel):
    status: Literal["aborted"] = "aborted"
    session_id: str
    partial_diff_id: str | None = None


class AgentDiscardResponse(BaseModel):
    status: Literal["discarded"] = "discarded"
    session_id: str


class AgentStateResponse(BaseModel):
    """Public snapshot of an :class:`AgentSession` for re-attach.

    Excludes the internal ``messages`` list (could contain redactable
    content) and the ``snapshot`` (large, internal). Frontend renders
    only the public surface.
    """

    session_id: str
    flow_id: int
    status: sessions.SessionStatus
    surface: sessions.PlannerSurface
    samples_mode: sessions.SamplesMode
    step_count: int
    max_steps: int
    staged_count: int
    diff_id: str | None
    rationale: str | None
    pause_reason: str | None
    drift_detail: sessions.DriftDetail | None
    stage: sessions.PlannerStage
    picked_op_kind: sessions.PlannerOpKind | None
    picked_node_type: str | None
    created_at: str
    updated_at: str


# Helpers


def _surface_model(provider_name: str, surface: str) -> str | None:
    cls = PROVIDERS.get(provider_name)
    return cls.surface_models.get(surface) if cls is not None else None


def _agent_provider(db: Session, user_id: int, name: str | None, model: str | None, surface: str) -> Provider:
    """The provider for a run, through :func:`resolve`.

    With no model sent, the provider's preset for the agent surface wins over the saved default model: the agent
    needs a tool-capable model, and a cheap chat default often cannot call tools.
    """
    if model is None and name is not None:
        model = _surface_model(name, surface)
    provider = resolve(db, user_id, provider=name, model=model, surface=surface)
    if model is None and (preset := _surface_model(provider.name, surface)) is not None:
        provider = resolve(db, user_id, provider=provider.name, model=preset, surface=surface)
    return provider


_RUN_ENDS = frozenset({"complete", "awaiting_user_input", "error", "abort", "paused"})


@dataclass
class _Run:
    """The path a run took (``one_call`` or ``staged``, once chosen), why it fell back from the one-call path, that
    path's model calls before it did, whether its message listed the catalog tables the run may read, and what it told
    of the files the request names (``one_call_files``, by path) and of the flow's own sources (``one_call_sources``),
    with values when ``one_call_values``. ``one_call_facts`` is what it read of them (``Prepared.facts_by_step``)."""

    path: str | None = None
    reason: str | None = None
    one_call_calls: int = 0
    one_call_menu: bool = False
    one_call_samples: bool = False
    one_call_values: bool = False
    one_call_files: dict[str, Any] = field(default_factory=dict)
    one_call_sources: list[tuple[str, int | None, int]] = field(default_factory=list)
    one_call_facts: str = ""


def _takes_one_call(session: sessions.AgentSession, provider: Provider) -> bool:
    """A staged run with a strong model tries the one-call path first; its message names the statements that hold the
    steps picked on the canvas."""
    return (
        session.surface == "agent_staged" and strength_of(provider.name, getattr(provider, "model", None)) == "strong"
    )


def _needed_steps(fallback: one_call.FallBack, run: _Run) -> list[str]:
    """The steps the model named when it handed the run over, with the file reader when the request names a file;
    empty when it named none, and every common step then goes whole."""
    steps = list(getattr(fallback, "steps", ()))
    return [*steps, "read"] if steps and run.one_call_files else steps


async def _agent_events(
    *,
    session: sessions.AgentSession,
    flow,
    provider: Provider,
    max_tokens: int,
    max_retries_per_step: int,
    usage: record.Usage,
    run: _Run,
    one_call_allowed: bool = True,
) -> AsyncIterator[PlannerEvent]:
    """The run's events: the one-call path when the run and the canvas allow it, else the staged agent; a fall-back
    says why in an ``info`` event first. It goes on as ``agent_complex``, which sees every step and its rows and still
    only stages, except where values or a kept-back column are the reason. The steps the model said it needs
    (:func:`_needed_steps`) are kept on the session, so that run reads them in its opening message and adds every
    step by name, and with them what the one-call path read of the sources (``session.source_facts_text``, ``""``
    when it read nothing), so that run need not read it again. The path that serves the run is kept on the session
    for its follow-up."""
    if one_call_allowed and _takes_one_call(session, provider):
        try:
            prepared = await asyncio.to_thread(one_call.prepare, flow, session)
            run.path = session.path = "one_call"
            run.one_call_menu = bool(prepared.menu)
            run.one_call_samples = prepared.menu_samples
            run.one_call_values = prepared.values_shown
            run.one_call_files = prepared.files
            run.one_call_sources = prepared.sources
            run.one_call_facts = prepared.facts_by_step
            async for event in one_call.run(
                session=session, flow=flow, provider=provider, prepared=prepared, max_tokens=max_tokens, usage=usage
            ):
                yield event
            return
        except one_call.FallBack as fallback:
            run.reason = fallback.reason
            run.one_call_calls = usage["calls"]
            logger.info("agent.one_call session=%s fell back: %s", session.session_id[:8], fallback.reason)
            yield PlannerEvent(event="info", payload={"message": fallback.reason, "session_id": session.session_id})
            if fallback.reason not in (one_call.VALUES_OFF, one_call.KEPT_BACK, one_call.CANNOT_TELL):
                session.surface = "agent_complex"
                session.needed_steps = _needed_steps(fallback, run)
                session.source_facts_text = run.one_call_facts
                if run.one_call_facts and run.one_call_values:
                    session.shown_sources, session.shown_files = run.one_call_sources, _files_told(run)
    run.path = session.path = "staged" if session.surface == "agent_staged" or run.reason is not None else None
    async for event in run_planner_session(
        session=session,
        flow=flow,
        provider=provider,
        max_tokens=max_tokens,
        max_retries_per_step=max_retries_per_step,
        usage=usage,
    ):
        yield event


def _files_told(run: _Run) -> dict[str, int]:
    """How many columns the one-call message told of each file the request names, by the file's name."""
    return {Path(path).name: len(facts.columns) for path, facts in run.one_call_files.items() if facts is not None}


def _run_sent(
    flow,
    session: sessions.AgentSession,
    had_nodes: bool,
    usage: record.Usage,
    run: _Run,
    diff_payload: dict[str, Any] | None = None,
) -> record.Sent:
    """What a run sent: the flow's nodes and their settings as its context counted them (the open flow and the nodes
    it was started on, which the one-call path names in its message), Live's rows after each step it applied, all
    with their data only when values may go, the earlier chat turns its prompt carried (``values`` when one of them may
    quote data), the files the one-call path described, in this run or, with their values, in the run that handed the
    session over (``session.shown_sources`` and ``shown_files``: the messages it keeps may quote them), every staged
    source whose columns or rows a reply told (``session.staged_sources``, at least ``structure``), and the catalog
    tables its message listed (:func:`_add_catalog_tables`)."""
    applied = bool(session.applied_results)
    shown = had_nodes or applied
    facts_shown = run.one_call_values or bool(session.shown_sources or session.shown_files)
    values = (session.send_values and (shown or session.rows_observed > 0)) or session.chat_values or facts_shown
    one_call_calls = usage["calls"] if run.path == "one_call" else run.one_call_calls
    told = list(session.staged_sources.values())
    sources: list[dict[str, Any]] = []
    if shown:
        flow_entry = {**source(flow.flow_settings.name or f"Flow {session.flow_id}", "flow"), "open": True}
        sources = [dict(s) for s in session.context_sources or [flow_entry]]
        staged_rows = sum(entry["rows_sampled"] for entry in told)
        observed = max(session.rows_observed - staged_rows, 0) if session.send_values else 0
        sources[0]["rows_sampled"] = sources[0].get("rows_sampled", 0) + observed
        if run.path == "one_call":
            picked = set(session.selected_node_ids)
            sources += [source(node_name(node), "node") for node in flow.nodes if node.node_id in picked]
    rows = ALL_VALUES if facts_shown else 0
    for name, table_id, columns in run.one_call_sources or session.shown_sources:
        kind = {"id": table_id} if table_id is not None else {}
        entry = source(name, "table" if kind else "file", columns)
        sources.append({**entry, **kind, "rows_sampled": rows})
    named = _files_told(run) or session.shown_files
    files = {entry["name"]: entry for entry in told if entry["kind"] == "file"}
    for name in {**named, **files}:
        read = files.get(name, {})
        entry = source(name, "file", named.get(name) or read.get("columns", 0))
        observed = read.get("rows_sampled", 0) if session.send_values else 0
        back = read.get("columns_kept_back", 0)
        sources.append({**entry, "rows_sampled": (rows if name in named else 0) + observed, "columns_kept_back": back})
    for entry in told:
        if entry["kind"] == "node":
            sources.append({**entry, "rows_sampled": entry["rows_sampled"] if session.send_values else 0})
    sent = record.Sent(
        level="values" if values else "structure" if shown or named or told else "nothing",
        sources=sources,
        calls=[one_call.SURFACE] * one_call_calls + [session.surface] * (usage["calls"] - one_call_calls),
        turns=_earlier_turns(session.user_prompt)
        + sum(_earlier_turns(m.content) for m in session.messages[2:] if m.role == "user"),
    )
    _add_catalog_tables(sent, session, run, diff_payload)
    _add_staged_tables(sent, session, diff_payload)
    return sent


def _add_staged_tables(sent: record.Sent, session: sessions.AgentSession, diff_payload: dict[str, Any] | None) -> None:
    """``sent`` with the columns of each table the replies on a staged Read from Catalog step told
    (``session.staged_sources``): on the entry the table has when it was listed or chosen, else as a source of its own,
    ``chosen`` while the change still reads it."""
    reads = {
        a["settings"].get(key)
        for a in (diff_payload or {}).get("additions") or []
        if a.get("node_type") == "catalog_reader" and isinstance(a.get("settings"), dict)
        for key in ("catalog_full_table_name", "catalog_table_id")
    } - {None}
    for told in session.staged_sources.values():
        if told["kind"] != "table":
            continue
        entry = next((s for s in sent.sources if s["kind"] == "table" and s["name"] == told["name"]), None)
        if entry is None:
            chosen = told["name"] in reads or told.get("id") in reads
            sent.sources.append({**told, "rows_sampled": 0, **({"chosen": True} if chosen else {})})
        elif not entry["columns"]:
            entry.update(columns=told["columns"], columns_kept_back=told["columns_kept_back"])


def _add_catalog_tables(
    sent: record.Sent, session: sessions.AgentSession, run: _Run, diff_payload: dict[str, Any] | None
) -> None:
    """``sent`` with each catalog table the run's message listed, ``offered`` with its catalog ``id``, at least
    ``structure`` and its accepted descriptions counted; the table a staged Read from Catalog step reads is marked
    ``chosen``, and one the message did not list is a chosen source of its own."""
    from flowfile_core.ai.chart_routes import table_source

    went = run.one_call_menu if run.path == "one_call" else bool(session.catalog_menu)
    samples_went = run.one_call_samples if run.path == "one_call" else True
    offered = session.catalog_offered if went else []
    read = {
        a["settings"].get("catalog_table_id"): a["settings"]
        for a in (diff_payload or {}).get("additions") or []
        if a.get("node_type") == "catalog_reader" and isinstance(a.get("settings"), dict)
    }
    any_sampled = False
    for table in offered:
        sampled = int(table.get("rows_sampled") or 0) if samples_went else 0
        if sampled > 0:
            any_sampled = True
        entry = {
            **table_source(table["qualified_name"], len(table["columns"]), 0),
            "rows_sampled": sampled,
            "offered": True,
            "id": table["id"],
            **({"virtual": True} if table.get("virtual") else {}),
        }
        sent.sources.append({**entry, "chosen": True} if table["id"] in read else entry)
    listed = {table["id"] for table in offered}
    for table_id, settings in read.items():
        if table_id is not None and table_id not in listed and settings.get("catalog_full_table_name"):
            chosen = table_source(settings["catalog_full_table_name"], 0, 0)
            sent.sources.append({**chosen, "chosen": True, "id": table_id})
    if not offered:
        return
    if any_sampled:
        sent.level = "values"
    elif sent.level == "nothing":
        sent.level = "structure"
    if described := sum(1 for table in offered if table.get("description")):
        sent.facts["descriptions"] = sent.facts.get("descriptions", 0) + described


async def _take_catalog_menu(
    db: Session,
    session: sessions.AgentSession,
    user: Any,
    question: str | None,
    *,
    table_ids: Sequence[int] | None = None,
    flow: Any = None,
) -> None:
    """The catalog tables a run may add for ``question`` (the person's own words) and any explicitly named
    ``table_ids`` on the session, each a table the person may read (``agent_menu`` reads as them); one that fails
    to build is logged and the run goes on without. On a ``flow`` that already has steps only the tables the
    question names and the ``table_ids`` are listed: such a run mostly changes a step, and tables found for a
    column's name only filled its prompt and its "Looked at 6 tables" line. The schemas the person may write a new
    table to are taken with them (``session.catalog_schemas``)."""
    session.catalog_menu, session.catalog_offered = None, []
    try:
        schemas = await asyncio.to_thread(catalog_targets.writable_schemas, db, user)
        session.catalog_schemas = [schema.name for schema in schemas]
        session.no_catalog_schema = None if schemas else catalog_targets.why_none()
    except Exception:  # noqa: BLE001
        logger.warning("agent: no catalog schemas were listed for session %s", session.session_id[:8], exc_info=True)
        session.catalog_schemas = []
    pinned = [tid for tid in (table_ids or ()) if tid > 0]
    if not (question or "").strip() and not pinned:
        return
    try:
        menu = await asyncio.to_thread(
            agent_menu,
            db,
            user,
            question or "",
            flow_id=session.flow_id,
            kept=list(session.kept_columns),
            table_ids=pinned,
            send_values=session.send_values,
            named_only=bool(getattr(flow, "nodes", None)),
        )
    except Exception:  # noqa: BLE001
        logger.warning("agent: no catalog tables were listed for session %s", session.session_id[:8], exc_info=True)
        return
    session.catalog_menu = menu.text or None
    session.catalog_offered = menu.tables


async def _chat_for(db: Session, session: sessions.AgentSession, flow, turns: Sequence[ChatTurn]) -> list[ChatTurn]:
    """The earlier chat turns the model that answers may read (:func:`turns_that_may_go`), no reply naming a column
    kept from AI in the flow or in a catalog table the run was given or offered."""
    tables = {*session.catalog_table_ids, *(table["id"] for table in session.catalog_offered)}
    kept = await asyncio.to_thread(kept_columns, db, flow, session.user_id, tables)
    chat = turns_that_may_go(turns, session.send_values, kept)
    session.chat_values = session.chat_values or any(holds_values(turn) for turn in chat)
    return chat


def _unseen(turns: Sequence[ChatTurn], chat: Sequence[ChatTurn]) -> bool:
    """Whether ``turns`` held something that ``chat``, the turns that may go, does not show: a reply that may not go,
    or an answer the app showed on a card, of which only the app's line is sent."""
    return len(chat) < len(turns) or any(t.role == "assistant" and t.content in APP_LINES for t in chat)


async def _open_run(
    user_id: int,
    session: sessions.AgentSession,
    provider: Provider,
    action: str,
    prompt: str | None,
    flow,
    send_values: bool | None = None,
    asked: str | None = None,
) -> Opened | None:
    """Open the run's record; its request keeps the person's last message, never the chat turns it was asked after,
    the person's own words as its ``question`` when the start sent them (``asked``), and the flow's name."""
    request = {
        "prompt": _latest_message(prompt) if prompt else prompt,
        "action": action,
        "surface": session.surface,
        "flow_id": session.flow_id,
        "session_id": session.session_id,
        "send_values": send_values,
    }
    if asked and asked.strip():
        request["question"] = asked.strip()
    return await asyncio.to_thread(
        open_record,
        owner_id=user_id,
        kind="agent",
        request=request,
        provider=provider,
        flow_id=session.flow_id,
        flow=flow,
    )


async def _recorded_run(
    events: AsyncIterator[PlannerEvent],
    *,
    opened: Opened | None,
    session: sessions.AgentSession,
    flow,
    usage: record.Usage,
    run: _Run | None = None,
) -> AsyncIterator[PlannerEvent]:
    """The run's events, its record ended by the event that ends the run.

    The record holds the staged change's ``diff_id`` before the closing event goes out, so accepting or rejecting it
    is noted on the row; ``record_id`` rides on the closing event, with the path and, after a fall-back, its reason.
    """
    run = run or _Run()
    had_nodes = bool(flow.nodes)
    ended = False
    try:
        async for event in events:
            if not ended and event.event in _RUN_ENDS:
                ended = True
                event = await _end_run(event, opened, session, flow, had_nodes, usage, run)
            yield event
    finally:
        if not ended:
            fail_record(opened, "stopped", "The run ended before it finished.")


async def _end_run(
    event: PlannerEvent,
    opened: Opened | None,
    session: sessions.AgentSession,
    flow,
    had_nodes: bool,
    usage: record.Usage,
    run: _Run,
) -> PlannerEvent:
    payload: dict[str, Any] = dict(event.payload)
    if event.event in ("complete", "awaiting_user_input"):
        diff_id = payload.get("diff_id")
        state = {
            "session_id": session.session_id,
            "surface": session.surface,
            "op_count": payload.get("op_count", 0),
            "applied": len(session.applied_results),
            "stopped_early": bool(payload.get("stopped_early")),
            "question": event.event == "awaiting_user_input",
        }
        if run.reason is not None:
            payload["fallback_reason"] = run.reason
            payload.setdefault("path", "staged")
        if session.surface == "agent_staged" or run.reason is not None:
            state["path"] = run.path or "staged"
            if run.reason is not None:
                state["fallback_reason"] = run.reason
        if diff_id and (steps := staged_steps(payload.get("diff_payload"))) is not None:
            state["steps"] = steps
        sent = _run_sent(flow, session, had_nodes, usage, run, payload.get("diff_payload")).for_provider(
            session.provider_name
        )
        await asyncio.to_thread(
            close_record,
            opened,
            outcome="proposed" if diff_id else "answered",
            sent=sent,
            usage=usage,
            state=state,
            diff_id=diff_id,
        )
        payload["record_id"] = opened.uuid if opened is not None else None
        payload["sent"] = sent.as_dict()
        return event.model_copy(update={"payload": payload})
    if event.event == "error":
        failed = ("agent_error", str(payload.get("message") or "The agent stopped."))
    elif event.event == "abort":
        failed = ("aborted", "The run was stopped.")
    else:
        failed = ("paused", f"The run paused ({payload.get('reason') or 'paused'}).")
    await asyncio.to_thread(fail_record, opened, *failed)
    return event


def _resolve_flow(flow_id: int, user_id: int):
    flow = flow_file_handler.get_flow(flow_id, user_id)
    if flow is None:
        raise HTTPException(status_code=404, detail=f"Flow {flow_id} not found")
    return flow


async def _take_data_rule(
    db: Session,
    session: sessions.AgentSession,
    flow,
    send_values: bool | None,
    provider: Provider,
    added: Message | None = None,
    *,
    user: Any = None,
    question: str | None = None,
) -> bool:
    """The person's switch and the columns kept back from AI as they are now, on the session and in the flow
    message it already holds, before a follow-up or a resume runs. With ``question`` (a typed follow-up) the catalog
    tables the run may add are listed again for it, as ``user`` may read them.

    ``session.send_values`` is the answer of :func:`may_send_values` for the model that answers. When values went
    before and may not now, whatever the reason (the switch, the server, the model), the session starts over: its
    request becomes the person's own message without the chat turns it was asked after, its history the flow message
    rebuilt under the rule plus ``added``, the follow-up just put in, so no earlier tool reply, sample row or chat
    turn goes again. The plan stays. A column kept back since the messages were built starts the session over the
    same way, since earlier tool replies may name it or hold its values. Returns whether the session started over."""
    allowed_before = session.send_values
    kept_before = set(session.kept_columns)
    session.send_values = may_send_values(send_values, provider)
    session.samples_mode = "regex" if session.send_values else "off"
    session.kept_columns = sorted(await asyncio.to_thread(kept_columns, db, flow, session.user_id))
    newly_kept = bool(set(session.kept_columns) - kept_before)
    if question is not None:
        await _take_catalog_menu(db, session, user, question, table_ids=session.catalog_table_ids, flow=flow)
    elif session.send_values != allowed_before and session.catalog_table_ids:
        if user is not None:
            await _take_catalog_menu(
                db, session, user, _latest_message(session.user_prompt), table_ids=session.catalog_table_ids, flow=flow
            )
        elif not session.send_values:
            # the list may hold sample values and cannot be built again without the person
            session.catalog_menu, session.catalog_offered = None, []
    if (allowed_before and not session.send_values) or newly_kept:
        session.user_prompt = _latest_message(session.user_prompt)
        session.chat_values = False
        session.later_requests = {}
        session.source_facts_text = ""  # it may quote values, or a column kept back since
        session.rows_observed, session.staged_sources = 0, {}  # those replies are gone
        session.shown_sources, session.shown_files = [], {}
        if session.messages:
            rebuilt = await asyncio.to_thread(_build_initial_messages, flow, session)
            session.messages = [*rebuilt, *([added] if added is not None else [])]
        return True
    if len(session.messages) >= 2 and session.messages[1].role == "user":
        rebuilt = await asyncio.to_thread(_build_initial_messages, flow, session)
        session.messages[1] = rebuilt[1]
    return False


def _to_state_response(session: sessions.AgentSession) -> AgentStateResponse:
    return AgentStateResponse(
        session_id=session.session_id,
        flow_id=session.flow_id,
        status=session.status,
        surface=session.surface,
        samples_mode=session.samples_mode,
        step_count=session.step_count,
        max_steps=session.max_steps,
        staged_count=len(session.staged_results),
        diff_id=session.diff_id,
        rationale=session.rationale,
        pause_reason=session.pause_reason,
        drift_detail=session.drift_detail,
        stage=session.stage,
        picked_op_kind=session.picked_op_kind,
        picked_node_type=session.picked_node_type,
        created_at=session.created_at.isoformat(),
        updated_at=session.updated_at.isoformat(),
    )


def _looks_cold_started(session: sessions.AgentSession) -> bool:
    """Heuristic: a ``running`` session whose disk file is older than its
    in-process LRU mirror would be is cold.

    The disk repo's ``get`` fills the LRU on read, so by the time we get
    here the LRU is warm. The signal we actually care about is *"was this
    LRU entry hydrated from disk on this same call?"* — which we approximate
    by inspecting the disk repo type. If the repo is in-memory, an entry
    being absent triggers ``get_session`` to return ``None``; we never get
    here. If the repo is disk-backed and ``get_session`` returned a session,
    we know it came from disk OR cache. There's no cheap way to disambiguate
    without instrumenting the repo, so we conservatively flip on every read
    of a ``running`` session whose ``updated_at`` is more than the
    keepalive interval old (15s). Live planner runs touch ``updated_at``
    much more often than that.
    """
    repo = sessions.get_session_repo()
    repo_kind = type(repo).__name__
    if repo_kind != "DiskSessionRepository":
        return False

    now = datetime.now(UTC)
    delta = (now - session.updated_at).total_seconds()
    # KEEPALIVE_INTERVAL_SECONDS is 15s; any live session would have been
    # touched at least once in that window (planner step boundaries +
    # checkpoint hook). Three-window grace = 45s is generous enough that
    # a tiny in-flight delay never trips the flip during a real run.
    return delta > 45.0


# Routes


@router.post("/agent/start", tags=["ai"])
async def agent_start(
    body: AgentStartRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Open a planner session and stream events as SSE.

    Errors before the stream opens:

    * ``404`` — unknown provider; missing flow.
    * ``409`` — provider not configured.
    * ``422`` — ``surface="agent_complex"`` on a ``supports_tools=False``
      provider; session_id collision with one of the caller's own sessions
      (another person's answers 404, as every session route does).
    """

    # The local model can't drive the tool-calling planner (no function
    # calling on a small CPU model). Reject it explicitly with a 422 that
    # points at the right affordance — the frontend already never sends it,
    # so this is defense-in-depth + a clear API error.
    if body.provider == LOCAL_PROVIDER_ID:
        raise HTTPException(
            status_code=422,
            detail=(
                "The local model can't run the agent (no tool-calling). "
                "Use 'Generate flow' for one-shot building, or pick a "
                "cloud provider for the agent."
            ),
        )
    flow = _resolve_flow(body.flow_id, current_user.id)

    provider = _agent_provider(db, current_user.id, body.provider, body.model, body.surface)

    if not getattr(provider, "supports_tools", False):
        raise HTTPException(
            status_code=422,
            detail=(
                f"Provider {provider.name!r} does not support tool-calling, which the "
                "planner requires. Switch to a tool-capable provider/model."
            ),
        )

    if body.session_id is not None and (taken := sessions.get_session(body.session_id)) is not None:
        if taken.user_id != current_user.id:
            raise HTTPException(status_code=404, detail=f"Unknown session_id {body.session_id!r}")
        raise HTTPException(
            status_code=422,
            detail=f"session_id {body.session_id!r} already in use",
        )

    snapshot = sessions.capture_graph_snapshot(flow)
    values = may_send_values(body.send_values, provider)
    session_kwargs = {
        "flow_id": body.flow_id,
        "user_id": current_user.id,
        "user_prompt": body.prompt,
        "surface": body.surface,
        # rows a run left in memory go with the flow's context whenever values may go
        "samples_mode": "regex" if values else body.samples_mode,
        "send_values": values,
        "kept_columns": sorted(await asyncio.to_thread(kept_columns, db, flow, current_user.id)),
        "provider_name": provider.name,
        "model_name": body.model,
        "snapshot": snapshot,
        "selected_node_ids": list(body.selected_node_ids or []),
        "adds_only": body.adds_only,
        "own_words": body.asked or _latest_message(body.prompt),
        "catalog_table_ids": [tid for tid in (body.table_ids or ()) if tid > 0],
    }
    if body.max_steps is not None:
        session_kwargs["max_steps"] = body.max_steps
        session_kwargs["max_steps_explicit"] = True
    if body.session_id is not None:
        session_kwargs["session_id"] = body.session_id
    if body.skip_plan:
        session_kwargs["stage"] = "classify"
    if body.verify_plan_completion:
        session_kwargs["verify_plan_completion"] = True
    session = sessions.AgentSession(**session_kwargs)
    await _take_catalog_menu(
        db,
        session,
        current_user,
        body.asked or _latest_message(body.prompt),
        table_ids=body.table_ids,
        flow=flow,
    )
    chat = await _chat_for(db, session, flow, body.history)
    session.user_prompt = agent_prompt(body.prompt, chat, _unseen(body.history, chat))
    session.later_requests = {1: later_request(body.prompt, chat, _unseen(body.history, chat))}
    session.chat_length = len(body.history)
    sessions.register_session(session)

    # One structured INFO line per session start. Pairs with the
    # ``planner.staged session=…`` lines emitted on each stage
    # transition, so a single ``grep agent\\.`` against the core's
    # stderr/log file reconstructs every session's surface + provider +
    # model + the full state-machine trajectory without parsing the
    # JSONL prompt log.
    logger.info(
        "agent.start session=%s flow=%s surface=%s provider=%s model=%s",
        session.session_id[:8],
        body.flow_id,
        body.surface,
        provider.name,
        getattr(provider, "model", None),
    )
    opened = await _open_run(
        current_user.id, session, provider, "start", body.prompt, flow, body.send_values, asked=body.asked
    )
    usage = record.Usage()
    run = _Run()
    events = _agent_events(
        session=session,
        flow=flow,
        provider=provider,
        max_tokens=body.max_tokens,
        max_retries_per_step=body.max_retries_per_step,
        usage=usage,
        run=run,
    )
    sse = planner_events_sse(
        _recorded_run(events, opened=opened, session=session, flow=flow, usage=usage, run=run),
        session_id=session.session_id,
        step_count_getter=lambda: session.step_count,
        replay_buffer=default_replay_buffer(),
        flow_id=session.flow_id,
    )
    return make_streaming_response(sse)


@router.post("/agent/{session_id}/resume", tags=["ai"])
async def agent_resume(
    session_id: sessions.SessionId,
    body: AgentResumeRequest,
    request: Request,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Resume a paused session (drift OR cold-start ``paused_user_action``).

    * ``action="continue"`` re-snapshots the graph and streams the rest
      of the planner's events as SSE (mirrors ``/start``). When the
      request carries a ``Last-Event-ID`` header, buffered SSE frames
      newer than the cursor are flushed to the client *before* the live
      planner stream resumes.
    * ``action="discard"`` pops the session, returns JSON. Any staged
      diff that was registered before the pause stays — the user can
      still reject it via the ``/ai/diff/{id}/reject`` route.

    Resumable statuses: ``paused_drift`` and ``paused_user_action``
    (cold-start). Other statuses → 409.

    ``send_values`` is the person's switch as it is now; a resumed run takes it, and the columns kept back from AI,
    instead of what the start had (a body without it sends no values).

    Errors:

    * ``404`` — unknown session (or owned by a different user).
    * ``409`` — session not in a resumable paused state.
    """
    session = sessions.get_session(session_id, user_id=current_user.id)
    if session is None:
        raise HTTPException(status_code=404, detail=f"Unknown session_id {session_id!r}")
    if session.status not in ("paused_drift", "paused_user_action"):
        raise HTTPException(
            status_code=409,
            detail=f"session {session_id} is not paused (status={session.status!r})",
        )

    if body.action == "discard":
        sessions.pop_session(session_id, user_id=current_user.id)
        return AgentDiscardResponse(session_id=session_id)

    # continue
    flow = _resolve_flow(session.flow_id, current_user.id)
    # The provider and model the run started with, so a resumed run uses the same tool-capable model.
    provider = _agent_provider(db, current_user.id, session.provider_name, session.model_name, session.surface)

    last_event_id = request.headers.get("last-event-id")

    await _take_data_rule(db, session, flow, body.send_values, provider, user=current_user)
    opened = await _open_run(current_user.id, session, provider, "resume", session.user_prompt, flow, body.send_values)
    usage = record.Usage()
    events = run_planner_session(session=session, flow=flow, provider=provider, usage=usage)
    sse = planner_events_sse(
        _recorded_run(events, opened=opened, session=session, flow=flow, usage=usage),
        session_id=session.session_id,
        step_count_getter=lambda: session.step_count,
        replay_buffer=default_replay_buffer(),
        flow_id=session.flow_id,
        replay_after_event_id=last_event_id,
    )
    return make_streaming_response(sse)


@router.post("/agent/{session_id}/followup", tags=["ai"])
async def agent_followup(
    session_id: sessions.SessionId,
    body: AgentFollowupRequest,
    request: Request,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Re-enter a completed planner session with a synthetic followup.

    Distinct from ``/resume`` (which targets ``paused_drift`` /
    ``paused_user_action``): ``/followup`` targets ``completed`` and
    ``awaiting_user_input`` so the user can keep the conversation going
    after a diff reject, a clarifying-question turn, or a no-ops
    completion. The route:

    1. Validates the session is in a followup-resumable state.
    2. Re-resolves the original provider / model the session was opened
       with (so a token-budget bump or surface-flip won't change the
       resumed run's model).
    3. Calls :func:`inject_followup_message` to append the synthetic
       ``role="user"`` turn (rejection note or user message text).
    4. Calls :func:`run_planner_session` — the planner's followup-resume
       entry path drops the previous diff bookkeeping, re-snapshots the
       graph, and re-enters the loop with the appended message.

    A session the one-call path served (``session.path``) holds no planner messages: its follow-up becomes the
    run's request (:func:`_restart_request`) and goes through the same path choice as a start. Every other session
    follows up on the staged agent with its own messages, plus what was said in the chat since its last run
    (:func:`memory.said_since`).

    Reuses the same SSE event types as ``/start`` / ``/resume`` so frontend
    consumers need no new handlers. ``send_values`` is taken as ``/resume``
    takes it.

    Errors:

    * ``404`` — unknown session (or owned by a different user).
    * ``409`` — session not in a followup-resumable state OR provider
      not configured.
    * ``422`` — Pydantic validation; ``user_message`` action with empty /
      missing ``message``.
    """
    session = sessions.get_session(session_id, user_id=current_user.id)
    if session is None:
        raise HTTPException(status_code=404, detail=f"Unknown session_id {session_id!r}")
    if session.status not in ("completed", "awaiting_user_input"):
        raise HTTPException(
            status_code=409,
            detail=(
                f"session {session_id} is not followup-resumable "
                f"(status={session.status!r}); only completed / awaiting_user_input accepted"
            ),
        )

    flow = _resolve_flow(session.flow_id, current_user.id)

    # The provider and model the session was opened with, as /resume does.
    provider = _agent_provider(db, current_user.id, session.provider_name, session.model_name, session.surface)

    restarted = session.path == "one_call"
    if restarted and body.action == "rejected_diff" and not (body.message or "").strip():
        return _end_at_rejection(session)
    added = None
    since = said_since(body.history, session.last_rejection or session.own_words or "", session.chat_length)
    try:
        if restarted:
            _restart_request(session, flow, body)
        else:
            added = inject_followup_message(
                session,
                action=body.action,
                message=body.message,
                rejected_diff_id=body.rejected_diff_id,
                typed=body.asked,
            )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    question = body.message if body.action == "user_message" else None
    if question is not None:
        session.needed_steps = []  # a new message may need any step; a rejection is about the same request
        session.source_facts_text = ""  # the sources may have changed since they were read
        if body.selected_node_ids is not None:
            session.selected_node_ids = body.selected_node_ids
        if body.table_ids:
            session.catalog_table_ids = body.table_ids
    started_over = await _take_data_rule(
        db, session, flow, body.send_values, provider, added, user=current_user, question=question
    )
    if restarted and (question is not None or body.history):
        session.chat_values = False
        chat = await _chat_for(db, session, flow, body.history)
        session.later_requests = {1: later_request(session.user_prompt, chat, _unseen(body.history, chat))}
        session.user_prompt = agent_prompt(session.user_prompt, chat, _unseen(body.history, chat))
    elif not restarted:
        added = session.messages[-1]
        said = body.history if started_over else since
        chat = await _chat_for(db, session, flow, said)
        unseen = _unseen(said, chat)
        later = later_request(added.content, chat, unseen, since=not started_over)
        session.later_requests[len(session.messages) - 1] = later
        added.content = (agent_prompt if started_over else follow_up_prompt)(added.content, chat, unseen)
    session.chat_length = len(body.history)
    session.last_rejection = f"[Rejected] {(body.message or '').strip()}" if question is None else None

    # Persist the updated message history before the SSE generator opens —
    # if the SSE client disconnects mid-stream, the followup turn is
    # already on disk so a subsequent /resume sees it.
    try:
        sessions.register_session(session)
    except Exception:
        logger.exception("agent_followup: session checkpoint failed for session=%s", session_id)

    last_event_id = request.headers.get("last-event-id")

    opened = await _open_run(
        current_user.id, session, provider, body.action, body.message, flow, body.send_values, asked=body.asked
    )
    usage = record.Usage()
    run = _Run()
    events = _agent_events(
        session=session,
        flow=flow,
        provider=provider,
        max_tokens=DEFAULT_MAX_TOKENS,
        max_retries_per_step=DEFAULT_MAX_RETRIES_PER_STEP,
        usage=usage,
        run=run,
        one_call_allowed=restarted,
    )
    sse = planner_events_sse(
        _recorded_run(events, opened=opened, session=session, flow=flow, usage=usage, run=run),
        session_id=session.session_id,
        step_count_getter=lambda: session.step_count,
        replay_buffer=default_replay_buffer(),
        flow_id=session.flow_id,
        replay_after_event_id=last_event_id,
    )
    return make_streaming_response(sse)


def _end_at_rejection(session: sessions.AgentSession):
    """A rejection with no reason ends the run: asked again with nothing new, the model would stage the same change."""
    session.diff_id = None
    session.rationale = None
    session.status = "completed"
    session.touch()
    try:
        sessions.register_session(session)
    except Exception:
        logger.exception("agent_followup: session checkpoint failed for session=%s", session.session_id)

    async def events() -> AsyncIterator[PlannerEvent]:
        yield PlannerEvent(
            event="complete",
            payload={
                "session_id": session.session_id,
                "diff_id": None,
                "op_count": 0,
                "rationale": "The change was rejected with no reason given, so nothing more was proposed.",
                "diff_payload": None,
                "stopped_early": False,
                "applied": [],
                "path": "one_call",
                "ended_at_rejection": True,
            },
        )

    return make_streaming_response(
        planner_events_sse(
            events(),
            session_id=session.session_id,
            step_count_getter=lambda: session.step_count,
            flow_id=session.flow_id,
        )
    )


def _restart_request(session: sessions.AgentSession, flow, body: AgentFollowupRequest) -> None:
    """A follow-up of a run the one-call path served: the person's message, or after a rejected change the first
    request and their reason, becomes the run's request, on a fresh snapshot with no change staged."""
    if body.action == "user_message":
        request = (body.message or "").strip()
        if not request:
            raise ValueError("user_message followup requires a non-empty message")
        session.adds_only = False
        session.take_typed((body.asked or "").strip() or request)
    else:
        note = (body.message or "").strip().rstrip(".") or "none given"
        # The chat goes before the request again when the follow-up brings it, never after it.
        first = _latest_message(session.user_prompt) if body.history else session.user_prompt
        request = (
            f"{first}\n\nThe person rejected the last proposed change. Their reason: {note}. "
            "Propose a different change."
        )
    session.user_prompt = request
    session.later_requests = {}
    session.snapshot = sessions.capture_graph_snapshot(flow)
    session.diff_id = None
    session.rationale = None
    session.status = "running"
    session.touch()


@router.post("/agent/{session_id}/abort", tags=["ai"])
async def agent_abort(
    session_id: sessions.SessionId,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),  # noqa: ARG001 — gate / consistency with sibling routes
):
    """Flip a running session to ``aborted``.

    Idempotent: aborting an already-completed/aborted session returns 200
    with the recorded final state. The in-flight generator's next loop
    iteration sees ``status == "aborted"`` and yields an ``abort`` event
    before exiting cleanly.

    Errors:

    * ``404`` — unknown session (or owned by a different user).
    """
    session = sessions.get_session(session_id, user_id=current_user.id)
    if session is None:
        raise HTTPException(status_code=404, detail=f"Unknown session_id {session_id!r}")

    if session.status not in ("completed", "aborted", "failed"):
        session.status = "aborted"
        session.touch()

    return AgentAbortResponse(
        session_id=session_id,
        partial_diff_id=session.diff_id,
    )


@router.get("/agent/{session_id}", tags=["ai"])
async def agent_state(
    session_id: sessions.SessionId,
    current_user=Depends(get_current_active_user),
) -> AgentStateResponse:
    """Public snapshot of an in-flight or terminal session.

    Excludes the internal ``messages`` list (potentially redactable
    content) and the ``GraphSnapshot`` (large, internal). Returns 404 for
    unknown / cross-user sessions to avoid existence-leak.

    Cold-start hydration: when the read pulls a ``running`` session
    from disk (no in-memory mirror in the disk repo's LRU cache), the
    previous SSE generator is dead — there's no live process serving it.
    We flip the status to ``paused_user_action`` and re-persist before
    returning so the frontend renders the resume-prompt UI rather than
    "still streaming…".
    """
    session = sessions.get_session(session_id, user_id=current_user.id)
    if session is None:
        raise HTTPException(status_code=404, detail=f"Unknown session_id {session_id!r}")

    if session.status == "running" and _looks_cold_started(session):
        session.status = "paused_user_action"
        session.pause_reason = "cold_start"
        session.touch()
        try:
            sessions.register_session(session)
        except Exception:
            logger.exception(
                "agent_state: cold-start status flip persistence failed for session=%s",
                session_id,
            )

    return _to_state_response(session)


__all__ = [
    "AgentAbortResponse",
    "AgentDiscardResponse",
    "AgentFollowupRequest",
    "AgentResumeRequest",
    "AgentStartRequest",
    "AgentStateResponse",
    "router",
]
