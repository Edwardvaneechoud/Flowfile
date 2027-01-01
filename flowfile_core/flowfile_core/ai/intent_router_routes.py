"""HTTP route for chat → agent auto-promotion.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
this through the parent ``ai_router``.

The frontend's chat ``sendMessage`` calls ``POST /ai/route`` *before*
dispatching to ``/ai/chat/stream`` whenever the manual Agent toggle
is off and auto-promote is on. The verdict in the response
(``"chat"``, ``"agent"`` or ``"ask"``) tells the frontend which backend surface
to dispatch to; a browser that knows only ``"agent"`` reads the rest as chat.
When the request says no flow is open, a sure ``build`` returns ``"agent"``
(``kind`` stays ``build``, with ``follow`` when the model read it as building
what the conversation described, always for the regex fast path's bare
confirmation), so the browser opens a new draft flow and runs the staged agent
there. ``"ask"`` is a question the data answers, with ``follow`` when it changes
the data answer just given or only makes sense with the conversation just before
it. Both hold in every mode. The model is
told whether a flow is open and how many tables are in context and, when the
request says (``steps_addable``), whether steps can be added to that flow there,
nothing else; these facts go in the app's note just before the message, and the instructions are those that can apply
there (``intent_router.system_prompt``).
With ``page`` (the page's route name and up to eight references, a kind and an
id each) it is also told the page and how many things of each kind are in view,
never a name or an id; on the Designer's page, ``selected_nodes`` (a count) says how
many nodes are selected. ``profile`` is true only with ``"ask"``, when the message
asks what a table or file in view holds as a whole. ``catalog`` (a question about
which data there is), ``dashboard`` (a request for a dashboard, or whether or how
one can be made) and ``node`` (a request, read very sure, for a custom node to be
built) come only with ``"chat"``. ``kind`` is ``"undo"`` (verdict ``"chat"``) when the
message asks, sure enough, to take back the open flow's last change as a whole: the
browser then offers its own Undo and calls no model. ``kind`` is ``"run"`` (verdict
``"chat"``) when the message orders, sure enough, the open flow to be run now, and
``"mode"`` when it only orders how the flow runs from now on; ``execution_mode``
(``"Development"`` or ``"Performance"``) is the mode either names, null for a run that
names none. The browser then asks the person whether it may run the flow, or sets the
mode, and calls no model; core starts no run here. Without an open flow, on another
page than the Designer or read unsure each of the three is ``"chat"``, and a run or a
mode is never read from the on-device model, which is not given their rule. The router waits longer
until a provider has answered once in this process (``intent_router.time_limit``).

Provider resolution is :func:`flowfile_core.ai.call.resolve`, so BYOK
rows + env-var fallback + surface-keyed model defaults are honoured the
same way the other single-shot surfaces do. The classifier runs at the
``intent_classifier`` surface (Haiku-class on every provider that maps
it) — see :data:`flowfile_core.ai.intent_router.SURFACE`. Dedicated
surface key (not borrowing ``settings_autocomplete``) so audit log
filtering and future model tuning treat the two as independent.

Each request writes one AI record (``ai/record.py``, kind ``intent``) once
the answer has gone, as the cron route does, and answers its id as
``record_id``. It keeps the message as the model was given it: one too long for
the on-device model's window goes without its middle and says so in its own text
(``memory.without_middle``). Unless ``send_values`` and the server allow data values
(``data_rule.may_send_values``), only the person's own earlier turns go,
with the app's own fixed lines for a card (``data_rule.APP_LINES``, which carry
no value; ``data_rule.turns_that_may_go``, the rule the assistant's ask applies
to its turns too); the record's level is ``values`` when an earlier reply other
than those lines went, else ``nothing``.

Failure modes:

* ``404`` — unknown provider name.
* ``409`` — ``AI_NOT_SET_UP``: the provider named cannot answer.
* ``422`` — Pydantic validation (empty ``message``, etc.).
* ``503`` — ``FEATURE_FLAG_AI`` off (inherited from the parent
  router-level dependency).

Crucially, the *classifier itself* never raises out of the route —
:func:`classify_intent` collapses every internal failure to a
``kind="chat"`` fallback so the chat dispatch path always works. The
route therefore returns a 200 with ``verdict="chat"`` even when the
classifier timed out / parse-failed; the audit log records the failure
mode for post-launch tuning.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import replace
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends
from pydantic import BaseModel, BeforeValidator, Field
from sqlalchemy.orm import Session

from flowfile_core.ai import audit, record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.context.page import PageContext
from flowfile_core.ai.data_rule import holds_values, kept_in_open_flows, may_send_values, turns_that_may_go
from flowfile_core.ai.intent_router import (
    SURFACE,
    ExecutionMode,
    IntentClassification,
    RouteVerdict,
    classify_intent,
    is_catalog_question,
    is_dashboard_question,
    is_data_question,
    is_mode_request,
    is_node_request,
    is_run_request,
    is_undo_request,
    message_preview,
    now_ms,
    page_line,
    time_limit,
    verdict_for,
)
from flowfile_core.ai.memory import ChatTurn, Turn, newest_turns
from flowfile_core.ai.place_record import write_after
from flowfile_core.ai.providers.local import is_on_device
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

logger = logging.getLogger(__name__)

router = APIRouter()


# Tool-name marker for the audit row. ``internal.*`` mirrors the
# planner's ``internal.staged_drop_on_resume`` convention — it's
# not a user-callable tool, just a typed audit row.
_AUDIT_TOOL_NAME = "internal.intent_classification"

# Synthetic session_id prefix for the audit row. Each classify call
# mints a fresh id (the chat surface doesn't have a long-lived
# session yet). Using ``intent_router/`` as a static prefix keeps
# audit-log queries filterable by tool_name *or* prefix.
_AUDIT_SESSION_PREFIX = "intent_router"


class ChatHistoryEntry(ChatTurn):
    """One prior turn the classifier sees as conversation context.

    System messages are intentionally excluded — the classifier injects its
    own system prompt, and a stale chat-side system message would just
    compete with it.
    """

    content: str = Field(min_length=1)


class RouteRequest(BaseModel):
    """Body for ``POST /ai/route``. ``send_values`` left out means no values, so no earlier assistant turn is sent
    but the app's own fixed lines (:data:`APP_LINES`)."""

    message: str = Field(min_length=1, max_length=10_000)
    provider: str | None = Field(default=None, min_length=1)  # None → first configured, else on-device
    model: str | None = None
    history: Annotated[list[ChatHistoryEntry], BeforeValidator(newest_turns)] | None = None
    send_values: bool | None = None
    has_flow: bool | None = None  # None: not said, as before
    sources_in_context: int = Field(default=0, ge=0)
    files_in_context: int = Field(default=0, ge=0)
    flow_output_available: bool = False
    page: PageContext | None = None  # the chat's own page shape; only the kinds of its refs reach the model
    selected_nodes: int = Field(default=0, ge=0)  # how many nodes are selected in the Designer, a count only
    steps_addable: bool | None = None  # whether the agent can add steps to the open flow here; None: not said


class RouteResponse(BaseModel):
    """Verdict for the frontend to dispatch on.

    The frontend dispatches to ``/ai/agent/start`` on
    ``verdict="agent"`` and to ``/ai/chat/stream`` on
    ``verdict="chat"``. ``kind`` / ``confidence`` are surfaced for
    telemetry and the optional banner copy; ``reason`` is the
    one-sentence rationale shown in the *"Switched to Agent mode —
    \\<reason\\>"* banner. ``record_id`` names the AI record, written once the answer has gone.
    ``verdict="agent"`` with ``kind="build"`` and ``has_flow=False`` is a request to build as a new flow while no
    flow is open (``follow`` is kept there when it asks to build what the conversation described rather than what it
    says itself).
    ``follow`` is otherwise true only with ``verdict="ask"``, when the message changes the data answer just given, or
    only makes sense with the conversation just before it.
    ``profile`` is true only with ``verdict="ask"``, when the message asks what a table or file in view holds.
    ``data_question`` says the model read the message as a question the data answers, sure enough to act on, also
    where no ask is answered (a server), so the browser can hand it to the agent in a flow.
    ``catalog`` is true when the model read a question about which data there is, which the chat answers from the
    catalog; ``dashboard`` when it read a request for a dashboard, or whether or how one can be made, under whose reply
    the browser offers the dashboard builder. Either comes only with ``verdict="chat"``, never both.
    ``node`` is true when the model read, very sure, a request for a custom node to be built; the browser then
    asks whether to build it in the Node Designer in place of a written reply. Only with ``verdict="chat"``;
    ``follow`` beside it says the message is a bare yes to that question, not a request of its own.
    ``kind="undo"`` asks to take back the open flow's last change: the browser shows its own Undo. Only with
    ``verdict="chat"`` and an open flow; a message read so where it does not apply is answered as ``chat``.
    ``kind="run"`` orders the open flow to be run now, and ``kind="mode"`` only how it runs from now on, by the same
    conditions; ``execution_mode`` is the mode either names, ``None`` with any other kind and for a run that names
    none. The browser asks the person before it runs the flow; this route starts no run and changes no setting.
    """

    verdict: RouteVerdict
    kind: str
    confidence: float
    reason: str
    latency_ms: int
    record_id: str | None = None
    follow: bool = False
    profile: bool = False
    data_question: bool = False
    catalog: bool = False
    dashboard: bool = False
    node: bool = False
    execution_mode: ExecutionMode | None = None


def _acts_on_flow(
    classification: IntentClassification, has_flow: bool | None, page_name: str | None, runs: bool
) -> bool:
    """Whether a message read as ``undo``, ``run`` or ``mode`` is one the browser can carry out: read sure enough,
    with a flow open, on the Designer's page or with no page said; a run or a mode only where ``runs``, which is
    false for the on-device model, whose instructions hold neither kind."""
    asked = is_undo_request(classification, has_flow=has_flow) or (
        runs
        and (is_run_request(classification, has_flow=has_flow) or is_mode_request(classification, has_flow=has_flow))
    )
    return asked and page_name in (None, "designer")


def _emit_audit(
    *,
    user_id: int,
    classification: IntentClassification,
    verdict: RouteVerdict,
    message: str,
    latency_ms: int,
    provider_name: str,
    model_name: str | None,
) -> None:
    """Persist a single ``auto_promotion_classified`` audit row.

    Audit emission is best-effort — the route must keep working even if
    the audit DB is briefly unavailable. Mirrors the posture in
    :mod:`flowfile_core.ai.agents.planner` (``audit.record_event``
    failures are logged-and-swallowed there too).
    """
    session_id = f"{_AUDIT_SESSION_PREFIX}/{now_ms()}"
    try:
        audit.record_event(
            audit.AuditEvent(
                session_id=session_id,
                user_id=user_id,
                tool_name=_AUDIT_TOOL_NAME,
                result_status="success",
                provider=provider_name,
                model=model_name,
                tool_args={
                    "event": "auto_promotion_classified",
                    "surface": SURFACE,
                    "message_preview": message_preview(message),
                    "kind": classification.kind,
                    "confidence": classification.confidence,
                    "reason": classification.reason,
                    "verdict": verdict,
                    "latency_ms": latency_ms,
                },
            )
        )
    except Exception as exc:  # noqa: BLE001 — audit failures must never break the route
        logger.warning("intent_router audit emit failed: %s", exc, exc_info=False)


@router.post("/route", tags=["ai"])
async def route_message(
    body: RouteRequest,
    background: BackgroundTasks,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> RouteResponse:
    """Classify a chat-drawer message and return the dispatch verdict.

    The frontend hits this **before** ``/ai/chat/stream`` whenever
    the manual Agent toggle is off and auto-promote is on. On
    ``verdict="agent"`` the frontend retargets the dispatch to
    ``/ai/agent/start`` (and shows a promotion banner with
    ``reason`` + an undo affordance).
    """

    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)

    # an earlier reply can quote the values its chat was given, or name a kept column; the app's own lines cannot
    values = may_send_values(body.send_values, provider)
    turns = turns_that_may_go(body.history or [], values)
    if any(turn.role == "assistant" for turn in turns):
        turns = turns_that_may_go(turns, values, await asyncio.to_thread(kept_in_open_flows, current_user.id))

    page = body.page or PageContext()
    page_kinds = [kind for kind, _id in dict.fromkeys((ref.kind, ref.id) for ref in page.refs)]
    started_at = now_ms()
    usage = record.Usage()
    history: list[Turn] = []
    message_sent: list[str] = []
    classification = await classify_intent(
        body.message,
        history=turns or None,
        provider=provider,
        user_id=current_user.id,
        usage=usage,
        has_flow=body.has_flow,
        sources_in_context=body.sources_in_context,
        files_in_context=body.files_in_context,
        flow_output_available=body.flow_output_available,
        page_name=page.name,
        page_kinds=page_kinds,
        selected_nodes=body.selected_nodes,
        steps_addable=body.steps_addable,
        chat_before=bool(body.history),
        timeout=time_limit(provider),
        sent=history,
        message_sent=message_sent,
    )
    if classification.kind in ("undo", "run", "mode") and not _acts_on_flow(
        classification, body.has_flow, page.name, runs=not is_on_device(provider)
    ):
        classification = replace(classification, kind="chat", execution_mode=None)
    latency_ms = max(0, now_ms() - started_at)
    verdict = verdict_for(classification, has_flow=body.has_flow)
    node = is_node_request(classification)
    follows = verdict == "ask" or (verdict == "agent" and body.has_flow is False) or node
    follow = follows and classification.follow
    profile = verdict == "ask" and classification.profile
    catalog = is_catalog_question(classification)
    dashboard = is_dashboard_question(classification)

    _emit_audit(
        user_id=current_user.id,
        classification=classification,
        verdict=verdict,
        message=body.message,
        latency_ms=latency_ms,
        provider_name=body.provider or provider.name,
        model_name=getattr(provider, "model", None) or body.model,
    )
    history = history if usage["calls"] else []
    replies = sum(1 for turn in history if turn.role == "assistant")
    valued = any(holds_values(turn) for turn in history)
    record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="intent",
        request={"message": message_sent[0] if usage["calls"] and message_sent else body.message},
        provider=provider,
        sent=record.Sent(
            level="values" if valued else "nothing", calls=["intent"] * usage["calls"], turns=len(history)
        ),
        usage=usage,
        state={
            "kind": classification.kind,
            "confidence": classification.confidence,
            "verdict": verdict,
            "follow": follow,
            "profile": profile,
            "data_question": is_data_question(classification),
            "catalog": catalog,
            "dashboard": dashboard,
            "node": node,
            "execution_mode": classification.execution_mode,
            "has_flow": body.has_flow,
            "sources_in_context": body.sources_in_context,
            "steps_addable": body.steps_addable,
            "page": page_line(page.name, page_kinds, body.selected_nodes) or None,
            "earlier_turns": len(history),
            "earlier_replies": replies,
        },
    )

    return RouteResponse(
        verdict=verdict,
        kind=classification.kind,
        confidence=classification.confidence,
        reason=classification.reason,
        latency_ms=latency_ms,
        record_id=record_id,
        follow=follow,
        profile=profile,
        data_question=is_data_question(classification),
        catalog=catalog,
        dashboard=dashboard,
        node=node,
        execution_mode=classification.execution_mode,
    )


__all__ = ["router", "ChatHistoryEntry", "RouteRequest", "RouteResponse"]
