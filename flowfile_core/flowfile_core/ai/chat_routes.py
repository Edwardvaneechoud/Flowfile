"""HTTP route for the read-only chat surface.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
this through the parent ``ai_router``.

This route is intentionally read-only — no tools are passed to the
provider's ``stream()``, no tool-call branch ever fires. Tool
execution lands in the executor / planner against the same provider
seam.

The provider is :func:`flowfile_core.ai.call.resolve`'s (404 unknown, 409
``AI_NOT_SET_UP``) and the answer streams through
:func:`flowfile_core.ai.assist_stream.answer_stream`, which keeps one
``chat`` record per request. A flow's context follows
:mod:`flowfile_core.ai.data_rule`: data values only when the person's
``send_values`` and the server allow them, for the on-device model as for
any other, never a column the semantic model keeps from AI. What is on the
person's page (``page``: a table, a schema, a registered flow, a schedule, a
model or a dashboard) is read as the caller by
:func:`flowfile_core.ai.context.page.describe` and sent as one more message,
right before the newest user turn, with ``prompts/chat_page.md`` joined onto
the system message, or beside an open flow ``prompts/chat_attached.md``, which
says the items come in addition to the flow. When the chat reads the catalog (``catalog`` true, or not
said and the chat has no flow and nothing described on the page) the tables the
person may read that fit the question go as one more message after that, written
by :func:`flowfile_core.ai.context.catalog.describe`, with
``prompts/chat_catalog.md`` joined onto the system message; the tables the
reply names by their full names are marked ``chosen`` in what was sent. The
tables the chat was just about (``follow_tables``, catalog ids the browser sends)
go as one more message after that, read as a table on the page is by
:func:`flowfile_core.ai.context.page.describe_tables`, with
``prompts/chat_follow_tables.md`` joined on, so "those" in the newest question
reads as them; one the catalog also lists is one source. Their sources are
marked ``followed``, and those the reply names by their full names ``named``
too, in the same pass that marks the catalog's. Every
reply's system message also gets ``prompts/chat_product.md``: what Flowfile has
and where. A chat with no flow ends its system message with how a reply ends
there, never with agent mode: on a model other than the
on-device one, an offer to build what the reply describes as a new flow.

Every request prepends a server-issued ``system`` message built from
``body.surface`` (defaulting to ``"explain"`` → the ``assist`` level
per ``SURFACE_TO_LEVEL``) via
:func:`flowfile_core.ai.context.assemble_system_prompt` so the LLM is
always grounded in Flowfile's contract before it sees the client's
first turn. Client-supplied ``system`` messages remain accepted and
follow the server prompt in order.

The chat goes whole to a model with a large window. The on-device model's window is small, so it gets the newest
messages that fit beside everything else that goes (:func:`_chat_that_fits`), after a line saying how many earlier ones
are left out. A message may carry ``elsewhere`` (the other flow its run worked on) or ``undone`` (its accepted change
was taken back), joined by :func:`flowfile_core.ai.memory.joined`.

The SSE wire format: ``event: chunk`` deltas, ``event: done`` finish
(with the record's ``record_id``), keepalive comments every 15s.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai.assist_stream import answer_stream, flow_sent, record_request
from flowfile_core.ai.call import resolve
from flowfile_core.ai.context import (
    SURFACE_TO_LEVEL,
    assemble_system_prompt,
    parse_mentions,
    render_prompt_context,
)
from flowfile_core.ai.context.builder import CONTEXT_SAMPLE_ROWS, _load_prompt
from flowfile_core.ai.context.catalog import CatalogBlock, Near
from flowfile_core.ai.context.catalog import describe as describe_catalog
from flowfile_core.ai.context.page import PageBlock, PageContext, describe, describe_tables, mark_named_sources
from flowfile_core.ai.data_rule import kept_columns, kept_in_open_flows, may_send_values, turns_that_may_go
from flowfile_core.ai.memory import change_id, joined, left_out_line, newest_that_fit
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.record import Sent
from flowfile_core.ai.streaming import make_streaming_response
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

logger = logging.getLogger(__name__)

router = APIRouter()

KIND = "chat"
# the on-device model's window is counted in tokens; three characters a token errs on the short side
LOCAL_CHARS_PER_TOKEN = 3
LOCAL_REPLY_TOKENS = 2048
MAX_FOLLOW_TABLES = 6
EARLIER_SEARCHED = 3


_ALLOWED_ROLES: tuple[str, ...] = ("system", "user", "assistant")

# Vanilla chat has no inherent "surface" of its own — it's the
# general-purpose drawer. Default to ``"explain"`` so we land on the
# ``assist``-level suffix (concise, read-only, no graph-mutation
# talk), which matches what the chat drawer can actually do today.
_DEFAULT_SURFACE: str = "explain"


class ChatMessageInput(BaseModel):
    """A single message in the chat request payload.

    The ``tool`` role is intentionally excluded at this surface — chat
    is read-only by construction, so the only roles a client can send
    are ``system`` (also accepted from the client today) and ``user``
    / ``assistant`` for the back-and-forth. ``elsewhere``, ``undone`` and
    ``change`` (not used here, where each message is sent as it is) as on :class:`flowfile_core.ai.memory.ChatTurn`.
    """

    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1)
    elsewhere: str | None = None
    undone: bool = False
    change: str | None = None

    @field_validator("change", mode="before")
    @classmethod
    def _short_id(cls, value: Any) -> str | None:
        return change_id(value)


class ChatStreamRequest(BaseModel):
    """Body for ``POST /ai/chat/stream``."""

    provider: str | None = Field(default=None, min_length=1)  # None → first configured, else on-device
    model: str | None = None
    surface: str | None = None
    messages: list[ChatMessageInput] = Field(min_length=1)
    max_tokens: int | None = Field(default=None, gt=0)
    # When ``flow_id`` is set, the route resolves the live
    # ``FlowGraph`` via :mod:`flowfile_core.flow_file_handler` and
    # pipes it through :func:`render_prompt_context` so the model sees
    # the actual subgraph + schemas instead of an identity-only prompt.
    # ``selected_node_ids`` narrows the pinned set. ``mentions``
    # carries the parsed mention strings (e.g. ``["@flow",
    # "@node:filter_3"]``) when the client passes them; when nothing is
    # pinned and no mentions are given, we auto-expand to ``"@flow"``
    # so the model can still answer "what is this flow about?". When
    # ``flow_id`` is omitted, behaviour falls back to identity-only —
    # keeps the contract backwards-compatible for any caller that
    # doesn't have a flow context to share.
    flow_id: int | None = None
    selected_node_ids: list[int] | None = None
    mentions: list[str] | None = None
    chat_mode: Literal["chat", "auto_agent"] | None = None
    send_values: bool | None = None
    page: PageContext | None = None
    # None: read the catalog only with no flow and nothing described on the page
    catalog: bool | None = None
    # catalog table ids of this install the chat was just about
    follow_tables: list[int] | None = None

    @field_validator("follow_tables", mode="before")
    @classmethod
    def _follow_tables(cls, ids: Any) -> list[int] | None:
        """Positive integer ids, each once, at most :data:`MAX_FOLLOW_TABLES`; anything else is dropped, never a
        422."""
        if not isinstance(ids, list):
            return None
        kept = [i for i in ids if isinstance(i, int) and not isinstance(i, bool) and i > 0]
        return list(dict.fromkeys(kept))[:MAX_FOLLOW_TABLES]


def _to_provider_messages(payload: list[ChatMessageInput]) -> list[Message]:
    """Map the API payload onto the provider-layer ``Message`` shape.

    The route doesn't accept ``tool_calls`` or ``tool_call_id`` from
    the client — those only flow back from the provider in
    non-streaming responses, and chat is read-only anyway. A client's
    ``system`` messages go first; the rest as :func:`flowfile_core.ai.memory.joined`
    reads them, each decision with the change it is about.
    """
    system = [Message(role="system", content=msg.content) for msg in payload if msg.role == "system"]
    return system + [Message(role=turn.role, content=turn.content) for turn in joined(payload)]


def _without_kept(payload: list[ChatMessageInput], kept: frozenset[str]) -> tuple[list[ChatMessageInput], int]:
    """The chat less the earlier replies that name a column kept from AI (:func:`turns_that_may_go`), and how many that
    leaves out. A reply written with data values is the browser's to leave out where they may not go: a message here
    carries no mark that says so."""
    may_go = turns_that_may_go(payload, True, kept)
    return may_go, len(payload) - len(may_go)


def _chat_that_fits(
    payload: list[ChatMessageInput], beside: int, max_tokens: int | None
) -> tuple[list[ChatMessageInput], int]:
    """The newest messages of the chat that fit the on-device model's window beside ``beside`` characters of context
    and room for the reply, and how many earlier ones that leaves out. The newest message always goes, and a client's
    ``system`` message too."""
    from flowfile_core.ai.local_model.manager import get_ctx_size

    tokens = get_ctx_size() - (max_tokens or LOCAL_REPLY_TOKENS)
    said = [m for m in payload if m.role != "system"]
    beside += sum(len(m.content) for m in payload if m.role == "system")
    start = newest_that_fit([len(m.content) for m in said], tokens * LOCAL_CHARS_PER_TOKEN - beside)
    dropped = {id(m) for m in said[:start]}
    return [m for m in payload if id(m) not in dropped], start


def _chat_mode_footer_override(
    chat_mode: Literal["chat", "auto_agent"] | None,
    provider_name: str | None = None,
) -> str | None:
    """The trailing system message for a chat-only cloud conversation: how a reply ends in Ask.

    ``None`` for the on-device provider: a small model repeats whatever
    exact block is the last thing it reads, and there is no agent mode to
    switch to.
    """
    if chat_mode != "chat" or provider_name == LOCAL_PROVIDER_ID:
        return None
    return (
        "MODE OVERRIDE — the user selected Ask (CHAT-ONLY mode). "
        "Answer questions directly, without a footer. For a requested edit, briefly explain the steps "
        "and say they can select Auto and describe the change to review it. Never claim to have edited "
        "the flow, offer to do it here, or mention agent mode or a toggle."
    )


def _resolve_prompt_surface(requested: str | None) -> str:
    """Pick the surface used for system-prompt assembly.

    A request may set ``surface`` to anything for model selection, but
    only known surfaces participate in the layered prompt. Unknown or
    missing values silently fall back to :data:`_DEFAULT_SURFACE`
    rather than 422 — the chat drawer is general-purpose and we'd
    rather ground every call than reject one.
    """
    if requested and requested in SURFACE_TO_LEVEL:
        return requested
    return _DEFAULT_SURFACE


def _call_surface(requested: str | None) -> str:
    """The surface the call is made and counted under: a known one as asked, else ``chat``."""
    return requested if requested in SURFACE_TO_LEVEL else KIND


def _page_messages(page: PageBlock) -> list[Message]:
    """The page's items as one message of context, none when the page sent nothing to describe."""
    return [Message(role="user", content=page.text)] if page.text else []


def _turns_with_page(
    payload: list[ChatMessageInput],
    page: PageBlock,
    catalog: CatalogBlock | None = None,
    follow: PageBlock | None = None,
    left_out: int = 0,
) -> list[Message]:
    """The conversation with the page's message, then the catalog's, then the tables the chat was just about, right
    before the newest user turn, so "this" in it reads as what is on the page now and "those" as the tables just
    named, whatever the earlier turns were about. ``left_out`` earlier messages are said first."""
    turns = _to_provider_messages(payload)
    newest = next((i for i in range(len(turns) - 1, -1, -1) if turns[i].role == "user"), len(turns))
    read = [Message(role="user", content=catalog.text)] if catalog is not None else []
    followed = _page_messages(follow) if follow is not None else []
    missing = [Message(role="user", content=left_out_line(left_out))] if left_out else []
    return [*missing, *turns[:newest], *_page_messages(page), *read, *followed, *turns[newest:]]


def _reads_catalog(body: ChatStreamRequest, page: PageBlock) -> bool:
    """``catalog`` as the request says it; not said, only for a chat with no flow and nothing described on the page."""
    if body.catalog is not None:
        return body.catalog
    return body.flow_id is None and not page.described


def _catalog_block(
    body: ChatStreamRequest, current_user: Any, db: Session, page: PageBlock, local: bool, follow: PageBlock
) -> CatalogBlock | None:
    """The catalog as the chat reads it for the newest question, those tables near the page's first schema or
    dashboard and the open flow first, then those the search finds for the question and for the person's own earlier
    messages, a table the follow block sent sharing that source; ``None`` when the chat does not read it,
    or could not (logged), so the chat still answers."""
    if not _reads_catalog(body, page):
        return None
    refs = body.page.refs if body.page else []
    near = Near(
        namespace_id=next((r.id for r in refs if r.kind == "namespace"), None),
        dashboard_id=next((r.id for r in refs if r.kind == "dashboard"), None),
        flow_id=body.flow_id,
    )
    said = [m.content for m in body.messages if m.role == "user"]
    question = said[-1] if said else ""
    earlier = said[-2::-1][:EARLIER_SEARCHED]
    sent_tables = {s["id"]: s for s in follow.sources if "id" in s}
    try:
        return describe_catalog(
            db, current_user, question, near=near, local=local, earlier=earlier, sent_tables=sent_tables
        )
    except Exception:  # noqa: BLE001
        logger.warning("the catalog was not read for the chat", exc_info=True)
        return None


def _add_page_sent(sent: Sent, page: PageBlock) -> None:
    """``sent`` with the page's items named, at ``values`` when a row count went, else at least ``structure``, the
    accepted descriptions that went counted as facts, and how many items were left out. Also for the tables the chat
    was just about, which ``describe_tables`` reads the same way."""
    sent.left_out += page.left_out
    if not page.sources:
        return
    sent.sources = [*sent.sources, *page.sources]
    if page.values:
        sent.level = "values"
    elif sent.level == "nothing":
        sent.level = "structure"
    if page.descriptions:
        sent.facts["descriptions"] = sent.facts.get("descriptions", 0) + page.descriptions


def _add_catalog_sent(sent: Sent, catalog: CatalogBlock | None) -> None:
    """``sent`` with the catalog's listed tables (the same entries the reply's marks land on), each once: one the follow
    block sent is that entry already. Its facts counted, where it looked first, and at least ``structure``."""
    if catalog is None:
        return
    present = {id(s) for s in sent.sources}
    sent.sources = [*sent.sources, *(s for s in catalog.sources if id(s) not in present)]
    if sent.level == "nothing":
        sent.level = "structure"
    for key, value in catalog.facts.items():
        if isinstance(value, list):
            sent.facts[key] = [*sent.facts.get(key, []), *value]
        else:
            sent.facts[key] = sent.facts.get(key, 0) + value
    if catalog.looked_first is not None:
        sent.looked_first = catalog.looked_first


def _marks_named(sent: Sent, catalog: CatalogBlock | None) -> Callable[[str], None]:
    """The stream's ``on_text``: in one pass over the whole reply, ``named`` on each table the chat was about
    (``followed``) that the reply names by its full name as a whole name, and ``chosen`` on each table the catalog
    listed that it names (:meth:`CatalogBlock.mark_named`); a source the two blocks share gets both. A table the
    catalog only named on a ``tables:`` line that the reply names so is added to ``sent`` as a chosen source."""
    followed = [s for s in sent.sources if s.get("followed")]

    def mark(text: str) -> None:
        mark_named_sources(followed, text, "named")
        if catalog is not None:
            sent.sources = [*sent.sources, *catalog.mark_named(text)]

    return mark


def _named_nodes(body: ChatStreamRequest, ctx: Any) -> list[int | str]:
    """The nodes a request named, whose snapshot went in place of the whole flow: its selection, else the nodes its
    mentions resolved to, unless one of them is ``@flow``; none when it named none."""
    if body.selected_node_ids:
        return list(body.selected_node_ids)
    if not body.mentions or any(r.kind == "flow" for r in ctx.resolved_mentions):
        return []
    return [node_id for r in ctx.resolved_mentions for node_id in r.node_ids]


def _build_chat_messages(
    body: ChatStreamRequest, current_user, db: Session, provider_name: str
) -> tuple[list[Message], Sent, CatalogBlock | None]:
    """The exact message list ``/chat/stream`` sends — shared with
    ``/chat/preview`` so the preview can never drift from the stream — and
    what it sends of the flow.

    With a ``flow_id`` the system prompt is context-rich (subgraph
    snapshot + per-node schemas, samples off), under the data rule;
    without one it is the identity-only layered prompt with
    ``prompts/chat_no_flow.md`` joined on, so callers without a flow keep
    working and are told the chat reads no data. Raises the 422 for a flow that is not open in
    ``current_user``'s session. In both branches the items on the page (``body.page``) the caller may
    read go as their own message after the context and the earlier turns, right before the newest
    user turn, with ``prompts/chat_page.md`` joined onto the system message in place of
    ``chat_no_flow.md``; beside an open flow the block is headed as attached to the chat and
    ``prompts/chat_attached.md`` is joined instead, so the flow stays what "this" means. A flow chat
    in Auto-agent mode on a model other than the on-device one, where
    the agent can run, also gets ``prompts/chat_in_flow.md``: a question that needs the data's values
    is answered with the step that would work it out instead of only "I can't tell". A flow chat whose
    request names no chat mode ends its system message with the agent-mode footer
    (:func:`_agent_footer`), which no other reply is told to write. A chat without a
    flow gets no Chat-mode footer override: with no flow there is no agent mode to point at. Its
    system message ends with how such a reply ends (:func:`_no_flow_ending`): where an ask can be made
    here and the model is not the on-device one, ``prompts/chat_no_flow_build.md`` (a reply that
    describes steps over tables offers to build them as a new flow, in the words the router's fast path
    reads); else, with a page item, ``prompts/chat_no_flow_ending.md``, ``chat_no_flow.md``'s own
    ending. Every reply's system message gets ``prompts/chat_product.md``. When the chat reads the
    catalog (:func:`_reads_catalog`) its block goes as its own message after the page's,
    ``prompts/chat_catalog.md`` is joined onto the system message, last in a flow chat and before the
    ending without one, and the block is answered too, so the stream can mark the tables the reply
    names. The tables the chat was just about (``body.follow_tables``) the caller may read, those on the
    page left out, go as one more message after the catalog's, right before the newest user turn, read
    as a table on the page is, with ``prompts/chat_follow_tables.md`` joined after ``chat_catalog.md``'s
    place when one was described; each one's source is a given one, as a page table's, marked ``followed``.
    """
    prompt_surface = _resolve_prompt_surface(body.surface)
    is_local = provider_name == LOCAL_PROVIDER_ID
    sent = Sent()
    values = may_send_values(body.send_values, provider_name)
    in_flow = body.flow_id is not None
    page = PageBlock()
    if body.page and body.page.refs:
        page = describe(db, current_user, body.page, values=values, beside_flow=in_flow)
    # beside an open flow the page's rules, written for a chat that knows only the page, read as "no flow is open"
    page_rule = _load_prompt("chat_attached" if in_flow else "chat_page") if page.described else ""
    on_page = [r.id for r in body.page.refs if r.kind == "table"] if body.page else []
    follow = describe_tables(db, current_user, body.follow_tables or [], values=values, skip=on_page)
    catalog = _catalog_block(body, current_user, db, page, is_local, follow)
    product = _load_prompt("chat_product")
    catalog_rule = _load_prompt("chat_catalog") if catalog is not None else ""
    follow_rule = _load_prompt("chat_follow_tables") if follow.described else ""
    blocks = sum(len(text or "") for text in (page.text, follow.text, catalog.text if catalog is not None else ""))

    if body.flow_id is not None:
        flow = flow_file_handler.get_flow(body.flow_id, current_user.id)
        if flow is None:
            raise HTTPException(status_code=422, detail=f"Flow {body.flow_id} not found")
        # Client-parsed mentions are forwarded as parsed ``Mention``s — not
        # as raw text, which ``render_prompt_context`` would also render as
        # the "## User request" (the user's words arrive in ``messages``).
        # With neither mentions nor a selection, default to ``@flow`` so the
        # chat is still context-grounded; an explicit selection or explicit
        # mentions win over the auto-expand default.
        mention_text: str
        if body.mentions:
            mention_text = " ".join(body.mentions)
        elif not body.selected_node_ids:
            mention_text = "@flow"
        else:
            mention_text = ""
        # Rows already in memory from a run, when values may go; none on-device, whose window is small.
        samples_mode = "off" if is_local or not values else "regex"
        logger.debug(
            "chat render_prompt_context flow_id=%s surface=%s selection=%s mentions=%r samples_mode=%s",
            body.flow_id,
            prompt_surface,
            body.selected_node_ids,
            mention_text,
            samples_mode,
        )
        kept = kept_columns(db, flow, current_user.id)
        chat, left_out = _without_kept(body.messages, kept)
        ctx = render_prompt_context(
            flow,
            body.selected_node_ids or [],
            surface=prompt_surface,
            mentions=parse_mentions(mention_text) if mention_text else None,
            samples_mode=samples_mode,
            sample_rows=CONTEXT_SAMPLE_ROWS,
            run_errors=True,
            # Local model has a small context window; shrink verbose node
            # settings (column/field lists, code bodies) and cap columns so a
            # wide source node can't overflow the window.
            compact_settings=is_local,
            max_columns_per_node=12 if is_local else None,
            local=is_local,
            send_values=values,
            kept_columns=kept,
            user_id=current_user.id,
        )
        # where the agent can run, a question needing the data's values names the step that works it out
        flow_rule = _load_prompt("chat_in_flow") if body.chat_mode == "auto_agent" and not is_local else ""
        parts = (ctx.system, page_rule, flow_rule, product, catalog_rule, follow_rule, _agent_footer(body, is_local))
        system_prompt = "\n\n".join(part for part in parts if part)
        if is_local:
            beside = len(system_prompt) + len(ctx.user) + blocks
            chat, too_long = _chat_that_fits(chat, beside, body.max_tokens)
            left_out += too_long
        messages = [
            Message(role="system", content=system_prompt),
            Message(role="user", content=ctx.user),
            *_turns_with_page(chat, page, catalog, follow, left_out),
        ]
        name = getattr(flow.flow_settings, "name", None) or f"flow-{body.flow_id}"
        sent = flow_sent(
            ctx, name=name, kind="flow", values=values, kept=kept, nodes=_named_nodes(body, ctx), flow=flow
        )
    else:
        earlier = any(m.role != "user" for m in body.messages)
        chat, left_out = _without_kept(body.messages, kept_in_open_flows(current_user.id) if earlier else frozenset())
        # no flow and no table: say so, never "run the upstream node first"
        parts = (
            assemble_system_prompt(prompt_surface, local=is_local),
            page_rule or _load_prompt("chat_no_flow"),
            product,
            catalog_rule,
            follow_rule,
            _no_flow_ending(page_rule, is_local, ask_only=body.chat_mode == "chat"),
        )
        system_prompt = "\n\n".join(part for part in parts if part)
        if is_local:
            chat, too_long = _chat_that_fits(chat, len(system_prompt) + blocks, body.max_tokens)
            left_out += too_long
        messages = [
            Message(role="system", content=system_prompt),
            *_turns_with_page(chat, page, catalog, follow, left_out),
        ]
    _add_page_sent(sent, page)
    _add_page_sent(sent, follow)
    _add_catalog_sent(sent, catalog)
    sent.turns = max(len(chat) - 1, 0)

    # with no flow there is no agent mode to point at; the joined ending says how a reply ends
    footer_override = None if body.flow_id is None else _chat_mode_footer_override(body.chat_mode, provider_name)
    if footer_override is not None:
        messages.append(Message(role="system", content=footer_override))
    return messages, sent, catalog


def _agent_footer(body: ChatStreamRequest, is_local: bool) -> str:
    """``prompts/chat_agent_footer.md``, the footer that says how to switch to agent mode, for the one chat it holds
    for: about an open flow, on a model other than the on-device one, from a caller that names no chat mode, so
    nothing says another ending is in place. The browser always names one: Auto ends a reply with
    ``chat_in_flow.md``'s button and Ask with :func:`_chat_mode_footer_override`."""
    if body.flow_id is None or body.chat_mode is not None or is_local:
        return ""
    return _load_prompt("chat_agent_footer")


def _no_flow_ending(page_rule: str, is_local: bool, *, ask_only: bool) -> str:
    """Only Auto can open a draft. Keep the read-only ending on other paths."""
    can_draft = not is_local
    if can_draft and not ask_only:
        return _load_prompt("chat_no_flow_build")
    ending = _load_prompt("chat_no_flow_ending") if page_rule else ""
    if can_draft and ask_only:
        return ending + (
            "\nThe user selected Ask. Never offer to build a flow here. For an explicit build request, "
            "explain the steps briefly and say they can select Auto and describe the change to "
            "create a draft for review."
        )
    return ending


def _chat_request(body: ChatStreamRequest) -> dict:
    """The person's own words for the record: their last turn, and what it points at."""
    question = next((m.content for m in reversed(body.messages) if m.role == "user"), "")
    return {
        "question": question,
        "flow_id": body.flow_id,
        "selected_node_ids": body.selected_node_ids,
        "mentions": body.mentions,
        "page": body.page.model_dump() if body.page else None,
        "catalog": body.catalog,
    }


@router.post("/chat/stream", tags=["ai"])
async def chat_stream(
    body: ChatStreamRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Stream a single chat completion as SSE.

    Read-only by construction — ``tools=None`` is passed to the provider so
    no ``tool_call_delta`` is ever produced and no graph mutation can
    happen via this surface.

    Errors before the stream opens:

    * ``404`` — provider name is not in :data:`PROVIDERS`.
    * ``409`` — ``AI_NOT_SET_UP``: nothing can answer.
    * ``503`` — ``FEATURE_FLAG_AI`` is off (inherited from the parent
      router-level dependency).
    * ``422`` — Pydantic validation (empty ``messages``, etc.).

    Once the stream opens, transient provider errors surface as
    ``event: error`` payloads and the response closes; the last event of
    an answer is ``done`` with the record's ``record_id``.
    """
    surface = _call_surface(body.surface)
    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=surface)
    # the page block reads the catalog and the semantic model: off the event loop
    messages, sent, catalog = await asyncio.to_thread(_build_chat_messages, body, current_user, db, provider.name)
    opened = record_request(
        db,
        current_user.id,
        kind=KIND,
        request=_chat_request(body),
        provider=provider,
        flow_id=body.flow_id,
    )
    return make_streaming_response(
        answer_stream(
            provider,
            messages,
            kind=KIND,
            surface=surface,
            user_id=current_user.id,
            max_tokens=body.max_tokens,
            opened=opened,
            sent=sent,
            on_text=_marks_named(sent, catalog),
        )
    )


class ChatPreviewMessage(BaseModel):
    """One message in a preview response."""

    role: str
    content: str
    char_count: int


class ChatPreviewResponse(BaseModel):
    """The assembled prompt that would be sent to the LLM, as JSON.

    Inspection-only — no provider call is made. Useful when debugging
    "why is the model saying X?" without burning provider quota.
    """

    provider: str
    model: str
    surface: str
    prompt_surface: str
    messages: list[ChatPreviewMessage]
    total_chars: int
    estimated_tokens: int


@router.post(
    "/chat/preview",
    tags=["ai"],
    response_model=ChatPreviewResponse,
)
async def chat_preview(
    body: ChatStreamRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> ChatPreviewResponse:
    """Return the exact messages that ``POST /ai/chat/stream`` would send,
    as JSON, without calling the provider.

    Same body schema as ``/chat/stream``. Same error mapping for the
    "before stream" cases (404 / 409 / 422 / 503). Useful for diagnosing
    "the chat said X — what context did it actually see?".

    The response is plain JSON (not SSE) so any HTTP client can read it.
    """

    surface = _call_surface(body.surface)
    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=surface)
    prompt_surface = _resolve_prompt_surface(body.surface)
    messages, _sent, _catalog = await asyncio.to_thread(_build_chat_messages, body, current_user, db, provider.name)

    preview_messages: list[ChatPreviewMessage] = []
    total_chars = 0
    for msg in messages:
        content = msg.content or ""
        char_count = len(content)
        total_chars += char_count
        preview_messages.append(ChatPreviewMessage(role=msg.role, content=content, char_count=char_count))

    return ChatPreviewResponse(
        provider=body.provider or provider.name,
        # ``provider.model`` is the resolved model after BYOK / surface-keyed
        # default lookup — what the actual stream call would use.
        model=getattr(provider, "model", body.model or ""),
        surface=body.surface or "",
        prompt_surface=prompt_surface,
        messages=preview_messages,
        total_chars=total_chars,
        # Same chars/4 estimator the budget module uses (no tiktoken pull).
        estimated_tokens=total_chars // 4,
    )


__all__ = ["router"]
