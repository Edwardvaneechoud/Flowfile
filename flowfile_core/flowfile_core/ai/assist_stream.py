"""The streamed assist places' answer (chat, explain, docs, lineage): asked through one call, kept as one record.

:func:`record_request` writes the request's record before the model is asked. :func:`answer_stream` asks the model
through :func:`flowfile_core.ai.call.stream_model` (the request budget, a time limit, the surface and the user), streams
the answer as SSE, finishes the record with the answer's text, what was sent and the usage, and ends with a ``done``
event that carries the record's id as ``record_id`` and what was sent as ``sent``, the latter also when no record is
kept. The record is written through
:mod:`flowfile_core.ai.place_record`: one that cannot be written is logged and the answer still goes out, its ``done``
carrying no ``record_id``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable, Iterable
from typing import Any

from sqlalchemy.orm import Session

from flowfile_core.ai import record
from flowfile_core.ai.call import stream_model
from flowfile_core.ai.place_record import Opened, close_record, fail_record, node_name, write_record
from flowfile_core.ai.providers.base import Message, Provider, StreamChunk
from flowfile_core.ai.streaming import SSEEvent, sse_stream

STOPPED = "The answer was stopped before it finished."


def record_request(
    db: Session,
    user_id: int,
    *,
    kind: str,
    request: dict[str, Any],
    provider: Provider,
    flow_id: int | None = None,
) -> Opened | None:
    """The request's record, written on ``db``; ``None`` when it could not be written."""
    return write_record(db, owner_id=user_id, kind=kind, request=request, provider=provider, flow_id=flow_id)


def flow_sent(
    ctx: Any,
    *,
    name: str,
    kind: str,
    values: bool,
    kept: Iterable[str],
    nodes: Iterable[int | str] = (),
    flow: Any = None,
) -> record.Sent:
    """What a flow's context sent: its node kinds, names, types and settings, with data when ``values``. A ``flow`` is
    the one open in the Designer (``open``); ``nodes``, the nodes the request named, each add a ``node`` entry named
    as ``flow``'s canvas names it, in the flow's own order (upstream first). ``error`` marks the source, and a named
    node, whose failed step's error text went whole."""
    columns = [c for node in ctx.snapshot.nodes for c in (node.schema_columns or [])]
    source = {
        "name": name,
        "kind": kind,
        "columns": len({c.name for c in columns}),
        "rows_sampled": max((len(c.sample or []) for c in columns), default=0),
        "columns_kept_back": len(set(kept)),
    }
    if any(node.run_error_whole for node in ctx.snapshot.nodes):
        source["error"] = True
    named = set(nodes)
    picked = [node for node in ctx.snapshot.nodes if node.node_id in named]
    if flow is not None:
        picked.sort(key=lambda node: _upstream_count(flow, node.node_id))
    return record.Sent(
        level="values" if values else "structure",
        sources=[
            {**source, "open": True} if kind == "flow" else source,
            *(node_source(node, flow) for node in picked),
        ],
    )


def _upstream_count(flow: Any, node_id: int | str) -> int:
    """How many nodes of ``flow`` feed the node, directly or not; a node upstream of another has fewer."""
    node = flow.get_node(node_id)
    seen: set[int | str] = set()
    todo = list(node.all_inputs) if node is not None else []
    while todo:
        parent = todo.pop()
        if parent.node_id not in seen:
            seen.add(parent.node_id)
            todo.extend(parent.all_inputs)
    return len(seen)


def node_source(node: Any, flow: Any) -> dict[str, Any]:
    """A node the request named, as ``Sent`` lists it: its name as the canvas shows it (:func:`node_name`, the chip's
    name) and the columns sent for it."""
    on_canvas = flow.get_node(node.node_id) if flow is not None else None
    entry = {
        "name": node_name(on_canvas),
        "kind": "node",
        "columns": len(node.schema_columns or []),
        "rows_sampled": 0,
        "columns_kept_back": 0,
    }
    return {**entry, "error": True} if node.run_error_whole else entry


def _finish(opened: Opened | None, *, text: str, reason: str, sent: record.Sent, usage: record.Usage) -> None:
    close_record(
        opened, outcome="answered", state={"finish_reason": reason}, sent=sent, usage=usage, result={"text": text}
    )


async def answer_stream(
    provider: Provider,
    messages: list[Message],
    *,
    kind: str,
    surface: str,
    user_id: int,
    max_tokens: int | None,
    opened: Opened | None,
    sent: record.Sent,
    on_text: Callable[[str], None] | None = None,
) -> AsyncIterator[str]:
    """The model's answer as SSE lines; the last is ``done`` with the ``finish_reason``, ``sent`` and the
    ``record_id``. ``on_text`` is called with the whole answer once it finished, before ``sent`` is read for the record
    and ``done``, so what it marks on ``sent`` is kept in both."""
    text: list[str] = []
    usage = record.Usage(calls=1)
    reasons: list[str] = []
    problems: list[Exception] = []
    sent.calls = [kind]

    async def chunks() -> AsyncIterator[StreamChunk]:
        answer = stream_model(provider, messages, surface=surface, user_id=user_id, max_tokens=max_tokens)
        try:
            async for chunk in answer:
                if chunk.content_delta:
                    text.append(chunk.content_delta)
                if chunk.usage is not None:
                    usage.update(
                        prompt_tokens=chunk.usage.prompt_tokens,
                        completion_tokens=chunk.usage.completion_tokens,
                        total_tokens=chunk.usage.total_tokens,
                        cached_tokens=chunk.usage.cached_tokens,
                    )
                if chunk.finish_reason is not None:
                    reasons.append(chunk.finish_reason)
                    chunk = chunk.model_copy(update={"finish_reason": None})
                yield chunk
        except Exception as exc:
            problems.append(exc)
            raise

    try:
        async for line in sse_stream(chunks()):
            yield line
    except (asyncio.CancelledError, GeneratorExit):
        fail_record(opened, "cancelled", STOPPED)
        raise
    if problems:
        await asyncio.to_thread(fail_record, opened, getattr(problems[0], "reason", "provider_error"), str(problems[0]))
        return
    reason = reasons[-1] if reasons else "stop"
    if on_text is not None:
        on_text("".join(text))
    sent.for_provider(provider)
    await asyncio.to_thread(_finish, opened, text="".join(text), reason=reason, sent=sent, usage=usage)
    done: dict[str, Any] = {"finish_reason": reason, "sent": sent.as_dict()}
    if opened is not None:
        done["record_id"] = opened.uuid
    yield SSEEvent(event="done", data=json.dumps(done)).format()


__all__ = ["Opened", "answer_stream", "flow_sent", "node_source", "record_request"]
