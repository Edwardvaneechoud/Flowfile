"""The streamed assist places' answer (chat, explain, docs, lineage): asked through one call, kept as one record.

:func:`record_request` writes the request's record before the model is asked. :func:`answer_stream` asks the model
through :func:`flowfile_core.ai.call.stream_model` (the request budget, a time limit, the surface and the user), streams
the answer as SSE, finishes the record with the answer's text, what was sent and the usage, and ends with a ``done``
event that carries the record's id as ``record_id``. A record that cannot be written is logged and the answer still
goes out.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from typing import Any

from sqlalchemy.orm import Session

from flowfile_core.ai import record
from flowfile_core.ai.call import stream_model
from flowfile_core.ai.providers.base import Message, Provider, StreamChunk
from flowfile_core.ai.streaming import SSEEvent, sse_stream

logger = logging.getLogger(__name__)

STOPPED = "The answer was stopped before it finished."


@dataclass(frozen=True)
class Opened:
    """A written record: ``id`` for the writes after, ``uuid`` for the browser."""

    id: int
    uuid: str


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
    try:
        row = record.create(
            db,
            owner_id=user_id,
            kind=kind,
            request=request,
            provider=getattr(provider, "name", None),
            model=getattr(provider, "model", None),
            flow_id=flow_id,
        )
        return Opened(row.id, row.task_uuid)
    except Exception:  # noqa: BLE001
        logger.exception("Could not write the %s record", kind)
        try:
            db.rollback()
        except Exception:  # noqa: BLE001
            logger.debug("rollback after a failed record write raised", exc_info=True)
        return None


def flow_sent(ctx: Any, *, name: str, kind: str, values: bool, kept: Iterable[str]) -> record.Sent:
    """What a flow's context sent: its node kinds, names, types and settings, with data when ``values``."""
    columns = [c for node in ctx.snapshot.nodes for c in (node.schema_columns or [])]
    return record.Sent(
        level="values" if values else "structure",
        sources=[
            {
                "name": name,
                "kind": kind,
                "columns": len({c.name for c in columns}),
                "rows_sampled": max((len(c.sample or []) for c in columns), default=0),
                "columns_kept_back": len(set(kept)),
            }
        ],
    )


def _fail(opened: Opened | None, error_code: str, message: str) -> None:
    if opened is None:
        return
    try:
        record.fail(opened.id, error_code, message)
    except Exception:  # noqa: BLE001
        logger.exception("Could not close the failed AI record %s", opened.id)


def _finish(opened: Opened | None, *, text: str, reason: str, sent: record.Sent, usage: record.Usage) -> None:
    if opened is None:
        return
    try:
        record.finish(
            opened.id,
            outcome="answered",
            state={"finish_reason": reason},
            sent=sent,
            usage=usage,
            result={"text": text},
        )
    except Exception:  # noqa: BLE001
        logger.exception("Could not finish the AI record %s", opened.id)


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
) -> AsyncIterator[str]:
    """The model's answer as SSE lines; the last is ``done`` with the ``finish_reason`` and the ``record_id``."""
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
        _fail(opened, "cancelled", STOPPED)
        raise
    if problems:
        await asyncio.to_thread(_fail, opened, getattr(problems[0], "reason", "provider_error"), str(problems[0]))
        return
    reason = reasons[-1] if reasons else "stop"
    await asyncio.to_thread(_finish, opened, text="".join(text), reason=reason, sent=sent, usage=usage)
    done: dict[str, Any] = {"finish_reason": reason}
    if opened is not None:
        done["record_id"] = opened.uuid
    yield SSEEvent(event="done", data=json.dumps(done)).format()


__all__ = ["Opened", "answer_stream", "flow_sent", "record_request"]
