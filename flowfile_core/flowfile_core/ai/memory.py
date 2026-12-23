"""What an AI request remembers of the chat before it.

Every place that reads the chat takes the whole conversation and cuts it to a size, never to a number of turns: with
a turn count, one accepted change and one short question pushed a definition the person gave out of view.
:func:`remember` keeps everything while it fits. Past that the assistant's older replies are shortened, then left out,
before anything the person said is, since the person's words are what later requests build on. A reply that offers a
list (ideas, options, steps) keeps that list whole or is left out whole, after the other replies and the oldest first:
half a list made "build the third idea" build the second. Why a change was rejected is the person's own turn. A turn
may say that its run worked on another flow (``elsewhere``) or that its accepted change was taken back (``undone``),
and which change it is about (``change``), so an accept or a reject is read as about its own run. All
are worded here, so no model takes that flow's files and steps for this one's (:class:`ChatTurn` is the shape a request
carries).

The caller applies the values rule (:func:`flowfile_core.ai.data_rule.turns_that_may_go`) first, on the turns as the
browser sent them: this module shortens and joins turns, so the app's fixed lines may no longer read the same after it.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Final, Literal, NamedTuple

from pydantic import BaseModel, field_validator

NEWEST: Final[int] = 4
"""How many of the last turns stay whole for as long as anything older can still be shortened or left out."""

OLD_REPLY_CHARS: Final[int] = 240
OLD_WORDS_CHARS: Final[int] = 400

AGENT_CHARS: Final[int] = 32_000
AGENT_TURN_CHARS: Final[int] = 2_000

LIST_CHARS: Final[int] = 4_000
"""How long a reply's list may be and still go whole where a turn's own limit is shorter; never more than half the
room of the whole chat."""

CHANGE_ID_CHARS: Final[int] = 64

NAME_CHARS: Final[int] = 80

_STAGED: Final[re.Pattern[str]] = re.compile(r"^I staged a change to the flow\b")
_MODE: Final[re.Pattern[str]] = re.compile(r"^\[(?:Build|Agent|Lineage)\]\s*")
_DECIDED: Final[re.Pattern[str]] = re.compile(r"^I accepted a change\b")
_DECISION: Final[re.Pattern[str]] = re.compile(r"^\[(Accepted|Rejected)\]\s*(.*)$", re.DOTALL)
_ITEM: Final[re.Pattern[str]] = re.compile(r"^[ \t]*(?:[-*\u2022]|\d{1,3}[.)])[ \t]+\S")
_INLINE_LIST: Final[re.Pattern[str]] = re.compile(r"(?<!\S)1[.)]\s.+?(?<!\S)2[.)]\s", re.DOTALL)
_REST_LEFT_OUT: Final[str] = "\n(The rest of this list is left out.)"


def change_id(value: Any) -> str | None:
    """A turn's ``change`` as the browser sent it, at most :data:`CHANGE_ID_CHARS`; anything but text is no id."""
    return value.strip()[:CHANGE_ID_CHARS] or None if isinstance(value, str) else None


class ChatTurn(BaseModel):
    """One settled turn of the chat before a request, as the browser sends it. ``values`` false says a reply was
    written with no data. ``elsewhere`` names the flow a run's reply worked on when it is not the flow of this
    request, and ``undone`` says the person took the accepted change back. ``change`` is an opaque id that a run's
    staged reply and its ``[Accepted]`` or ``[Rejected]`` line share; one too long is cut, never refused."""

    role: Literal["user", "assistant"]
    content: str
    values: bool = True
    elsewhere: str | None = None
    undone: bool = False
    change: str | None = None

    @field_validator("change", mode="before")
    @classmethod
    def _short_id(cls, value: Any) -> str | None:
        return change_id(value)

    @field_validator("elsewhere")
    @classmethod
    def _named(cls, name: str | None) -> str | None:
        return " ".join(name.split())[:200] or None if name else None


class Turn(NamedTuple):
    """One turn of the chat: who said it (``user`` or ``assistant``), what, and whether it may quote data values."""

    role: str
    content: str
    values: bool = True


class Memory(NamedTuple):
    """The turns a request carries, oldest first, and how many earlier ones were left out."""

    turns: list[Turn]
    left_out: int


def _cut(text: str, room: int) -> str:
    return text if len(text) <= room else (text[: max(room - 3, 0)].rstrip() + "...")[:room]


def _list_lines(lines: Sequence[str]) -> list[int]:
    found = [i for i, line in enumerate(lines) if _ITEM.match(line)]
    return found if len(found) > 1 else []


def offers_list(text: str) -> bool:
    """Whether ``text`` holds a numbered or bulleted list, one item per line or numbered within a line."""
    return bool(_list_lines(text.splitlines())) or _INLINE_LIST.search(text) is not None


def _split(text: str) -> tuple[str, str, str]:
    """``text`` as what stands before its list, the list whole with the line before it and the lines under its last
    item, and what stands after; a list written within a line is the whole text."""
    lines = text.splitlines()
    items = _list_lines(lines)
    if not items:
        return "", text, ""
    start = next((i for i in range(items[0] - 1, -1, -1) if lines[i].strip()), items[0])
    end = items[-1] + 1
    while end < len(lines) and lines[end].strip():
        end += 1
    return tuple("\n".join(part).strip() for part in (lines[:start], lines[start:end], lines[end:]))


def _fit(text: str, room: int, list_room: int = 0) -> str:
    """``text`` in ``room`` characters. A text with a list keeps that list whole when it fits ``list_room`` (or
    ``room``), after as much of what stands before it as ``room`` holds, a ``...`` where text is left out; a longer
    list ends after a whole item and says that the rest is left out."""
    if len(text) <= room or not offers_list(text):
        return _cut(text, room)
    head, offer, tail = _split(text)
    marks = (len("...\n\n") if head else 0) + (len("\n...") if tail else 0)
    limit = max(room, list_room) - marks
    if len(offer) > limit:
        lines = offer.splitlines()
        shorter = ("\n".join(lines[:i]).rstrip() + _REST_LEFT_OUT for i in reversed(_list_lines(lines)[1:]))
        offer = next((kept for kept in shorter if len(kept) <= limit), "")
        if not offer:
            return _cut(text, room)
    if tail:
        offer += "\n..."
    if not head:
        return offer
    before = min(room, room + list_room - len(offer) - 2)
    return f"{_cut(head, before)}\n\n{offer}"


def _shorter_list(text: str) -> str:
    """An older reply that holds a list: the list whole, and of the rest what any older reply keeps."""
    return min(text, _fit(text, OLD_REPLY_CHARS, len(text)), key=len)


@dataclass
class _Said:
    role: str
    content: str
    values: bool = True
    elsewhere: str | None = None
    undone: bool = False
    change: str | None = None
    decision: str | None = None
    did: str = ""


def _worded(said: _Said) -> str:
    """A turn's text after what became of it: the other flow it was about, and whether its change is in the flow."""
    place = f'another flow, "{_cut(" ".join(said.elsewhere.split()), NAME_CHARS)}"' if said.elsewhere else ""
    where = "that flow" if place else "the flow"
    if said.role == "user":
        taken_back = said.undone and _DECIDED.match(said.content)
        after = f" (Taken back since; it is not in {where}.)" if taken_back else ""
        return f"(About {place}, not this one.) {said.content}{after}" if place else f"{said.content}{after}"
    parts = [f"This was in {place}; its files and steps are not in this one."] if place else []
    if said.undone:
        parts.append(f"The person accepted this change and then took it back; it is not in {where}.")
    elif said.decision == "Accepted":
        parts.append(f"The person accepted this change; it is in {where}.")
    elif said.decision == "Rejected":
        parts.append(f"The person rejected this change; it is not in {where}.")
    if said.did:
        parts.append(f"What it did: {said.did}")
    return " ".join([*parts, said.content])


def joined(turns: Iterable[Any]) -> list[Turn]:
    """The turns as the model reads them (:func:`_joined`), none cut, for a place that sends the chat whole."""
    return _joined(turns)


def _joined(turns: Iterable[Any]) -> list[Turn]:
    """``turns`` without empty ones, the app's ``[Accepted]`` or ``[Rejected]`` line joined to the reply that staged
    its change, so what became of a change is never read apart from the change: the one with the same ``change`` id,
    or, where neither has an id, the newest one of the same flow with no decision yet. A line whose reply is not there
    stays the person's own turn, in words that point at no reply, as does the reason of a reject."""
    out: list[_Said] = []
    for turn in turns:
        content = (turn.content or "").strip()
        if not content or turn.role not in ("user", "assistant"):
            continue
        values = getattr(turn, "values", True) is not False
        elsewhere, undone = getattr(turn, "elsewhere", None), bool(getattr(turn, "undone", False))
        change = getattr(turn, "change", None)
        decision = _DECISION.match(content) if turn.role == "user" else None
        waits = (s for s in reversed(out) if s.role == "assistant" and not s.decision and s.change == change)
        if change is None:
            waits = (s for s in waits if _STAGED.match(s.content) and s.elsewhere == elsewhere)
        staged = next(waits, None) if decision else None
        if decision is not None and staged is None:
            what, note = decision.groups()
            content = f"I {what.lower()} a change{f': {note.strip()}' if note.strip() else '.'}"
        if decision is None or staged is None:
            out.append(_Said(turn.role, content, values, elsewhere, undone, change))
            continue
        what, note = decision.groups()
        note = note.strip()
        staged.decision = what
        staged.undone = staged.undone or undone
        if what == "Accepted":
            staged.did = note
        elif note:
            out.append(_Said("user", f"I rejected that change: {note}", values, elsewhere))
    return [Turn(s.role, _worded(s), s.values) for s in out]


def remember(turns: Iterable[Any], room: int, turn_room: int) -> Memory:
    """The conversation in at most ``room`` characters, each turn (``role`` and ``content``, with a
    :class:`ChatTurn`'s marks when it has them) at most ``turn_room``, a reply's list aside (:data:`LIST_CHARS`).

    While it is too long, oldest first: replies older than the last :data:`NEWEST` turns are shortened, a reply that
    holds a list down to that list, then the replies without one are left out, then those with one, then the person's
    older words are shortened, then left out. The newest turns go the same way: the replies before the last turn first,
    then a last reply is shortened to what is left, and only then the person's newest words go, the last turn never."""
    list_room = min(LIST_CHARS, room // 2)
    kept: list[Turn | None] = [
        t._replace(content=_cut(t.content, turn_room) if t.role == "user" else _fit(t.content, turn_room, list_room))
        for t in _joined(turns)
    ]
    total = len(kept)
    size = sum(len(t.content) for t in kept if t)
    older = range(max(total - NEWEST, 0))
    newest = range(len(older), max(total - 1, 0))
    kinds = ["user" if t.role == "user" else "list" if offers_list(t.content) else "reply" for t in kept if t]
    replies = (
        ("reply", lambda text: _cut(text, OLD_REPLY_CHARS)),
        ("list", _shorter_list),
        ("reply", None),
        ("list", None),
    )
    words = (("user", lambda text: _cut(text, OLD_WORDS_CHARS)), ("user", None))
    for where, kind, shorten in [
        *((older, *step) for step in (*replies, *words)),
        *((newest, *step) for step in replies),
    ]:
        for i in where:
            turn = kept[i]
            if size <= room:
                break
            if turn is None or kinds[i] != kind:
                continue
            shorter = turn._replace(content=shorten(turn.content)) if shorten else None
            size -= len(turn.content) - (len(shorter.content) if shorter else 0)
            kept[i] = shorter
    for i in [*(i for i in newest if kept[i] is not None), None]:
        if size <= room:
            break
        last = kept[-1]
        left = room - (size - len(last.content))
        if i is None or (last.role == "assistant" and left >= OLD_REPLY_CHARS):
            kept[-1] = last._replace(content=_fit(last.content, left))
            break
        size -= len(kept[i].content)
        kept[i] = None
    left = [t for t in kept if t is not None]
    return Memory(left, total - len(left))


def newest_that_fit(sizes: Sequence[int], room: int) -> int:
    """The position the chat starts at when only its newest messages, of these ``sizes``, go in ``room``; the last one
    always goes."""
    start = max(len(sizes) - 1, 0)
    left = room - sum(sizes[start:])
    while start > 0 and sizes[start - 1] <= left:
        start -= 1
        left -= sizes[start]
    return start


def left_out_line(count: int) -> str:
    """How a model is told that ``count`` earlier messages are not among those it reads; empty for none."""
    if count <= 0:
        return ""
    return f"({count} earlier {'message is' if count == 1 else 'messages are'} left out.)"


LATEST_MESSAGE: Final[str] = "User's latest message: "
TRANSCRIPT_TAIL: Final[str] = "\n\nUse the conversation above as the context for what to build."
_TRANSCRIPT_TURN: Final[re.Pattern[str]] = re.compile(r"^(?:User|Assistant): ", re.MULTILINE)
ASK_WHEN_MISSING: Final[str] = (
    "When the latest message points at something said before that is not shown here, such as an idea, a list or a "
    "name, say that you cannot see it any more and ask what it was; never guess it and never build something else in "
    "its place."
)
_OPENING: Final[str] = (
    "The user previously had this conversation in the AI drawer, oldest first (the chat assistant operates "
    "read-only and only suggests; you are the agent that actually applies changes).\n"
    "What the user said in it still holds for this request: what a word means, how to name something, what to leave "
    "out, which idea they picked. Where the user changed their mind, their latest words count. A change the person "
    "accepted is in the flow already, so do not build it again; one they rejected is not wanted.\n"
    "Build only what the latest message asks for.\n"
    "A change marked as in another flow is not in this one, and neither are its files and steps: use only the files "
    "and steps the latest message names or this flow already has, never another flow's. A change the person took back "
    f"is not in the flow either.\n{ASK_WHEN_MISSING}"
)


_SINCE: Final[str] = (
    "This was said in the chat since your last run began, oldest first; it still holds for this request. "
    "A change marked as in another flow is not in this one, and neither are its files and steps. When the latest "
    "message points at something said before that you cannot see here or above, say so and ask what it was; never "
    "guess it."
)


def said_since(turns: Sequence[Any], words: str, at: int | None = None) -> list[Any]:
    """The turns after the message a session ran for last, which its own messages do not hold; none when that message
    is not among ``turns`` or only the run's ending followed it. ``words`` is what the person typed for the session,
    that message last, and ``at`` where it stood in the chat: of several turns with its words the nearest is taken."""
    said = [_MODE.sub("", t.content or "").strip() if t.role == "user" else "" for t in turns]
    found = [i for i, text in enumerate(said) if text and (words == text or words.endswith(f"\n{text}"))]
    if not found:
        return []
    ran = found[-1] if at is None else min(found, key=lambda i: (abs(i - at), -i))
    after = list(turns[ran + 1 :])
    return after if len(after) > 1 else []


def _transcript(memory: Memory) -> str:
    lines = [f"{'User' if t.role == 'user' else 'Assistant'}: {t.content}" for t in memory.turns]
    if memory.left_out:
        lines.insert(0, left_out_line(memory.left_out))
    return "\n\n".join(lines)


def agent_prompt(message: str, turns: Sequence[Any], opening: str = _OPENING) -> str:
    """The agent's request: ``message``, after the conversation it was asked in when there is one."""
    memory = remember(turns, AGENT_CHARS, AGENT_TURN_CHARS)
    if not memory.turns:
        return message
    return f"{opening}\n\n{_transcript(memory)}\n\n---\n\n{LATEST_MESSAGE}{message}{TRANSCRIPT_TAIL}"


def follow_up_prompt(message: str, turns: Sequence[Any]) -> str:
    """A follow-up to a session that still holds its messages: ``message`` after what was :func:`said_since`."""
    return agent_prompt(message, turns, _SINCE)


def latest_message(prompt: str) -> str:
    """The person's own last message of a prompt :func:`agent_prompt` made, else the prompt."""
    _, marker, rest = prompt.rpartition(LATEST_MESSAGE)
    return rest.replace(TRANSCRIPT_TAIL, "", 1).strip() if marker else prompt


def earlier_turns(prompt: str | None) -> int:
    """How many earlier turns a prompt :func:`agent_prompt` made carries; none for a plain message."""
    if not prompt or latest_message(prompt) == prompt:
        return 0
    before = prompt.rpartition(LATEST_MESSAGE)[0]
    return max(len(_TRANSCRIPT_TURN.findall(before)), 1)


__all__ = [
    "AGENT_CHARS",
    "AGENT_TURN_CHARS",
    "ChatTurn",
    "Memory",
    "Turn",
    "agent_prompt",
    "change_id",
    "earlier_turns",
    "joined",
    "follow_up_prompt",
    "latest_message",
    "left_out_line",
    "newest_that_fit",
    "offers_list",
    "remember",
    "said_since",
]
