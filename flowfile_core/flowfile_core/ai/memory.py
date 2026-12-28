"""What an AI request remembers of the chat before it.

Every place that reads the chat takes the whole conversation and cuts it to a size, never to a number of turns: with
a turn count, one accepted change and one short question pushed a definition the person gave out of view.
:func:`remember` keeps everything while it fits. Past that the assistant's older replies are shortened, then left out,
before anything the person said is, since the person's words are what later requests build on. A reply that offers a
list (ideas, options, steps) keeps that list whole or is left out whole, after the other replies and the oldest first:
half a list made "build the third idea" build the second. Why a change was rejected is the person's own turn. A turn
may say that its run worked on another flow (``elsewhere``) or that its accepted change was taken back (``undone``),
and which change it is about (``change``), so an accept or a reject is read as about its own run. All
are worded here, as what the app knows and no more: that a change was accepted says nothing of what the flow holds
now, and that a reply was about another flow says nothing of which files this one reads (:class:`ChatTurn` is the
shape a request carries). Before a reply the app's words stand in brackets, so no model takes them for its own.

What a request is told to do with the chat is sent only when it applies (:func:`agent_prompt`): not to build an
accepted change again when a turn that goes is marked accepted, to take nothing from another flow when one is marked
so, and to ask and not guess when part of the chat is not shown (:class:`Memory` says which).

A place whose chat is one section of a single message (a data question, the table finder, a failed run's fix) asks
for the older replies short from the start (``short_replies``): nothing of that message is reused by a later one, so a
reply cut there costs no cache, and in a long chat most of the section was the assistant's own old replies.

A run of several calls reads the whole chat once, in its first call. Its later calls get the shorter request of
:func:`later_request`: the person's latest message after the chat in a smaller size, where the replies give way before
the person's words but for the latest ones, which "do it" answers (``words_last``), or, where a plan already says what
to do and the call writes nothing, after what the person themselves said, once the chat is too long for that size.

The caller applies the values rule (:func:`flowfile_core.ai.data_rule.turns_that_may_go`) first, on the turns as the
browser sent them: this module shortens and joins turns, so the app's fixed lines may no longer read the same after it.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from itertools import accumulate
from typing import Annotated, Any, Final, Literal, NamedTuple

from pydantic import BaseModel, BeforeValidator, field_validator

NEWEST: Final[int] = 4
"""How many of the last turns stay whole for as long as anything older can still be shortened or left out."""

OLD_REPLY_CHARS: Final[int] = 240
OLD_WORDS_CHARS: Final[int] = 400

AGENT_CHARS: Final[int] = 32_000
AGENT_TURN_CHARS: Final[int] = 2_000

LIST_CHARS: Final[int] = 4_000
"""How long a reply's list may be and still go whole where a turn's own limit is shorter; never more than half the
room of the whole chat."""

LATER_CHARS: Final[int] = 8_000
"""How much of the chat before a request goes with each call of a run after the first (:func:`later_request`)."""

TURN_MAX_CHARS: Final[int] = 8_000
"""The most of one turn that is taken from a request and looked through for a list: twice what any place sends of it."""

HISTORY_MAX_TURNS: Final[int] = 500
"""The most turns taken from a request, the newest."""

CHANGE_ID_CHARS: Final[int] = 64

NAME_CHARS: Final[int] = 80

_STAGED: Final[re.Pattern[str]] = re.compile(r"^I staged a change to the flow\b")
_MODE: Final[re.Pattern[str]] = re.compile(r"^\[(?:Build|Agent|Lineage)\]\s*")
_DECIDED: Final[re.Pattern[str]] = re.compile(r"^I accepted a change\b")
_DECISION: Final[re.Pattern[str]] = re.compile(r"^\[(Accepted|Rejected)\]\s*(.*)$", re.DOTALL)
_ITEM: Final[re.Pattern[str]] = re.compile(r"^[ \t]*(?:[-*\u2022]|\d{1,3}[.)])[ \t]+\S")
_INLINE_FIRST: Final[re.Pattern[str]] = re.compile(r"(?<!\S)1[.)]\s")
_INLINE_SECOND: Final[re.Pattern[str]] = re.compile(r"(?<!\S)2[.)]\s")
_ONE_QUESTION: Final[re.Pattern[str]] = re.compile(
    r"(?!(?:please\s+)?(?:can|could|would|will)\s+you\b)[^.!:;\n]*\?", re.IGNORECASE
)
_REST_LEFT_OUT: Final[str] = "\n(The rest of this list is left out.)"
_MIDDLE_LEFT_OUT: Final[str] = "\n(The middle of this message is left out.)\n"


def change_id(value: Any) -> str | None:
    """A turn's ``change`` as the browser sent it, at most :data:`CHANGE_ID_CHARS`; anything but text is no id."""
    return value.strip()[:CHANGE_ID_CHARS] or None if isinstance(value, str) else None


class ChatTurn(BaseModel):
    """One settled turn of the chat before a request, as the browser sends it. ``values`` false says a reply was
    written with no data. ``elsewhere`` names the flow a run's reply worked on when it is not the flow of this
    request, and ``undone`` says the person took the accepted change back. ``change`` is an opaque id that a run's
    staged reply and its ``[Accepted]`` or ``[Rejected]`` line share.
    A turn (:data:`TURN_MAX_CHARS`) or an id too long is cut, never refused."""

    role: Literal["user", "assistant"]
    content: str
    values: bool = True
    elsewhere: str | None = None
    undone: bool = False
    change: str | None = None

    @field_validator("content", mode="before")
    @classmethod
    def _bounded(cls, value: Any) -> Any:
        return value[:TURN_MAX_CHARS] if isinstance(value, str) else value

    @field_validator("change", mode="before")
    @classmethod
    def _short_id(cls, value: Any) -> str | None:
        return change_id(value)

    @field_validator("elsewhere")
    @classmethod
    def _named(cls, name: str | None) -> str | None:
        return " ".join(name.split())[:200] or None if name else None


def newest_turns(turns: Any) -> Any:
    """The last :data:`HISTORY_MAX_TURNS` of the turns a request carries, before any of them is read."""
    return turns[-HISTORY_MAX_TURNS:] if isinstance(turns, list) else turns


History = Annotated[list[ChatTurn], BeforeValidator(newest_turns)]
"""The chat a request carries: cut by turn (:class:`ChatTurn`) and by count, never refused for its size."""


class Turn(NamedTuple):
    """One turn of the chat: who said it (``user`` or ``assistant``), what, and whether it may quote data values."""

    role: str
    content: str
    values: bool = True


ACCEPTED: Final[str] = "accepted"
ELSEWHERE: Final[str] = "elsewhere"


class Memory(NamedTuple):
    """The turns a request carries, oldest first, and how many earlier ones were left out. ``cut`` says a turn that
    goes was shortened, and ``marks`` which of :data:`ACCEPTED` and :data:`ELSEWHERE` the turns that go carry.
    ``held_back`` is the caller's to set: the chat held a turn that was never given to :func:`remember`, such as a
    reply the data rule keeps from this model."""

    turns: list[Turn]
    left_out: int
    cut: bool = False
    marks: frozenset[str] = frozenset()
    held_back: bool = False

    @property
    def whole(self) -> bool:
        """Whether every turn goes as it was said: none left out and none cut short."""
        return not (self.left_out or self.cut)


def _cut(text: str, room: int) -> str:
    return text if len(text) <= room else (text[: max(room - 3, 0)].rstrip() + "...")[:room]


def without_middle(text: str, room: int) -> str:
    """``text`` in ``room`` characters, its middle left out with a line that says so: what a long message asks for
    stands at its start or at its end, before or after what was pasted in it."""
    if len(text) <= room:
        return text
    left = max(room - len(_MIDDLE_LEFT_OUT), 0)
    return f"{text[: left - left // 2].rstrip()}{_MIDDLE_LEFT_OUT}{text[len(text) - left // 2 :].lstrip()}"


def _list_lines(lines: Sequence[str]) -> list[int]:
    found = [i for i, line in enumerate(lines) if _ITEM.match(line)]
    return found if len(found) > 1 else []


def offers_list(text: str) -> bool:
    """Whether ``text`` holds a numbered or bulleted list, one item per line or numbered within a line. Every part of
    it reads ``text`` once: one pattern from ``1.`` to ``2.`` starts again at each ``1.`` that no ``2.`` follows."""
    if _list_lines(text.splitlines()):
        return True
    first = _INLINE_FIRST.search(text)
    return first is not None and _INLINE_SECOND.search(text, first.end() + 1) is not None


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
    list ends after a whole item and says that the rest is left out. A list is looked for in the first
    :data:`TURN_MAX_CHARS` only, whoever calls."""
    if len(text) <= room:
        return text
    text = _cut(text, TURN_MAX_CHARS)
    if not offers_list(text):
        return _cut(text, room)
    head, offer, tail = _split(text)
    marks = (len("...\n\n") if head else 0) + (len("\n...") if tail else 0)
    limit = max(room, list_room) - marks
    if len(offer) > limit:
        lines = offer.splitlines()
        offer = "\n".join(lines)
        starts = [0, *accumulate(len(line) + 1 for line in lines)]
        shorter = (offer[: starts[i]].rstrip() + _REST_LEFT_OUT for i in reversed(_list_lines(lines)[1:]))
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


def _latest_reply(text: str, room: int) -> str:
    """A reply the person's next words most likely answer, in ``room`` characters; a list longer than that whole."""
    return max(_fit(text, room, OLD_REPLY_CHARS), _shorter_list(text), key=len)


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
    """A turn's text after what the app knows became of it: the other flow it was said in, and whether the person
    accepted, rejected or took back its change. Before a reply these words stand in brackets."""
    place = f'another flow, "{_cut(" ".join(said.elsewhere.split()), NAME_CHARS)}"' if said.elsewhere else ""
    where = "that flow" if place else "the flow"
    if said.role == "user":
        taken_back = said.undone and _DECIDED.match(said.content)
        after = f" (Taken back since; it is not in {where}.)" if taken_back else ""
        return f"(About {place}, not this one.) {said.content}{after}" if place else f"{said.content}{after}"
    parts = [f"This was in {place}, not this one."] if place else []
    if said.undone:
        parts.append(f"The person accepted this change and then took it back; it is not in {where}.")
    elif said.decision == "Accepted":
        parts.append("The person accepted this change.")
    elif said.decision == "Rejected":
        parts.append(f"The person rejected this change; it is not in {where}.")
    if said.did:
        parts.append(f"What it did: {said.did}")
    return f"({' '.join(parts)}) {said.content}" if parts else said.content


def _marks(said: _Said) -> set[str]:
    """Which marks a turn carries: said in another flow, or an accepted change of this flow that was not taken back.
    A change accepted in another flow was never built in this one, so it is no change to keep from building again."""
    if said.elsewhere:
        return {ELSEWHERE}
    accepted = said.decision == "Accepted" or (said.role == "user" and _DECIDED.match(said.content))
    return {ACCEPTED} if accepted and not said.undone else set()


def joined(turns: Iterable[Any]) -> list[Turn]:
    """The turns as the model reads them (:func:`_joined`), none cut, for a place that sends the chat whole."""
    return _joined(turns)


def _joined(turns: Iterable[Any]) -> list[Turn]:
    return [Turn(s.role, _worded(s), s.values) for s in _said(turns)]


def _said(turns: Iterable[Any]) -> list[_Said]:
    """``turns`` without empty ones, the app's ``[Accepted]`` or ``[Rejected]`` line joined to the reply that staged
    its change, so what became of a change is never read apart from the change: the one with the same ``change`` id,
    or, where neither has an id, the newest one of the same flow with no decision yet. A line whose reply is not there
    stays the person's own turn, in words that point at no reply, as does the reason of a reject. The replies that
    wait for a decision are kept by what a line names them with, so a chat of any length is read once."""
    out: list[_Said] = []
    waiting: dict[tuple[str, str | None], list[_Said]] = {}
    for turn in turns:
        if isinstance(turn, _Said):
            out.append(turn)
            continue
        content = (turn.content or "").strip()
        if not content or turn.role not in ("user", "assistant"):
            continue
        values = getattr(turn, "values", True) is not False
        elsewhere, undone = getattr(turn, "elsewhere", None), bool(getattr(turn, "undone", False))
        change = getattr(turn, "change", None)
        decision = _DECISION.match(content) if turn.role == "user" else None
        waits = waiting.setdefault(("flow", elsewhere) if change is None else ("change", change), [])
        staged = waits.pop() if decision and waits else None
        if decision is not None and staged is None:
            what, note = decision.groups()
            content = f"I {what.lower()} a change{f': {note.strip()}' if note.strip() else '.'}"
        if decision is None or staged is None:
            out.append(_Said(turn.role, content, values, elsewhere, undone, change))
            if turn.role == "assistant" and (change is not None or _STAGED.match(content)):
                waits.append(out[-1])
            continue
        what, note = decision.groups()
        note = note.strip()
        staged.decision = what
        staged.undone = staged.undone or undone
        if what == "Accepted":
            staged.did = note
        elif note:
            out.append(_Said("user", f"I rejected that change: {note}", values, elsewhere))
    return out


def remember(
    turns: Iterable[Any], room: int, turn_room: int, *, short_replies: bool = False, words_last: bool = False
) -> Memory:
    """The conversation in at most ``room`` characters, each turn (``role`` and ``content``, with a
    :class:`ChatTurn`'s marks when it has them) at most ``turn_room``, a reply's list aside (:data:`LIST_CHARS`).

    ``short_replies`` takes the first step below also for a chat that fits: every reply older than the last
    :data:`NEWEST` turns that holds no list goes at :data:`OLD_REPLY_CHARS`. The person's words, a reply with a list
    and the newest turns stay whole while the chat fits.

    While it is too long, oldest first: replies older than the last :data:`NEWEST` turns are shortened, a reply that
    holds a list down to that list, then the replies without one are left out, then those with one, then the person's
    older words are shortened, then left out. The newest turns go the same way: the replies before the last turn first,
    then a last reply is shortened to what is left, and only then the person's newest words go, the last turn never.

    ``words_last`` is for a small room, which two new replies with a long list can fill: the newest replies then give
    way before the person's older words too. A quarter of the room is kept for the latest of them, since "do it" says
    nothing without the reply it answers: the newest reply is cut to that, and the one before it stays when it fits
    beside it. The newest list stays too, when it is among the newest turns. These go after the person's older words,
    and a last reply gets back what is left. Of the older words the turns that only ask something go first: a question
    says nothing a later step has to follow, where "25 means 25 percent", said once and early, does. "Can you leave
    returns out?" is an order.

    The answer also says whether a turn that goes was cut short, and which marks the turns that go carry."""
    list_room = min(LIST_CHARS, room // 2)
    said = _said(turns)
    worded = [Turn(s.role, _worded(s), s.values) for s in said]
    kept: list[Turn | None] = [
        t._replace(content=_cut(t.content, turn_room) if t.role == "user" else _fit(t.content, turn_room, list_room))
        for t in worded
    ]
    total = len(kept)
    size = sum(len(t.content) for t in kept if t)
    older = range(max(total - NEWEST, 0))
    newest = range(len(older), max(total - 1, 0))
    last = range(max(total - 1, 0), total)
    kinds = ["user" if t.role == "user" else "list" if offers_list(t.content) else "reply" for t in kept if t]
    replies = (
        ("reply", lambda text: _cut(text, OLD_REPLY_CHARS)),
        ("list", _shorter_list),
        ("reply", None),
        ("list", None),
    )
    words = (("user", lambda text: _cut(text, OLD_WORDS_CHARS)), ("user", None))
    steps = [
        *((older, *step) for step in (*replies, *words)),
        *((newest, *step) for step in replies),
    ]
    if words_last:
        for i in older:
            if kinds[i] == "user" and _ONE_QUESTION.fullmatch(said[i].content):
                kinds[i] = "question"
        latest: list[int] = []
        spare = kept_for_latest = room // 4
        for i in (*last, *reversed(newest)):
            if kinds[i] != "user" and (not latest or len(kept[i].content) <= spare):
                latest.append(i)
                spare -= len(kept[i].content)
        others = [i for i in newest if i not in latest]
        newest_list = next((i for i in (*last, *reversed(newest)) if kinds[i] == "list"), None)
        steps = [
            *((older, *step) for step in replies),
            *((others, *step) for step in replies[:3]),
            *((latest, kind, lambda text: _latest_reply(text, kept_for_latest)) for kind in ("reply", "list")),
            ([i for i in others if i != newest_list], "list", None),
            (older, "question", None),
            *((older, *step) for step in words),
            (newest, "reply", None),
            (newest, "list", None),
        ]
    ending = kept[-1] if kept else None
    for at, (where, kind, shorten) in enumerate(steps):
        always = short_replies and at == 0
        for i in where:
            turn = kept[i]
            if size <= room and not always:
                break
            if turn is None or kinds[i] != kind:
                continue
            shorter = turn._replace(content=shorten(turn.content)) if shorten else None
            size -= len(turn.content) - (len(shorter.content) if shorter else 0)
            kept[i] = shorter
    least = OLD_REPLY_CHARS
    if ending is not None and kept[-1] != ending:
        least = min(least, len(kept[-1].content))
        size += len(ending.content) - len(kept[-1].content)
        kept[-1] = ending
    for i in [*(i for i in newest if kept[i] is not None), None]:
        if size <= room:
            break
        last = kept[-1]
        left = room - (size - len(last.content))
        if i is None or (last.role == "assistant" and left >= least):
            kept[-1] = last._replace(content=_fit(last.content, left))
            break
        size -= len(kept[i].content)
        kept[i] = None
    left = [t for t in kept if t is not None]
    cut = any(t is not None and t.content != whole.content for whole, t in zip(worded, kept, strict=True))
    marks = frozenset(mark for s, t in zip(said, kept, strict=True) if t is not None for mark in _marks(s))
    return Memory(left, total - len(left), cut, marks)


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
NOT_AGAIN: Final[str] = "Do not build again a change marked as accepted, unless the latest message asks for it."
NOT_FROM_ELSEWHERE: Final[str] = (
    "Take no file or step from a turn marked as in another flow, unless the latest message asks for it."
)
ONLY_LATEST: Final[str] = "Build only what the latest message asks for."
_STILL_HOLDS: Final[str] = (
    "What the user said in it still holds for this request: what a word means, how to name something, what to leave "
    "out, which idea they picked. Where the user changed their mind, their latest words count."
)
_LATER: Final[str] = (
    "You read the conversation before this request when this run began. This is what the user said in it, "
    f"oldest first.\n{_STILL_HOLDS}"
)
_OPENING: Final[str] = (
    "The user previously had this conversation in the AI drawer, oldest first (the chat assistant operates "
    f"read-only and only suggests; you are the agent that actually applies changes).\n{_STILL_HOLDS}"
)


_SINCE: Final[str] = (
    "This was said in the chat since your last run began, oldest first; it still holds for this request."
)
_ASK_SINCE: Final[str] = (
    "When the latest message points at something said before that you cannot see here or above, say so and ask what "
    "it was; never guess it."
)


def _opening(memory: Memory, unseen: bool) -> str:
    """What an agent's request says before the chat, each sentence only when it applies: not to build an accepted
    change again when a turn is marked accepted, to take nothing from another flow when a turn is marked so, and to ask
    and not guess when part of the chat is not shown (``memory`` is not whole, or ``unseen`` says so)."""
    again = f" {NOT_AGAIN}" if ACCEPTED in memory.marks else ""
    lines = [f"{_OPENING}{again}", ONLY_LATEST]
    if ELSEWHERE in memory.marks:
        lines.append(NOT_FROM_ELSEWHERE)
    if unseen or not memory.whole:
        lines.append(ASK_WHEN_MISSING)
    return "\n".join(lines)


def _since(memory: Memory, unseen: bool) -> str:
    """What a follow-up says before the turns said since the last run, by the conditions of :func:`_opening`."""
    said = [_SINCE]
    if ELSEWHERE in memory.marks:
        said.append(NOT_FROM_ELSEWHERE)
    if unseen or not memory.whole:
        said.append(_ASK_SINCE)
    return " ".join(said)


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


def _framed(message: str, memory: Memory, said: str, tail: str = TRANSCRIPT_TAIL) -> str:
    """``message`` after the turns of ``memory``, which ``said`` opens; the message alone when there are none."""
    if not memory.turns:
        return message
    return f"{said}\n\n{_transcript(memory)}\n\n---\n\n{LATEST_MESSAGE}{message}{tail}"


def agent_prompt(message: str, turns: Sequence[Any], unseen: bool = False) -> str:
    """The agent's request: ``message``, after the conversation it was asked in when there is one. ``unseen`` says the
    chat held something that is not among ``turns``, such as a reply the data rule kept back or an answer the app
    showed on a card; what is left out or cut short here is known without it."""
    memory = remember(turns, AGENT_CHARS, AGENT_TURN_CHARS)
    return _framed(message, memory, _opening(memory, unseen))


def follow_up_prompt(message: str, turns: Sequence[Any], unseen: bool = False) -> str:
    """A follow-up to a session that still holds its messages: ``message`` after what was :func:`said_since`."""
    memory = remember(turns, AGENT_CHARS, AGENT_TURN_CHARS)
    return _framed(message, memory, _since(memory, unseen))


class LaterRequest(BaseModel):
    """What the calls of a run after the first get for the request that call read with the whole chat: ``planned``
    where the run's plan in their history is enough, ``unplanned`` where there is no plan or the call needs what the
    plan leaves out (the formula a reply gave, the input it named)."""

    planned: str
    unplanned: str


def _for_later(said: Sequence[_Said]) -> Memory:
    return remember(said, LATER_CHARS, AGENT_TURN_CHARS, words_last=True)


def later_request(message: str, turns: Sequence[Any], unseen: bool = False, *, since: bool = False) -> LaterRequest:
    """The request for the calls after the one that read ``message`` with the whole chat (:func:`agent_prompt`, or
    with ``since`` :func:`follow_up_prompt`), each in :data:`LATER_CHARS` of chat.

    ``unplanned`` is the chat cut by the rules of :func:`remember` with the person's words last, and the first call's
    own text when it fits. Every call of a run without a plan gets it, since its first call answers which kind of step
    it is and nothing of what "the second idea" was. In a run with a plan the calls that write get it: a plan says
    which steps, and is told to leave expressions and other settings out.

    ``planned`` is the same text while the chat fits. Of a longer chat only the person's words go again, without the
    app's lines on an accepted change. Either way a call whose chat is cut is told to ask and not guess."""
    said = _said(turns)
    chat = _for_later(said)
    unplanned = _framed(message, chat, _since(chat, unseen) if since else _opening(chat, unseen))
    if chat.whole:
        return LaterRequest(planned=unplanned, unplanned=unplanned)
    words = _for_later([s for s in said if s.role == "user" and not _DECIDED.match(s.content)])
    lines = [_LATER, ONLY_LATEST]
    if ELSEWHERE in words.marks:
        lines.append(NOT_FROM_ELSEWHERE)
    if not words.whole:
        lines.append(ASK_WHEN_MISSING)
    return LaterRequest(planned=_framed(message, words, "\n".join(lines), ""), unplanned=unplanned)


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
    "ACCEPTED",
    "AGENT_CHARS",
    "AGENT_TURN_CHARS",
    "ChatTurn",
    "ELSEWHERE",
    "HISTORY_MAX_TURNS",
    "History",
    "LaterRequest",
    "Memory",
    "Turn",
    "agent_prompt",
    "change_id",
    "earlier_turns",
    "joined",
    "follow_up_prompt",
    "later_request",
    "latest_message",
    "left_out_line",
    "newest_that_fit",
    "newest_turns",
    "offers_list",
    "remember",
    "said_since",
    "without_middle",
]
