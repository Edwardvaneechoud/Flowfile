"""A table's or a column's facts: Flowfile's ``notes`` kind of fact in the semantic ledger.

The value is one list of entries, newest first, each ``{"text", "question", "at"}``: ``text`` one line of 1 to
``TEXT_CHARS`` characters, ``question`` the question it came from (optional, at most ``QUESTION_CHARS``) and ``at`` the
ISO date it was kept (optional); at most ``MAX_ENTRIES``, no text twice. Like a column's data rules the whole list is
one fact, proposed whole, so a change waits for review like any other proposal. In words a person reads an entry is a
fact and the list is Facts.

:func:`register` makes the kind known to glosslayer once per process; ``host`` calls it where the ledger is built, since
a process that has not registered it reads the list but cannot propose it. :func:`comparable` is the one comparison
that tells whether a fact is kept already (the browser's ``semanticFacts.ts::factKey`` mirrors it).

Every ``glosslayer`` import is function-local, so core imports without it.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from typing import Any

ATTRIBUTE = "notes"
MAX_ENTRIES = 50
TEXT_CHARS = 1000
QUESTION_CHARS = 200
_KEYS = frozenset({"text", "question", "at"})

_registered = False


def register() -> None:
    """Make the ``notes`` kind known to glosslayer for tables and columns, once per process."""
    global _registered
    if _registered:
        return
    from glosslayer import register_attribute

    register_attribute(ATTRIBUTE, ["dataset", "field"], validate=validate, detail=True)
    _registered = True


def validate(value: Any) -> list[dict[str, str]]:
    """``value`` as it is stored: a list of entries with only the keys they hold. Refuses anything else: no list, more
    than ``MAX_ENTRIES`` entries, an entry with another key, a text that is blank, longer than ``TEXT_CHARS`` or more
    than one line, a question longer than ``QUESTION_CHARS``, a date that is no ISO date, or one text twice.

    Each refusal is a sentence a person reads. ``SemanticModelService.propose`` runs this before glosslayer does, so
    the 422 says it as written, without the attribute name glosslayer puts in front of a validator's message."""
    if not isinstance(value, list):
        raise ValueError("The facts must be a list.")
    if len(value) > MAX_ENTRIES:
        raise ValueError(f"A table or a column holds at most {MAX_ENTRIES} facts. Remove one first.")
    out: list[dict[str, str]] = []
    seen: set[str] = set()
    for entry in value:
        kept = _entry(entry)
        key = comparable(kept["text"])
        if key in seen:
            raise ValueError("The same fact is in the list twice.")
        seen.add(key)
        out.append(kept)
    return out


def _entry(entry: Any) -> dict[str, str]:
    if not isinstance(entry, dict) or not set(entry) <= _KEYS:
        raise ValueError("Each fact holds its text and, if known, its question and date, nothing else.")
    text = entry.get("text")
    if not isinstance(text, str) or not text.strip() or len(text) > TEXT_CHARS or text.splitlines() != [text]:
        raise ValueError(f"A fact is one line of 1 to {TEXT_CHARS} characters.")
    out = {"text": text}
    question = entry.get("question")
    if question is not None:
        if not isinstance(question, str) or len(question) > QUESTION_CHARS:
            raise ValueError(f"A fact's question is text of at most {QUESTION_CHARS} characters.")
        if question.strip():
            out["question"] = question
    at = entry.get("at")
    if at is not None:
        if not isinstance(at, str) or not _is_date(at):
            raise ValueError("A fact's date is an ISO date, such as 2026-12-11.")
        out["at"] = at
    return out


def _is_date(text: str) -> bool:
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True


def comparable(text: str) -> str:
    """``text`` as facts are compared: lower case, runs of whitespace as one space, a closing full stop ignored."""
    line = " ".join(str(text).lower().split())
    return line[:-1].rstrip() if line.endswith(".") else line


def holds(texts: Iterable[str], text: str) -> bool:
    """Whether ``texts`` hold ``text`` already, compared by :func:`comparable`."""
    key = comparable(text)
    return any(comparable(t) == key for t in texts)


def entries(value: Any) -> list[dict[str, Any]]:
    """A stored list's entries that have a text, newest first; a value that is no list reads as none."""
    if not isinstance(value, list):
        return []
    return [e for e in value if isinstance(e, dict) and isinstance(e.get("text"), str) and e["text"].strip()]


def with_fact(listing: list[dict[str, Any]], text: str, *, question: str | None, at: str) -> list[dict[str, Any]]:
    """``listing`` with ``text`` first, kept with ``question`` (whitespace collapsed, cut to ``QUESTION_CHARS``) and
    the ISO date ``at``."""
    entry: dict[str, Any] = {"text": " ".join(text.split())}
    asked = " ".join((question or "").split())[:QUESTION_CHARS]
    if asked:
        entry["question"] = asked
    entry["at"] = at
    return [entry, *listing]
