"""Find the catalog tables a question is about, for an ask that names no source (``find_tables`` on ``POST /ask``).

The candidates and how they are read for a model live in :mod:`flowfile_core.ai.context.catalog`, which the chat reads
too. :func:`candidate_tables` lists the tables the person may read that the sandbox can read, physical tables kept here:
those whose names hold words of the question first, then the ones glosslayer's search finds for the question, then
those it finds for the person's own earlier messages among the chat's turns that may go (never an assistant's words),
the search's taking turns with the other tables of the schemas an open flow's Catalog Readers read, then the newest,
cut at the limit. The search only orders them; every entry is a catalog row. With ``near`` (the schema or the
dashboard the question was asked from) that schema's tables, or the tables the dashboard's tiles read, come first; a
schema or dashboard the person may not read changes nothing. ``near.flow_id`` names the flow open in the person's
session: the tables its Catalog Reader nodes read come first too, and a flow that is not open in their session changes
nothing. A remote catalog's tables join the menu near the page, named, or where that catalog is of record
(``candidate_tables(remote=True)``). The menu says where it looked
first (the schema's, catalog's, dashboard's or flow's kind and name) when a table from there made it, and
:func:`sent_of` marks every entry ``offered`` and those from there ``near``, so the card can say how many tables the
assistant looked at and where first.

:func:`menu_for` makes the menu, structure only: each table's qualified name, its accepted description and its column
names with types, never a row count, a value or a statistic. ``read_withheld`` runs once over every candidate before
any text is built: a table kept from AI as a whole is left off, a kept-back column is left out, and a description
naming a kept-back column of any candidate is left out. The on-device model gets a smaller menu.

:func:`pick` has the model name up to :data:`MAX_PICKED` tables of the menu, or say why none fits, in one JSON-mode call
through :func:`call.ask_json`; code checks only that every name is on the menu and that there are at most
:data:`MAX_PICKED`, with ``ask_json``'s one repair round. The ask runs it under a clock of its own (:func:`seconds`).
The chat's turns before the question go with it as ``## The chat so far`` (:func:`ask.chat_so_far`), by the ask's rule
(:func:`ask.turns_to_send`) with the columns kept from AI in any candidate (``Menu.kept``), so the model reads which
tables the question is about.
A table's name is the catalog's (its namespace path and :func:`format_full_name`), which the ledger's keys equal.
"""

from __future__ import annotations

import functools
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from flowfile_core.ai import call as ai_call
from flowfile_core.ai import record, semantic_draft
from flowfile_core.ai.context.catalog import Offered, _offered, candidate_tables
from flowfile_core.ai.json_payload import parse_json_payload
from flowfile_core.ai.memory import Memory
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.providers.local import is_on_device
from flowfile_core.assistant import ask

SURFACE = "assistant_find_tables"
PROMPT = "assistant_find_tables"
MAX_TABLES = 20
MAX_COLUMNS = 12
LOCAL_MAX_TABLES = 8
LOCAL_MAX_COLUMNS = 8
MAX_PICKED = 3
MAX_TOKENS = 400
PICK_SECONDS = 20.0
LOCAL_PICK_SECONDS = 60.0
_UNREADABLE = frozenset({"empty_response", "parse_error", "validation_error"})  # ask_json's: no JSON object taken
_REWRITE = (
    f'Reply with one JSON object: {{"tables": [...]}} naming at most {MAX_PICKED} tables exactly as written under '
    '## Tables, or {"tables": [], "none": "<why>"} when none fits.'
)


@dataclass
class Menu:
    """The menu of tables, where the assistant looked first (``{kind, name}``) when it looked near the page, and the
    columns kept from AI in any candidate table (``kept``), those of a table kept back whole included."""

    offered: list[Offered] = field(default_factory=list)
    looked_first: dict[str, str] | None = None
    kept: list[str] = field(default_factory=list)


@dataclass
class Picked:
    """The tables the model named, in its order; none, with its reason when it gave one."""

    tables: list[ask.TableSource] = field(default_factory=list)
    why: str | None = None


@functools.cache
def system_prompt() -> str:
    return semantic_draft.system_prompt(PROMPT)


def seconds(provider: Any) -> float:
    """How long the pick may take inside the ask's clock: longer for the on-device model."""
    return LOCAL_PICK_SECONDS if is_on_device(provider) else PICK_SECONDS


def menu_for(
    user: Any, question: str, provider: Any, near: ask.Near | None = None, earlier: Sequence[str] = ()
) -> Menu:
    """The menu for ``question``: the candidates as they may go to ``provider``'s model, those ``near`` first, and
    where the assistant looked first when a table from there is on it. ``earlier``, the person's own earlier messages
    newest first, puts the tables the search finds for them after those it finds for the question."""
    from flowfile_core.catalog.semantic.confidentiality import read_withheld
    from flowfile_core.catalog.semantic.service import maybe_sync
    from flowfile_core.database.connection import get_db_context

    local = is_on_device(provider)
    maybe_sync()
    with get_db_context() as db:
        limit = LOCAL_MAX_TABLES if local else MAX_TABLES
        found = candidate_tables(db, user, question, limit=limit, near=near, earlier=earlier, remote=True)
        withheld = read_withheld(db, [t.id for t in found.tables], getattr(user, "id", None))
        width = LOCAL_MAX_COLUMNS if local else MAX_COLUMNS
        offered = _offered(db, user, found.tables, width, found.near_ids, withheld)
    kept = list(dict.fromkeys(n for t in found.tables for n in withheld.names(t.id, [c for c, _ in t.columns])))
    return Menu(offered, found.place if any(o.near for o in offered) else None, kept)


def menu_text(offered: list[Offered]) -> str:
    """The ``## Tables`` section: per table its name, its description and its columns with their types."""
    lines = ["## Tables"]
    for o in offered:
        name = o.table.qualified_name or o.table.name
        lines.append(f"- {name}: {o.description}" if o.description else f"- {name}")
        shown = ", ".join(f"{ask.one_line(n, ask.NAME_CHARS)} ({d})" for n, d in o.columns)
        more = f", … ({o.more} more)" if o.more else ""
        lines.append(f"  columns: {shown}{more}" if shown else "  columns: none listed")
    return "\n".join(lines)


def sent_of(menu: Menu) -> record.Sent:
    """What the menu sent: each table's names and types, marked ``offered`` (and ``near`` when it came from where
    the assistant looked first), its description counted as an approved fact, the descriptions left out for naming a
    kept-back column, and where the assistant looked first."""
    from flowfile_core.ai.chart_routes import table_source

    facts = {
        "descriptions": sum(1 for o in menu.offered if o.description),
        "kept_back": sum(1 for o in menu.offered if o.description_kept),
    }
    sources = [
        {
            **table_source(o.table.qualified_name or o.table.name, len(o.columns), o.kept),
            "offered": True,
            **({"near": True} if o.near else {}),
        }
        for o in menu.offered
    ]
    return record.Sent(
        level="structure",
        sources=sources,
        facts={key: n for key, n in facts.items() if n},
        looked_first=menu.looked_first,
    )


def read_pick(content: str, offered: list[Offered]) -> tuple[Picked | None, str | None]:
    """The model's pick when it names only tables on the menu, at most :data:`MAX_PICKED`, or none with why; else
    what to fix. A name is matched as written, else without regard to case when that finds one table."""
    payload, _problem = parse_json_payload(content, extract_object=True)
    if not isinstance(payload, dict):
        return None, "Your reply was not one JSON object."
    return _read_names(payload, offered)


def _read_names(payload: dict[str, Any], offered: list[Offered]) -> tuple[Picked | None, str | None]:
    names = payload.get("tables", [])
    names = [names] if isinstance(names, str) else names
    if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
        return None, '"tables" is not a list of table names.'
    names = [name for name in (n.strip().strip("`").strip() for n in names) if name]
    if not names:
        why = payload.get("none")
        said = ask.one_line(why, ask.MODEL_TEXT_CHARS) if isinstance(why, str) and why.strip() else None
        return Picked(why=said), None
    if len(names) > MAX_PICKED:
        return None, f"You named {len(names)} tables; name at most {MAX_PICKED}."
    menu = {o.table.qualified_name or o.table.name: o.table for o in offered}

    def on_menu(name: str) -> ask.TableSource | None:
        same = [t for key, t in menu.items() if key.casefold() == name.casefold()]
        return menu.get(name) or (same[0] if len(same) == 1 else None)

    found = [on_menu(n) for n in names]
    off = [ask.one_line(n, ask.NAME_CHARS) for n, t in zip(names, found, strict=True) if t is None]
    if off:
        return None, f"Not on the list under ## Tables: {', '.join(off)}."
    return Picked(tables=list({t.id: t for t in found if t is not None}.values())), None


async def pick(
    provider: Any,
    question: str,
    offered: list[Offered],
    *,
    user_id: int,
    usage: dict[str, int],
    calls: list[str],
    turns: Memory | None = None,
) -> Picked:
    """The model's pick of the menu's tables for ``question``, through :func:`call.ask_json` with its one repair round;
    nothing picked when the answer taken still does not pass. ``turns``, the chat's turns that may go
    (:func:`ask.turns_to_send`), go before the question as ``## The chat so far``. Each call is named ``find`` in
    ``calls`` and counted in ``usage``."""
    parts = (menu_text(offered), ask.chat_so_far(turns) if turns else "", f"## Question\n{question}")
    messages = [
        Message(role="system", content=system_prompt()),
        Message(role="user", content="\n".join(part for part in parts if part)),
    ]

    def repair(content: str) -> str | None:
        problem = read_pick(content, offered)[1]
        return f"{problem} {_REWRITE}" if problem else None

    before = usage.get("calls", 0)
    try:
        payload = await ai_call.ask_json(
            provider, messages, surface=SURFACE, user_id=user_id, usage=usage, max_tokens=MAX_TOKENS, repair=repair
        )
    except ai_call.ModelUnavailable as exc:
        if exc.reason not in _UNREADABLE:
            raise
        return Picked()
    finally:
        calls.extend(["find"] * (usage.get("calls", 0) - before))
    return _read_names(payload, offered)[0] or Picked()
