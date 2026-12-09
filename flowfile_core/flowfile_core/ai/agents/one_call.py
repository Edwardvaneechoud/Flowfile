"""The canvas agent's one-call path: a strong model rewrites the whole flow as a script, and the notebook's reconcile
turns the difference into one staged change.

The model is shown the canvas as the notebook renders it (one cell per statement, each read on one line, a
``# columns:`` hint per step) and answers with the whole script as it should be after the change. Each top-level
statement of the reply is given a cell: a statement equal to a canvas cell's is that cell, unchanged (sent with the
canvas's own code); else one that assigns a name a canvas cell defines is that cell, changed; else it is a new cell.
A canvas cell no statement took is left out, which deletes its nodes. Inside a cell the notebook matches nodes to
canvas ids by type and order (``provenance``), so an edited line changes its node instead of adding a twin.

:func:`~flowfile_core.notebook.push.plan_push` gives the editor operations a push would apply, and nothing is
applied: they become one :class:`~flowfile_core.ai.diff.GraphDiff` for the review panel, which the person accepts
or rejects like the staged agent's change.

Nothing the model writes executes. The reply passes Simple build's pre-scan (``code_build.prescan``, plus visual
groups, which a proposed change cannot carry) before the notebook's exec-free interpreter sees it, and
:func:`prepare` refuses, with :class:`FallBack`, a canvas holding a node the code path may not touch (the node
policy's code-mode rule, in every mode) or a cell the pre-scan refuses, so no cell that reaches the runner can make
a catalog lookup without a grant check. That is why this path, like ``POST /ai/generate``, runs outside the
notebook's ``require_notebook_sync`` gate. The caller then takes the staged agent instead and says why. The pre-scan
lets file reads through: the interpreter opens a file the script names to learn its columns only when the person may
read it, by the workspace check a read node makes (``flowfile_frame.native._canvas_probe``).
"""

from __future__ import annotations

import ast
import asyncio
import functools
import logging
from collections import defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import HTTPException
from pydantic import ValidationError

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import node_policy, sessions
from flowfile_core.ai.agents.planner import PlannerEvent
from flowfile_core.ai.call import ModelUnavailable, ask_model
from flowfile_core.ai.local_model import code_build, oneshot
from flowfile_core.ai.providers.base import Message, Provider
from flowfile_core.notebook import compare, reconcile
from flowfile_core.schemas.schemas import get_settings_class_for_node_type

logger = logging.getLogger(__name__)

SURFACE = "agent_one_call"
MIN_REPLY_TOKENS = 4096
RATIONALE_MAX_LEN = 500
_PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "agent_one_call.md"

_GROUP_REASON = "is not available here; a proposed change cannot carry a visual group"
REFUSED_FF: dict[str, str] = {**code_build.REFUSED_FF_NAMES, "FlowGroup": _GROUP_REASON}
REFUSED_METHODS: dict[str, str] = {**code_build.REFUSED_METHODS, "add_to_group": _GROUP_REASON}

VALUES_OFF = "Sending data values is off, and a one-step change sends the flow's settings as they are."
KEPT_BACK = "This flow reads a column kept back from AI, and a one-step change sends the flow as it is."
NOT_RENDERED = "This flow could not be written as a script."
CANNOT_REWRITE = "This flow has a step a one-step change cannot rewrite."
TOO_LONG = "This flow is too long to rewrite in one answer."
DID_NOT_BUILD = "The one-step change did not build, so the steps were taken one by one."
CANVAS_MOVED = "The flow changed while the change was being written."

CUT_OFF = "the reply was cut off before the script ended"
LEFT_OUT_EVERYTHING = (
    "the script leaves out every step of the current flow; send the whole flow back, with the statements you do "
    "not change exactly as they are"
)
CANNOT_CARRY = "the script changes something a proposed change cannot carry"


class FallBack(Exception):
    """The one-call path does not serve this run; ``reason`` is one plain sentence for the person."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass
class _Cell:
    cell_id: str
    code: str
    node_ids: list[int]
    defines: set[str]
    key: str


@dataclass
class Prepared:
    """The canvas as the one-call path sees it: the rendering's fingerprint, its imports and node cells, the cells'
    canvas nodes, the live save-format nodes and the prompt block (empty on an empty canvas)."""

    fingerprint: str
    imports: str
    cells: list[_Cell] = field(default_factory=list)
    provenance: dict[str, list[tuple[str, int]]] = field(default_factory=dict)
    live_nodes: dict[int, dict[str, Any]] = field(default_factory=dict)
    block: str = ""

    def cell(self, cell_id: str) -> _Cell:
        return next(c for c in self.cells if c.cell_id == cell_id)


@functools.cache
def system_prompt() -> str:
    """``prompts/agent_one_call.md`` plus the dialect block Simple build offers."""
    text = _PROMPT_PATH.read_text(encoding="utf-8")
    return f"{text.rstrip()}\n\n## Available calls\n\n{code_build.render_dialect_block()}\n"


def _event(name: str, payload: dict[str, Any]) -> PlannerEvent:
    return PlannerEvent.model_construct(event=name, payload=payload)


def _columns(schemas: dict, node_id: int) -> str:
    names = [c["name"] for c in (schemas.get(node_id) or {}).get("output-0") or []]
    cap = code_build._COLUMN_HINT_CAP
    return ", ".join(names[:cap]) + (", …" if len(names) > cap else "")


def _shown_name(node_type: str) -> str:
    """A node type's name as the app shows it, else its type in words."""
    from flowfile_core.configs.node_store import node_dict

    template = node_dict.get(node_type)
    return template.name if template is not None else str(node_type).replace("_", " ")


def prepare(flow: Any, session: sessions.AgentSession) -> Prepared:
    """What the model is shown and what its reply is matched against; raises :class:`FallBack` for a canvas this
    path may not take. Renders and reads schemas, so call it in a thread."""
    from flowfile_core.notebook.push import seed_snapshot
    from flowfile_core.notebook.render import render

    nodes = list(getattr(flow, "nodes", None) or [])
    if nodes and not session.send_values:
        raise FallBack(VALUES_OFF)
    if nodes and session.kept_columns:
        raise FallBack(KEPT_BACK)
    for node in nodes:
        settings = node.setting_input
        if node_policy.refused_by_code_build(node.node_type, settings) or getattr(settings, "is_user_defined", False):
            name = _shown_name(node.node_type)
            article = "an" if name[:1].lower() in "aeiou" else "a"
            raise FallBack(
                f"This flow has {article} {name} step, which a one-step change cannot edit, "
                "so the change was made step by step."
            )
    try:
        rendering = render(flow)
        snapshot = seed_snapshot(flow)
    except Exception:
        logger.warning("one call: flow %s could not be rendered", getattr(flow, "flow_id", None), exc_info=True)
        raise FallBack(NOT_RENDERED) from None
    prepared = Prepared(
        fingerprint=rendering.code_fingerprint,
        imports=code_build._FLOWFILE_IMPORT,
        live_nodes={n["id"]: n for n in snapshot["flowfile_data"].get("nodes") or []},
    )
    hinted: list[str] = []
    for cell in rendering.cells:
        try:
            code_build.prescan(cell.code, REFUSED_FF, REFUSED_METHODS)
        except code_build.CodeBuildRefusal as refusal:
            logger.info("one call: flow %s cell %s: %s", flow.flow_id, cell.cell_id, refusal.message)
            raise FallBack(CANNOT_REWRITE) from None
        if cell.kind == "imports":
            prepared.imports = cell.code
            hinted.append(code_build._prompt_form(cell.code).rstrip())
            continue
        body = ast.parse(cell.code).body
        if cell.kind != "node" or cell.status != "code" or len(body) != 1 or not cell.node_ids:
            raise FallBack(CANNOT_REWRITE)
        node_ids = list(cell.node_ids)
        text = code_build._prompt_form(cell.code).rstrip()
        if last := _columns(snapshot["schemas"], node_ids[-1]):
            text = f"{text}  # columns: {last}"
        if len(node_ids) > 1 and (first := _columns(snapshot["schemas"], node_ids[0])):
            text = f"# columns after the first step: {first}\n{text}"
        hinted.append(text)
        prepared.cells.append(
            _Cell(cell.cell_id, cell.code, node_ids, set(cell.defines), code_build._statement_key(body[0]))
        )
        prepared.provenance[cell.cell_id] = [(flow.get_node(nid).node_type, nid) for nid in node_ids]
    if nodes:
        prepared.block = "\n".join(hinted)
    if len(prepared.block) > code_build.CONTEXT_CHAR_BUDGET:
        raise FallBack(TOO_LONG)
    return prepared


def _assigned(statement: ast.stmt) -> set[str]:
    return {n.id for n in ast.walk(statement) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}


@dataclass
class _Match:
    cells: list[tuple[str, str]]
    changed: list[str]
    provenance: dict[str, list[tuple[str, int]]]
    first_line: dict[str, int]


def match(prepared: Prepared, script: str) -> _Match:
    """The reply's statements as notebook cells: equal to a canvas cell's statement is that cell unchanged, else
    assigning a name a free canvas cell defines is that cell changed, else a new cell; imports go to ``imports``."""
    tree = ast.parse(script)
    imports: list[tuple[ast.stmt, str]] = []
    statements: list[tuple[ast.stmt, str]] = []
    for statement in tree.body:
        text = ast.get_source_segment(script, statement) or ""
        (imports if isinstance(statement, ast.Import) else statements).append((statement, text))
    free = [c.cell_id for c in prepared.cells]
    taken: dict[int, str] = {}
    for index, (statement, _) in enumerate(statements):
        key = code_build._statement_key(statement)
        cell_id = next((cid for cid in free if prepared.cell(cid).key == key), None)
        if cell_id is not None:
            taken[index] = cell_id
            free.remove(cell_id)
    unchanged = set(taken)
    for index, (statement, _) in enumerate(statements):
        if index in taken:
            continue
        names = _assigned(statement)
        cell_id = next((cid for cid in free if prepared.cell(cid).defines & names), None)
        if cell_id is not None:
            taken[index] = cell_id
            free.remove(cell_id)
    if prepared.cells and not taken:
        raise code_build.CodeBuildRefusal(LEFT_OUT_EVERYTHING)
    cells = [("imports", "\n".join(text for _, text in imports) or prepared.imports)]
    first_line = {"imports": imports[0][0].lineno} if imports else {}
    changed: list[str] = []
    new = 0
    for index, (statement, text) in enumerate(statements):
        cell_id = taken.get(index)
        if cell_id is None:
            new += 1
            cell_id = f"new-{new}"
        if index in unchanged:
            cells.append((cell_id, prepared.cell(cell_id).code))
        else:
            cells.append((cell_id, text))
            changed.append(cell_id)
        first_line[cell_id] = statement.lineno
    provenance = {cid: prepared.provenance[cid] for cid in taken.values()}
    return _Match(cells=cells, changed=changed, provenance=provenance, first_line=first_line)


@dataclass
class _Caller:
    id: int


def _plan(flow: Any, session: sessions.AgentSession, prepared: Prepared, matched: _Match):
    """The reconcile plan of a push of ``matched``, without applying it; a refusal names the script's line."""
    from flowfile_core.notebook.push import NotebookPushRequest, plan_push

    request = NotebookPushRequest(
        flow_id=flow.flow_id,
        cells=matched.cells,
        changed_cell_ids=matched.changed,
        provenance=matched.provenance,
        code_fingerprint=prepared.fingerprint,
    )
    try:
        plan, _ = plan_push(flow, _Caller(session.user_id), request)
    except HTTPException as exc:
        if exc.status_code == 409:
            raise FallBack(CANVAS_MOVED) from None
        detail = exc.detail if isinstance(exc.detail, dict) else {}
        if exc.status_code != 422 or not detail.get("message"):
            raise
        first = matched.first_line.get(detail.get("cell_id") or "")
        line = detail.get("line")
        raise code_build.CodeBuildRefusal(
            str(detail["message"]).replace(code_build._NEEDS_KERNEL, ""),
            first + line - 1 if first and line else first,
            raised=detail.get("kind") == "error",
        ) from None
    return plan


def _refuse_node(node_type: str, settings: dict[str, Any]) -> None:
    if code_build.refused_node_type(node_type, settings) or settings.get("is_user_defined"):
        label = settings.get("description") or node_type
        what = "a Polars Code node" if node_type == "polars_code" else f"a {node_type} node"
        raise code_build.CodeBuildRefusal(
            f"the step `{label}` becomes {what}, which a proposed change does not place; "
            "rewrite it with the listed methods"
        )


def _changed_settings(flow: Any, session: sessions.AgentSession, prepared: Prepared, op) -> dict[str, Any] | None:
    """The new settings of a live node, or ``None`` when only its name moves."""
    node_id = int(op.settings["node_id"])
    node = flow.get_node(node_id)
    old = node.setting_input.model_dump(mode="json")
    new = {**op.settings, "user_id": session.user_id}
    for key in ("pos_x", "pos_y", "group_id", "node_reference"):
        if key in old:
            new[key] = old[key]
    settings_class = get_settings_class_for_node_type(op.node_type)
    try:
        new = settings_class.model_validate(new).model_dump(mode="json")
    except ValidationError as exc:
        label = op.settings.get("description") or op.node_type
        reason = exc.errors()[0].get("msg")
        raise code_build.CodeBuildRefusal(
            f"the step `{label}` gives settings a {op.node_type} node does not take: {reason}"
        ) from None
    live = prepared.live_nodes.get(node_id)
    same_description = live is not None and reconcile.user_description(live) == (op.settings.get("description") or "")
    if same_description and compare.settings_equal(old, new, op.node_type):
        return None
    return new


def stage(flow: Any, session: sessions.AgentSession, prepared: Prepared, plan, rationale: str | None):
    """The plan's operations as one registered :class:`GraphDiff`; ``None`` when nothing is left to stage."""
    ops = list(plan.operations)
    added = {op.node_id: op for op in ops if op.op == "add_node"}
    if added.keys() & {op.node_id for op in ops if op.op == "delete_node"}:
        raise code_build.CodeBuildRefusal(CANNOT_CARRY)
    connects: dict[int, list[Any]] = defaultdict(list)
    for op in ops:
        if op.op == "connect":
            connects[op.connection.input_connection.node_id].append(op.connection)
    additions: list[diff_module.StagedAddition] = []
    modifications: list[diff_module.StagedSettingsUpdate] = []
    connections_added: list[diff_module.StagedConnection] = []
    deletions: list[diff_module.StagedDeletion] = []
    connections_removed: list[diff_module.StagedConnection] = []
    staged_adds: set[int] = set()
    for op in ops:
        if op.op in ("add_node", "connect"):
            continue
        if op.op == "delete_connection":
            connections_removed.append(diff_module.StagedConnection(connection=op.connection.model_dump(mode="json")))
        elif op.op == "delete_node":
            node = flow.get_node(op.node_id)
            digest = node.settings_digest() if node is not None else None
            deletions.append(diff_module.StagedDeletion(delete_node_id=op.node_id, settings_digest=digest))
        elif op.op == "update_settings" and int(op.settings["node_id"]) in added:
            node_id = int(op.settings["node_id"])
            _refuse_node(op.node_type, op.settings)
            add = added[node_id]
            upstream, right = [], None
            for connection in connects.pop(node_id, []):
                source = connection.output_connection.node_id
                from_main = connection.output_connection.connection_class == reconcile.DEFAULT_HANDLE
                slot = connection.input_connection.connection_class
                if from_main and slot == reconcile.MAIN:
                    upstream.append(source)
                elif from_main and slot == reconcile.RIGHT and right is None:
                    right = source
                else:
                    connections_added.append(
                        diff_module.StagedConnection(connection=connection.model_dump(mode="json"))
                    )
            settings = {
                **op.settings,
                "flow_id": flow.flow_id,
                "pos_x": add.pos_x,
                "pos_y": add.pos_y,
                "user_id": session.user_id,
            }
            additions.append(
                diff_module.StagedAddition(
                    node_type=op.node_type,
                    settings=settings,
                    insertion_context=diff_module.StagedInsertionContext(
                        upstream_node_ids=upstream, right_input_node_id=right, pos_x=add.pos_x, pos_y=add.pos_y
                    ),
                )
            )
            staged_adds.add(node_id)
        elif op.op == "update_settings":
            _refuse_node(op.node_type, op.settings)
            new = _changed_settings(flow, session, prepared, op)
            if new is None:
                continue
            node = flow.get_node(int(op.settings["node_id"]))
            modifications.append(
                diff_module.StagedSettingsUpdate(
                    node_id=node.node_id,
                    node_type=op.node_type,
                    old_settings=node.setting_input.model_dump(mode="json"),
                    new_settings=new,
                    settings_digest=node.settings_digest(),
                )
            )
        else:
            raise code_build.CodeBuildRefusal(CANNOT_CARRY)
    if staged_adds != set(added):
        raise code_build.CodeBuildRefusal(CANNOT_CARRY)
    for target in list(connects):
        connections_added.extend(
            diff_module.StagedConnection(connection=c.model_dump(mode="json")) for c in connects.pop(target)
        )
    if not (additions or modifications or connections_added or deletions or connections_removed):
        return None
    if not rationale:
        rationale = f"Proposed: {len(additions)} added, {len(modifications)} changed, {len(deletions)} removed."
    elif deletions:
        rationale = f"Removes {len(deletions)} step{'' if len(deletions) == 1 else 's'}. {rationale}"
    graph_diff = diff_module.GraphDiff(
        session_id=session.session_id,
        flow_id=session.flow_id,
        user_id=session.user_id,
        surface=session.surface,
        additions=additions,
        modifications=modifications,
        connections_added=connections_added,
        deletions=deletions,
        connections_removed=connections_removed,
        rationale=rationale[:RATIONALE_MAX_LEN],
    )
    diff_module.register_diff(graph_diff)
    return graph_diff


def _leading_comment(script: str) -> str | None:
    """The script's first line when it is a comment (the prompt asks for one saying what changed)."""
    first = next((line.strip() for line in script.splitlines() if line.strip()), "")
    if not first.startswith("#"):
        return None
    return first.lstrip("#").strip()[:RATIONALE_MAX_LEN] or None


@dataclass
class _Outcome:
    graph_diff: diff_module.GraphDiff | None = None
    rationale: str | None = None


def _read_reply(
    content: str, finish_reason: str | None, *, flow: Any, session: sessions.AgentSession, prepared: Prepared
) -> _Outcome:
    """The reply as a staged change, an answer, or a :class:`CodeBuildRefusal` for the repair round."""
    script = code_build.extract_code(content)
    if script is None:
        answer = oneshot.extract_answer(content)
        if answer is not None:
            return _Outcome(rationale=answer[:RATIONALE_MAX_LEN])
        raise code_build.CodeBuildRefusal(code_build.NO_BLOCK)
    if finish_reason == "length" or content.count("```") % 2 == 1:
        raise code_build.CodeBuildRefusal(CUT_OFF)
    code_build.prescan(script, REFUSED_FF, REFUSED_METHODS)
    matched = match(prepared, script)
    plan = _plan(flow, session, prepared, matched)
    rationale = _leading_comment(script)
    graph_diff = stage(flow, session, prepared, plan, rationale)
    if graph_diff is not None:
        return _Outcome(graph_diff=graph_diff, rationale=graph_diff.rationale)
    return _Outcome(rationale=rationale or "Nothing to change.")


async def run(
    *,
    session: sessions.AgentSession,
    flow: Any,
    provider: Provider,
    prepared: Prepared,
    max_tokens: int,
    usage: dict[str, int] | None,
) -> AsyncIterator[PlannerEvent]:
    """The one-call run's events: ``started``, then ``complete`` (a staged change, or none with the model's reply),
    ``error`` when the model gives no answer or ``abort``; raises :class:`FallBack` when the script still fails after
    its one repair round or the canvas moved meanwhile."""
    yield _event("started", {"path": "one_call", "session_id": session.session_id})
    messages = [
        Message(role="system", content=system_prompt()),
        Message(
            role="user",
            content=code_build.user_message(session.user_prompt, code_build.CanvasContext(block=prepared.block)),
        ),
    ]
    for attempt in range(code_build.REPAIR_ROUNDS + 1):
        try:
            response = await ask_model(
                provider,
                messages,
                surface=SURFACE,
                user_id=session.user_id,
                usage=usage,
                max_tokens=max(max_tokens, MIN_REPLY_TOKENS),
                session_id=session.session_id,
            )
        except ModelUnavailable as exc:
            session.status = "failed"
            session.touch()
            yield _event("error", {"message": str(exc)})
            return
        session.step_count += 1
        session.touch()
        if session.status == "aborted":
            yield _event("abort", {"session_id": session.session_id})
            return
        content = response.content or ""
        try:
            outcome = await asyncio.to_thread(
                _read_reply, content, response.finish_reason, flow=flow, session=session, prepared=prepared
            )
        except code_build.CodeBuildRefusal as refusal:
            logger.info("one call attempt %d refused at line %s: %s", attempt + 1, refusal.line, refusal.message)
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(
                    role="user",
                    content=code_build.repair_message(
                        refusal, values=session.send_values, kept=frozenset(session.kept_columns)
                    ),
                ),
            ]
            continue
        except FallBack:
            raise
        except Exception:
            logger.exception("one call: session %s failed while staging", session.session_id)
            raise FallBack(DID_NOT_BUILD) from None
        graph_diff = outcome.graph_diff
        session.diff_id = graph_diff.diff_id if graph_diff is not None else None
        session.rationale = outcome.rationale
        session.status = "completed"
        session.touch()
        yield _event(
            "complete",
            {
                "session_id": session.session_id,
                "diff_id": session.diff_id,
                "op_count": graph_diff.op_count if graph_diff is not None else 0,
                "rationale": outcome.rationale,
                "diff_payload": graph_diff.model_dump(mode="json") if graph_diff is not None else None,
                "stopped_early": False,
                "applied": [],
                "path": "one_call",
            },
        )
        return
    raise FallBack(DID_NOT_BUILD)
