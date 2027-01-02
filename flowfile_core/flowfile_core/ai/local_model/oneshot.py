"""Whole-flow generation from one model response — two build modes.

The model emits a flow as a compact ``{"nodes": [...], "edges": [...]}`` object
(no tool-calling). There are two ways to turn that into a canvas change:

* **one-shot** (``_stage_flow``) — the original path, tuned for *bigger* models.
  Each node is staged through the real executor (``execute_tool_call(mode=
  "stage")``): Pydantic validation, schema prediction, kernel dry-run, column-ref
  refusals. Catches mistakes before they reach the canvas. More expensive.
* **simple** (``_build_simple_diff``) — a deliberately-light path. It lays the
  nodes out (:func:`_plan_insertions`) and builds a
  :class:`~flowfile_core.ai.diff.GraphDiff` **directly**, with NO validation /
  prediction / dry-run at generate time. The only check is Pydantic
  ``model_validate`` at *apply* time (``diff.apply_diff``) — a bad node surfaces
  when the user clicks "Add to canvas". Cheap and forgiving; good for small
  local models. Both modes are provider-agnostic (local or cloud).

Reliability rests on a tolerant parser (:func:`extract_flow_json`) plus a tight
prompt with a small curated node vocabulary — see ``prompts/local_oneshot.md``.

Writers, code nodes, ``run_flow``, ``train_model`` and custom nodes are dropped in both modes
(``ai/node_policy.py``, :func:`~flowfile_core.ai.node_policy.refused_by_simple_build`), so a generated flow
never auto-creates an external write or code that runs; the user attaches the destination after inserting.

A third mode, ``code`` (:mod:`flowfile_core.ai.local_model.code_build`), asks
the model for FlowFrame code instead of the JSON object and feeds the notebook's
exec-free interpreter; its nodes go through :func:`_build_simple_diff` too.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import node_policy
from flowfile_core.ai.call import ask_model
from flowfile_core.ai.providers.base import Message, Provider
from flowfile_core.ai.tools.dry_run import DryRunCache
from flowfile_core.ai.tools.executor import InsertionContext, execute_tool_call
from flowfile_core.ai.tools.executor._internal import _canvas_placer
from flowfile_core.ai.tools.predictor import ZeroRowBudget
from flowfile_core.flowfile.util.layout.placement import Placer
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.schemas import get_settings_class_for_node_type
from shared.documents import UnreadableDocument, load_json, load_yaml

logger = logging.getLogger(__name__)

_PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "local_oneshot.md"
_ADD_PREFIX = "flowfile.graph.add_"
_TWO_INPUT_TYPES = frozenset({"join", "fuzzy_match", "cross_join", "geo_spatial_match", "geo_find_nearest"})
_DEFAULT_OUTPUT_HANDLE = "output-0"


_FALLBACK_PROMPT = (
    "You convert a plain-English data-pipeline request into ONE JSON object: "
    '{"nodes":[{"id":"n1","type":"read","settings":{...}}],'
    '"edges":[{"source":"n1","target":"n2"}]}. '
    "Output only the JSON object. Do not create output/writer nodes."
)


def _load_prompt() -> str:
    try:
        return _PROMPT_PATH.read_text(encoding="utf-8")
    except OSError as exc:  # pragma: no cover - prompt ships with the package
        logger.warning("local_oneshot prompt missing at %s: %s", _PROMPT_PATH, exc)
        return _FALLBACK_PROMPT


SYSTEM_PROMPT = _load_prompt()


class OneShotError(RuntimeError):
    """Raised when the model output can't be parsed into a usable flow spec."""


# A thinking model's ``<think>…</think>`` preamble (the server is started with
# thinking off, but a model may still emit the tags) — never JSON, and its prose
# can carry stray braces that would win the widest-brace scan.
_THINK_RE = re.compile(r"<think>.*?</think>", re.DOTALL)


def extract_flow_json(text: str) -> dict[str, Any]:
    """Parse model output into a ``{"nodes", "edges"}`` dict — tolerant.

    Small models wrap the object in prose, fence it as ```json``` / ```yaml``` /
    bare ```` ``` ````, or emit YAML instead of JSON. We try, in order:

    1. the whole string as JSON (constrained ``json_object`` output),
    2. each fenced code block (JSON then YAML),
    3. the widest ``{ ... }`` brace substring as JSON then YAML,
    4. the whole string as YAML (a JSON superset, so this also catches
       single-quoted / trailing-comma-free loose JSON).

    The first candidate that parses to a dict with a ``nodes`` list wins.
    Raises :class:`OneShotError` only when nothing does.
    """
    text = _THINK_RE.sub("", text or "").strip()
    if not text:
        raise OneShotError("model returned empty output")

    candidates: list[str] = [text]
    candidates.extend(_fenced_blocks(text))
    brace = _widest_brace_span(text)
    if brace:
        candidates.append(brace)

    for candidate in candidates:
        obj = _try_parse(candidate)
        if isinstance(obj, dict) and isinstance(obj.get("nodes"), list):
            return obj

    raise OneShotError("could not parse a {nodes, edges} object from the model output")


def extract_answer(text: str) -> str | None:
    """The model's plain reply when it declined to build — ``{"answer": "…"}``
    per the prompt's escape hatch (fenced or prose-wrapped like a flow), or,
    when the output holds no JSON object at all, the prose itself. ``None``
    when the output looks like a flow attempt (anything with a ``nodes``
    list, or a brace span that is not an answer object), so a broken flow
    still surfaces as a parse error rather than as a bogus chat reply."""
    text = _THINK_RE.sub("", text or "").strip()
    if not text:
        return None
    candidates: list[str] = [text, *_fenced_blocks(text)]
    brace = _widest_brace_span(text)
    if brace:
        candidates.append(brace)
    for candidate in candidates:
        obj = _try_parse(candidate)
        if isinstance(obj, dict) and isinstance(obj.get("nodes"), list):
            return None
        if isinstance(obj, dict) and isinstance(obj.get("answer"), str) and obj["answer"].strip():
            return obj["answer"].strip()
    if "{" not in text and "```" not in text and "import flowfile" not in text:
        return text
    return None


def _try_parse(candidate: str) -> Any:
    """JSON first (fast/strict), then YAML (a JSON superset — tolerates single
    quotes, unquoted keys, trailing prose stripped by the caller). Returns the
    parsed value or ``None`` on failure."""
    candidate = candidate.strip()
    if not candidate:
        return None
    try:
        return load_json(candidate)
    except UnreadableDocument:
        return None
    except json.JSONDecodeError:
        pass
    try:
        return load_yaml(candidate)
    except yaml.YAMLError:
        return None


def _fenced_blocks(text: str) -> list[str]:
    """Every fenced code block body, in order. Handles ```json / ```yaml / ``` ."""
    blocks: list[str] = []
    idx = 0
    while True:
        start = text.find("```", idx)
        if start == -1:
            break
        nl = text.find("\n", start)
        if nl == -1:
            break
        end = text.find("```", nl + 1)
        if end == -1:
            break
        blocks.append(text[nl + 1 : end].strip())
        idx = end + 3
    return blocks


def _widest_brace_span(text: str) -> str | None:
    """The substring from the first ``{`` to the last ``}`` (inclusive), or
    ``None``. A blunt but effective way to peel surrounding prose off an
    otherwise-valid object."""
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return None
    return text[start : end + 1]


@dataclass
class _PlannedNode:
    str_id: str
    node_type: str
    node_id: int
    settings: dict[str, Any]
    upstream_ids: list[int]
    right_input_id: int | None
    pos_x: float
    pos_y: float
    source_handles: dict[int, str] = field(default_factory=dict)
    """Upstream id -> the output handle it feeds from, for the inputs that leave a source's ``output-0``."""


def _plan_insertions(spec: dict[str, Any], start_id: int, placer: Placer | None = None) -> list[_PlannedNode]:
    """Topologically order the spec's nodes, allocate int ids, resolve wiring.

    ``start_id`` is the first free node id in the target flow; ids are assigned
    sequentially in topological order. Edges become ``upstream_ids``; for
    two-input node types (join / fuzzy_match / cross_join) the second upstream
    becomes ``right_input_id``. An edge may name the ``source_handle`` it leaves
    from; the ones that are not ``output-0`` are kept on ``source_handles``.

    A spec node may also name **live canvas nodes** as inputs
    (``canvas_upstream_ids`` for the main input, ``canvas_right_input_id`` for
    a join's right side, ``canvas_source_handles`` for their handles) — the code
    mode's way of continuing the flow on the canvas. Those ids are kept as they
    are and come first in ``upstream_ids``.

    Positions come from ``placer`` (the live canvas, its comments and collapsed
    groups; an empty one for a fresh canvas): each node takes the free slot
    nearest to one column right of its inputs, a root the band below the
    canvas, so nothing staged covers a live node or another staged node.
    """
    nodes: dict[str, dict[str, Any]] = {}
    order_seen: list[str] = []
    for raw in spec.get("nodes") or []:
        if not isinstance(raw, dict):
            continue
        sid = str(raw.get("id") or "").strip()
        ntype = str(raw.get("type") or "").strip()
        if not sid or not ntype or sid in nodes:
            continue
        settings = raw.get("settings")
        canvas_ups = [u for u in (raw.get("canvas_upstream_ids") or []) if isinstance(u, int)]
        canvas_right = raw.get("canvas_right_input_id")
        canvas_handles = raw.get("canvas_source_handles")
        nodes[sid] = {
            "type": ntype,
            "settings": settings if isinstance(settings, dict) else {},
            "canvas_upstream_ids": canvas_ups,
            "canvas_right_input_id": canvas_right if isinstance(canvas_right, int) else None,
            "canvas_source_handles": {
                int(k): str(v) for k, v in (canvas_handles.items() if isinstance(canvas_handles, dict) else ())
            },
        }
        order_seen.append(sid)

    incoming: dict[str, list[str]] = {sid: [] for sid in order_seen}
    outgoing: dict[str, list[str]] = {sid: [] for sid in order_seen}
    edge_handles: dict[tuple[str, str], str] = {}
    for raw in spec.get("edges") or []:
        if not isinstance(raw, dict):
            continue
        s = str(raw.get("source") or "").strip()
        t = str(raw.get("target") or "").strip()
        if s in nodes and t in nodes and s != t:
            incoming[t].append(s)
            outgoing[s].append(t)
            handle = raw.get("source_handle")
            if isinstance(handle, str) and handle and handle != _DEFAULT_OUTPUT_HANDLE:
                edge_handles[(s, t)] = handle

    topo = _toposort(order_seen, incoming, outgoing)
    id_map = {sid: start_id + i for i, sid in enumerate(topo)}

    placer = placer or Placer()
    planned: list[_PlannedNode] = []
    for sid in topo:
        ups = incoming[sid]
        canvas_ups = nodes[sid]["canvas_upstream_ids"]
        canvas_right = nodes[sid]["canvas_right_input_id"]
        canvas_inputs = [*canvas_ups, *([canvas_right] if canvas_right is not None else [])]
        x, y = placer.place(id_map[sid], inputs=[*canvas_inputs, *(id_map[u] for u in ups)])
        up_ids = [*canvas_ups, *(id_map[u] for u in ups)]
        handles = {
            **{u: h for u, h in nodes[sid]["canvas_source_handles"].items() if u in canvas_inputs},
            **{id_map[u]: edge_handles[(u, sid)] for u in ups if (u, sid) in edge_handles},
        }
        right_id: int | None = canvas_right
        if right_id is None and nodes[sid]["type"] in _TWO_INPUT_TYPES and len(up_ids) >= 2:
            right_id = up_ids[1]
            up_ids = [up_ids[0]]
        planned.append(
            _PlannedNode(
                str_id=sid,
                node_type=nodes[sid]["type"],
                node_id=id_map[sid],
                settings=nodes[sid]["settings"],
                upstream_ids=up_ids,
                right_input_id=right_id,
                pos_x=float(x),
                pos_y=float(y),
                source_handles=handles,
            )
        )
    return planned


def _toposort(order_seen: list[str], incoming: dict[str, list[str]], outgoing: dict[str, list[str]]) -> list[str]:
    indeg = {sid: len(incoming[sid]) for sid in order_seen}
    queue = deque(sid for sid in order_seen if indeg[sid] == 0)
    out: list[str] = []
    while queue:
        sid = queue.popleft()
        out.append(sid)
        for t in outgoing[sid]:
            indeg[t] -= 1
            if indeg[t] == 0:
                queue.append(t)
    if len(out) != len(order_seen):  # cycle / unreachable — append the rest in seen order
        seen = set(out)
        out.extend(sid for sid in order_seen if sid not in seen)
    return out


def _next_node_id(flow: Any) -> int:
    """The first id a staged node may take: above every id the canvas has held, so a deleted or undone id is
    never reused (``FlowGraph.node_id_ceiling``); the live ids alone for a flow-like object without one."""
    ceiling = getattr(flow, "node_id_ceiling", None)
    if isinstance(ceiling, int) and not isinstance(ceiling, bool):
        return ceiling + 1
    used: set[int] = set()
    for node in getattr(flow, "nodes", None) or []:
        try:
            used.add(int(node.node_id))
        except (TypeError, ValueError, AttributeError):
            continue
    return (max(used) + 1) if used else 1


def _stage_flow(*, flow: Any, flow_id: int, user_id: int, spec: dict[str, Any]) -> dict[str, Any]:
    """Translate a parsed ``{nodes, edges}`` spec into a registered GraphDiff.

    Each node is staged via ``execute_tool_call(mode="stage")``; failures
    (validation, writer-block, …) are collected as warnings and skipped rather
    than aborting the batch. Raises :class:`OneShotError` if nothing stages.
    """
    planned = _plan_insertions(spec, _next_node_id(flow))
    if not planned:
        raise OneShotError("model output contained no usable nodes")

    session_id = f"oneshot-{flow_id}-{uuid.uuid4().hex[:8]}"
    cache = DryRunCache()
    run_budget = ZeroRowBudget()
    entries: list[diff_module.StagedToolEntry] = []
    created: list[dict[str, Any]] = []
    warnings: list[str] = []

    for p in planned:
        if node_policy.refused_by_simple_build(p.node_type, p.settings):
            warnings.append(
                f"{p.str_id} ({p.node_type}): writer, code and custom nodes are added manually — "
                "skipped. Attach your destination after inserting."
            )
            continue
        tool_name = f"{_ADD_PREFIX}{p.node_type}"
        tool_args: dict[str, Any] = {"flow_id": flow_id, "node_id": p.node_id, **p.settings}
        ctx = InsertionContext(
            upstream_node_ids=p.upstream_ids,
            right_input_node_id=p.right_input_id,
            pos_x=p.pos_x,
            pos_y=p.pos_y,
        )
        try:
            result = execute_tool_call(
                flow_id=flow_id,
                tool_name=tool_name,
                tool_args=tool_args,
                insertion_context=ctx,
                session_id=session_id,
                user_id=user_id,
                mode="stage",
                flow=flow,
                dry_run_cache=cache,
                run_budget=run_budget,
                extra_upstream_schemas=dict(filter(None, map(diff_module.staged_add_schema, entries))) or None,
            )
        except Exception as exc:  # noqa: BLE001 — one bad node must not abort the batch
            logger.warning("oneshot: staging %s (%s) raised: %s", p.str_id, p.node_type, exc)
            warnings.append(f"{p.str_id} ({p.node_type}): {exc}")
            continue

        if result.status in ("staged", "warned") and result.staged_node_payload is not None:
            entries.append(
                diff_module.StagedToolEntry(
                    tool_name=tool_name,
                    audit_id=result.audit_id,
                    staged_node_payload=result.staged_node_payload,
                )
            )
            created.append({"id": p.str_id, "type": p.node_type, "node_id": p.node_id})
        else:
            detail = result.refusal_detail or result.refusal_reason or "rejected"
            warnings.append(f"{p.str_id} ({p.node_type}): {detail}")

    if not entries:
        # Surface the first few to the user; log the full set for debugging.
        logger.warning("oneshot: every node failed to stage: %s", "; ".join(warnings))
        raise OneShotError("none of the generated nodes could be staged: " + "; ".join(warnings[:5]))

    rationale = "Generated by the local model"
    graph_diff = diff_module.bundle_staged_results(entries).model_copy(
        update={
            "session_id": session_id,
            "flow_id": flow_id,
            "rationale": rationale,
            "user_id": user_id,
            "surface": "simple_build",
        }
    )
    diff_id = diff_module.register_diff(graph_diff)
    return {
        "diff_id": diff_id,
        "op_count": len(entries),
        "created": created,
        "warnings": warnings,
        "rationale": rationale,
        # Full GraphDiff so the frontend can drive its existing diff-review
        # panel directly (same shape the planner emits on its ``complete``
        # event) — no separate GET round-trip needed.
        "diff_payload": graph_diff.model_dump(mode="json"),
    }


def _build_simple_diff(
    *,
    flow: Any,
    flow_id: int,
    spec: dict[str, Any],
    user_id: int,
    rationale: str = "Generated flow (simple mode)",
    allowed: frozenset[str] = frozenset(),
    surface: str = "simple_build",
    refused: Callable[[str, Any], bool] | None = None,
) -> dict[str, Any]:
    """Build a :class:`GraphDiff` DIRECTLY from a ``{nodes, edges}`` spec — the
    light "simple" path: no executor, no schema prediction, no dry-run.

    Each planned node becomes a :class:`StagedAddition` whose ``settings`` carry
    the model's raw props plus the planner-assigned ``flow_id`` / ``node_id`` /
    ``pos_x`` / ``pos_y`` and ``user_id``, the person who asked, over any the
    model wrote; each wire becomes a :class:`StagedConnection` in the
    ``NodeConnection`` dump shape. Nothing is validated here — ``apply_diff``
    runs ``settings_cls.model_validate`` when the user clicks Add, so a bad node
    fails *then*, not now. Unknown node types and writer/sink types are dropped
    with a warning (a generated flow must never auto-create an external write).
    Code nodes are dropped too: what is dropped is the door's node-policy rule
    (``refused``; Simple build's by default), and a type in ``allowed`` gets
    paste's rule (:func:`~flowfile_core.ai.node_policy.refused_by_paste`).
    ``user_id`` owns the diff, and ``surface`` names the door on it.
    """
    planned = _plan_insertions(spec, _next_node_id(flow), placer=_canvas_placer(flow, {}))
    if not planned:
        raise OneShotError("model output contained no usable nodes")

    def dropped(p: _PlannedNode) -> bool:
        rule = refused or (
            node_policy.refused_by_paste if p.node_type in allowed else node_policy.refused_by_simple_build
        )
        return rule(p.node_type, p.settings)

    # Only keep ids that survive filtering, so an addition never references a
    # dropped (writer/unknown) upstream. Live canvas ids a spec node names as
    # its inputs are not the planner's and are always kept.
    planner_ids = {p.node_id for p in planned}
    kept_ids = {
        p.node_id for p in planned if not dropped(p) and get_settings_class_for_node_type(p.node_type) is not None
    }
    kept_ids |= {
        u for p in planned for u in (*p.upstream_ids, p.right_input_id) if u is not None and u not in planner_ids
    }

    additions: list[diff_module.StagedAddition] = []
    connections: list[diff_module.StagedConnection] = []
    created: list[dict[str, Any]] = []
    warnings: list[str] = []

    for p in planned:
        if dropped(p):
            warnings.append(f"{p.str_id} ({p.node_type}): writer, code and custom nodes are added manually — skipped.")
            continue
        if get_settings_class_for_node_type(p.node_type) is None:
            warnings.append(f"{p.str_id}: unknown node type {p.node_type!r} — skipped.")
            continue
        # The wiring rides on insertion_context: ``_apply_add_node`` connects
        # ``upstream_node_ids`` → input-0 and ``right_input_node_id`` → input-1
        # at add time, so no separate connection ops are needed. Drop refs to
        # filtered-out upstreams.
        upstream_ids = [u for u in p.upstream_ids if u in kept_ids]
        right_id = p.right_input_id if (p.right_input_id in kept_ids) else None
        # An input that leaves a source's output-0 (a split's second frame, a gate's else side) is wired
        # as a connection op, since insertion_context only knows output-0.
        for uid, handle in p.source_handles.items():
            if uid == right_id:
                right_id = None
                slot = "right"
            elif uid in upstream_ids:
                upstream_ids.remove(uid)
                slot = "main"
            else:
                continue
            connection = input_schema.NodeConnection.create_from_simple_input(
                from_id=uid, to_id=p.node_id, input_type=slot, output_handle=handle
            )
            connections.append(diff_module.StagedConnection(connection=connection.model_dump(mode="json")))
        settings = {
            **p.settings,
            "flow_id": flow_id,
            "node_id": p.node_id,
            "pos_x": p.pos_x,
            "pos_y": p.pos_y,
            "user_id": user_id,
        }
        additions.append(
            diff_module.StagedAddition(
                node_type=p.node_type,
                settings=settings,
                insertion_context=diff_module.StagedInsertionContext(
                    upstream_node_ids=upstream_ids,
                    right_input_node_id=right_id,
                    pos_x=p.pos_x,
                    pos_y=p.pos_y,
                ),
            )
        )
        created.append({"id": p.str_id, "type": p.node_type, "node_id": p.node_id})

    if not additions:
        logger.warning("oneshot (simple): no usable nodes after filtering: %s", "; ".join(warnings))
        raise OneShotError("no usable nodes after dropping writers/unknowns: " + "; ".join(warnings[:5]))

    session_id = f"simple-{flow_id}-{uuid.uuid4().hex[:8]}"
    graph_diff = diff_module.GraphDiff(
        session_id=session_id,
        flow_id=flow_id,
        additions=additions,
        connections_added=connections,
        rationale=rationale,
        user_id=user_id,
        surface=surface,
    )
    diff_id = diff_module.register_diff(graph_diff)
    return {
        "diff_id": diff_id,
        "op_count": len(additions),
        "created": created,
        "warnings": warnings,
        "rationale": rationale,
        "diff_payload": graph_diff.model_dump(mode="json"),
    }


async def generate_flow(
    *,
    provider: Provider,
    flow: Any,
    flow_id: int,
    user_id: int,
    user_request: str,
    max_tokens: int | None = None,
    mode: str = "one_shot",
    usage: dict[str, int] | None = None,
    values: bool = False,
    kept: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Generate a flow from ``user_request`` and register it as a GraphDiff.

    ``mode``:
      * ``"one_shot"`` (default) — validate each node through the executor
        (schema prediction + dry-run). For bigger models; catches errors early.
      * ``"simple"`` — build the diff directly, no validation until apply. For
        small local models; cheap and forgiving.
      * ``"code"`` — the model writes FlowFrame code, which the notebook's
        exec-free interpreter turns into nodes (:mod:`code_build`); the result
        also carries the accepted ``code``. Raises
        :class:`code_build.CodeBuildError` when the script still fails after
        its one repair round.

    Returns ``{diff_id, op_count, created, warnings, rationale, diff_payload}``.
    The build step is offloaded to a worker thread (the one-shot path can hit
    the kernel / worker for schema prediction).

    When the model declines to build (the request was a question, not a
    pipeline — see :func:`extract_answer`) the result carries its reply as
    ``answer`` with ``diff_id=None`` / ``op_count=0``, so the chat shows the
    reply instead of a parse error.

    The model is asked through :func:`~flowfile_core.ai.call.ask_model`; ``usage`` counts its calls and tokens.
    ``values`` and ``kept`` decide what code mode shows of the canvas (:func:`code_build.generate_code_flow`).
    """
    if mode == "code":
        from flowfile_core.ai.local_model import code_build

        return await code_build.generate_code_flow(
            provider=provider,
            flow=flow,
            flow_id=flow_id,
            user_id=user_id,
            user_request=user_request,
            max_tokens=max_tokens,
            usage=usage,
            values=values,
            kept=kept,
        )
    messages = [
        Message(role="system", content=SYSTEM_PROMPT),
        Message(role="user", content=user_request),
    ]
    response = await ask_model(
        provider,
        messages,
        surface="local_oneshot",
        user_id=user_id,
        usage=usage,
        max_tokens=max_tokens or 1024,
        response_format={"type": "json_object"},
    )
    content = response.content or ""
    answer = extract_answer(content)
    if answer is not None:
        return {
            "diff_id": None,
            "op_count": 0,
            "created": [],
            "warnings": [],
            "rationale": "Answered without building (the request did not describe a pipeline)",
            "diff_payload": None,
            "answer": answer,
        }
    spec = extract_flow_json(content)
    if mode == "simple":
        return await asyncio.to_thread(_build_simple_diff, flow=flow, flow_id=flow_id, spec=spec, user_id=user_id)
    return await asyncio.to_thread(_stage_flow, flow=flow, flow_id=flow_id, user_id=user_id, spec=spec)
