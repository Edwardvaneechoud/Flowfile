"""Subgraph + schema + sample serialiser.

Composes the per-call prompt context used by the AI surfaces:

* walks the :class:`flowfile_core.flowfile.flow_graph.FlowGraph` upstream
  from one or more "pinned" nodes;
* projects each visited node into a JSON-safe :class:`NodeSnapshot`;
* renders the snapshot as the user message;
* assembles the layered system prompt (``prompts/base.md`` concatenated
  with ``prompts/{level}.md``);
* hands the rendered context to :mod:`flowfile_core.ai.context.budget`
  for token-budget truncation when needed.

Sample rows are gated by ``samples_mode`` (default ``"off"``). PII
scrubbing is **not** performed here — that is the safety module's seam.

When ``resolve_schemas=True`` (the default) and an upstream node's
``predicted_schema`` is ``None``, the builder applies the tier-1
resolver for predictable upstreams (``static`` / ``source`` /
``passthrough`` per
:func:`flowfile_core.ai.tools.classification.is_predictable_via_mirror`)
by calling :meth:`FlowNode.get_predicted_schema(force=True)`, which
fires the registered ``schema_callback`` (or the
``_predicted_data_getter`` fallback). Dynamic node types
(``polars_code`` / ``python_script`` / ``pivot`` /
etc.) stay ``schema_status="unknown"`` from this surface — kernel
dry-run is reserved for the executor path. Callers that need the
cache-only behaviour pass ``resolve_schemas=False``
(``settings_autocomplete`` keeps its own resolver and does not opt in
here).
"""

from __future__ import annotations

import functools
import json
import logging
import re
from collections import deque
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field

from flowfile_core.ai.context.budget import BudgetReport, apply_budget, estimate_tokens
from flowfile_core.ai.context.mentions import (
    Mention,
    ResolvedMention,
    parse_mentions,
    resolve_mentions,
)
from flowfile_core.ai.feature_flag import send_data_allowed
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.safety import FlowSafetyConfig, prepare_samples
from flowfile_core.ai.tools.classification import is_predictable_via_mirror

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import (
        FlowfileColumn,
    )
    from flowfile_core.flowfile.flow_graph import FlowGraph
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode


SurfaceLiteral = Literal[
    "cmd_k",
    "ghost_node",
    "explain",
    "agent_complex",
    "agent_staged",
    "agent_live",
    "docgen",
    "settings_autocomplete",
    "lineage",
    "intent_classifier",
    "cron",
]

SamplesMode = Literal["off", "regex"]

PromptLevel = Literal["assist", "copilot", "planner"]

SURFACE_TO_LEVEL: dict[str, PromptLevel] = {
    "cmd_k": "copilot",
    "ghost_node": "copilot",
    "explain": "assist",
    "agent_complex": "planner",
    # ``agent_staged`` falls back to ``planner`` only when no stage is
    # supplied (defensive). When a stage IS supplied,
    # :func:`assemble_system_prompt` routes to a stage-specific suffix
    # via :data:`_STAGE_TO_PROMPT` instead of using this level mapping.
    "agent_staged": "planner",
    # ``agent_live`` shares the same per-stage suffix routing as
    # ``agent_staged`` (its state machine is identical through
    # fill_settings); ``planner`` is the no-stage fallback.
    "agent_live": "planner",
    "docgen": "assist",
    # Settings autocomplete maps to copilot — short-context
    # suggestion-shaped output. The strict-JSON-only instruction is
    # added inline by the autocomplete module's per-call system prompt
    # rather than living in a fourth level file.
    "settings_autocomplete": "copilot",
    # Lineage Q&A is a read-only Assist surface — same level mapping
    # as ``docgen`` and ``explain``. The lineage-specific shape
    # contract lives in the appended user-message block rather than a
    # fourth level file.
    "lineage": "assist",
    # Intent classifier — read-only single-shot judgement; level
    # mapping is nominal (the classifier injects its own tight system
    # prompt rather than using the layered prompt). Mapped to
    # ``copilot`` only because SURFACE_TO_LEVEL is exhaustive over
    # SurfaceLiteral; ``assemble_system_prompt`` is never called for
    # this surface.
    "intent_classifier": "copilot",
    # Cron NL→expression — single-shot JSON judgement. The cron module
    # injects its own tight system prompt rather than the layered prompt,
    # so ``assemble_system_prompt`` is never called for this surface. Mapped
    # to ``copilot`` only to keep SURFACE_TO_LEVEL exhaustive over
    # SurfaceLiteral (same posture as ``intent_classifier``).
    "cron": "copilot",
}


_STAGE_TO_PROMPT: dict[str, str] = {
    "plan": "stage_plan",
    "classify": "stage_classify",
    "pick_type": "stage_pick_type",
    "pick_upstream": "stage_pick_upstream",
    "fill_settings": "stage_fill_settings",
    "single_stage_op": "planner",
    "verify_completion": "stage_verify_completion",
}


_PROMPTS_DIR = Path(__file__).parent.parent / "prompts"

_HTML_COMMENT_OPEN = "<!--"
_HTML_COMMENT_CLOSE = "-->"

logger = logging.getLogger(__name__)


# Snapshot models


class ColumnSnapshot(BaseModel):
    """A single column in the prompt context.

    Carries only what the model actually needs — name and dtype always,
    sample values only when ``samples_mode != "off"``. ``name_exact`` is
    false for the rare name that could not be kept whole (see
    :func:`_sanitize_column_name`), which the model must not write back.
    """

    model_config = ConfigDict(frozen=True)

    name: str
    data_type: str
    nullable: bool | None = None
    sample: list[str] | None = None
    name_exact: bool = True


class NodeSnapshot(BaseModel):
    """Projection of a :class:`FlowNode` for prompt rendering."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    node_id: int | str
    name: str
    node_type: str
    settings: dict[str, Any] = Field(default_factory=dict)
    schema_columns: list[ColumnSnapshot] | None = None
    schema_status: Literal["known", "unknown"] = "unknown"
    is_pinned: bool = False
    # The error the node last failed with, as the data rule lets a model read it; whole when it is the run's own text.
    run_error: str | None = None
    run_error_whole: bool = False


class SubgraphSnapshot(BaseModel):
    """A pinned-plus-upstream slice of a :class:`FlowGraph`."""

    pinned_node_ids: list[int | str]
    nodes: list[NodeSnapshot]
    edges: list[tuple[int | str, int | str]] = Field(default_factory=list)
    samples_mode: SamplesMode = "off"


class PromptContext(BaseModel):
    """The full per-call prompt — system + user + message list."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    surface: SurfaceLiteral
    system: str
    user: str
    messages: list[Message]
    snapshot: SubgraphSnapshot
    report: BudgetReport
    resolved_mentions: list[ResolvedMention] = Field(default_factory=list)


# Public entry points


def render_prompt_context(
    graph: FlowGraph,
    pinned_node_ids: list[int | str] | int | str,
    *,
    surface: SurfaceLiteral,
    samples_mode: SamplesMode = "off",
    sample_rows: int = 5,
    mentions: list[Mention] | str | None = None,
    selection_node_ids: list[int | str] | None = None,
    max_columns_per_node: int | None = None,
    depth: int | None = None,
    resolve_schemas: bool = True,
    stage: str | None = None,
    picked_node_type: str | None = None,
    compact_settings: bool = False,
    local: bool = False,
    send_values: bool = True,
    kept_columns: frozenset[str] | set[str] | None = None,
    run_errors: bool = False,
    user_id: int | None = None,
    offered_tools: Sequence[Any] | None = None,
    reference_for_flow: bool = False,
    whole_lists: bool = False,
) -> PromptContext:
    """Build a budget-bounded :class:`PromptContext` for ``surface``.

    ``pinned_node_ids`` may be a single id or a list. ``mentions`` may be
    raw user text (parsed here) or a pre-parsed list of :class:`Mention`s.
    Any ``@flow`` / ``@selection`` / ``@node`` / ``@schema`` mention
    contributes its resolved ``node_ids`` to the pinned set so the
    subgraph walk includes them.

    ``resolve_schemas`` (default ``True``) applies the tier-1
    prospective-schema resolution for predictable upstreams (see
    module docstring). Pass ``False`` to fall back to the cache-only
    behaviour.

    ``local`` selects the on-device system prompt (see
    :func:`assemble_system_prompt`); ``False`` renders exactly the cloud
    prompt.

    ``send_values=False`` sends no sample rows and each node's settings
    without the data typed into them (:func:`flowfile_core.ai.data_rule.settings_without_values`).
    ``kept_columns`` (names :func:`flowfile_core.ai.data_rule.kept_columns`
    keeps from AI; ``None`` works them out from the flow's Catalog Readers)
    are taken out of every node's schema and settings with every name the
    flow derives from them, settings go without values, and any of them sends
    no sample rows either, since a column computed from a kept one under
    another name would carry its values. With nothing kept back the defaults
    render exactly as before.

    ``run_errors`` adds, under each node that failed when it last ran with its
    current settings, the error it failed with
    (:func:`flowfile_core.ai.data_rule.error_for_model`: whole only when
    values may go and nothing is kept back, else its exception class), so a
    chat or an agent run on the flow reads the failure the person sees.

    ``offered_tools`` is the planner's tool selection for the call, which
    the system prompt then describes (:func:`assemble_system_prompt`).

    ``reference_for_flow`` sends the node reference of a read-only surface with one line for every node type and the
    whole entry only for the node types of the nodes this call sends (:func:`_render_flow_node_reference`), for a
    call that is about those nodes and no other. The default sends every entry whole.

    On a read-only surface (``explain``, ``lineage``, ``docgen``) a node that passes its input's columns on says
    ``same columns as node N`` in place of its list (:func:`_same_columns`). ``whole_lists`` lists every node's columns
    there too, for a caller whose reply is made of those lists (the documentation) or is code that names the columns
    of its input (the node code writer, the "regenerate code" action). Every other surface always lists them.
    """

    from flowfile_core.ai import data_rule

    if kept_columns is None:
        kept_columns = data_rule.flow_kept_columns(graph, user_id)
    if not send_values or kept_columns:
        samples_mode = "off"
    pinned_list = _coerce_to_list(pinned_node_ids)
    mention_list, raw_text = _coerce_mentions(mentions)
    resolved = resolve_mentions(mention_list, graph, selection_node_ids=selection_node_ids)
    extra_pinned = [node_id for r in resolved for node_id in r.node_ids if node_id not in pinned_list]
    pinned_list = pinned_list + extra_pinned

    logger.debug(
        "render_prompt_context surface=%s samples_mode=%s sample_rows=%d pinned=%s",
        surface,
        samples_mode,
        sample_rows,
        pinned_list,
    )

    snapshot = extract_subgraph(graph, pinned_list, depth=depth, resolve_schemas=resolve_schemas)
    kept_columns = data_rule.with_derived(graph, kept_columns)
    snapshot = _attach_samples(snapshot, graph, samples_mode=samples_mode, sample_rows=sample_rows, user_id=user_id)
    snapshot = _apply_data_rule(snapshot, graph, send_values=send_values, kept_columns=kept_columns)
    if run_errors:
        snapshot = _attach_run_errors(snapshot, graph, send_values=send_values, kept_columns=kept_columns)
    snapshot.samples_mode = samples_mode

    same_columns = surface in _ASSIST_CATALOG_SURFACES and not whole_lists
    rendered_user = render_user_message(
        snapshot, user_text=raw_text, compact_settings=compact_settings, same_columns=same_columns
    )
    snapshot, report = apply_budget(
        snapshot,
        surface,
        samples_mode=samples_mode,
        rendered_size_hint=estimate_tokens(rendered_user),
        max_columns_per_node=max_columns_per_node,
    )
    rendered_user = render_user_message(
        snapshot, user_text=raw_text, compact_settings=compact_settings, same_columns=same_columns
    )
    report.estimated_input_tokens = estimate_tokens(rendered_user)

    # on-device the window is small: only a node the request named, never the whole flow an @flow pins
    formula_nodes = _coerce_to_list(pinned_node_ids) if local else pinned_list
    system = assemble_system_prompt(
        surface,
        stage=stage,
        picked_node_type=picked_node_type,
        local=local,
        formula_reference=_wants_formula_reference(surface, graph, formula_nodes),
        offered=offered_tools,
        reference_for=sorted({node.node_type for node in snapshot.nodes}) if reference_for_flow else None,
    )
    messages = [
        Message(role="system", content=system),
        Message(role="user", content=rendered_user),
    ]

    return PromptContext(
        surface=surface,
        system=system,
        user=rendered_user,
        messages=messages,
        snapshot=snapshot,
        report=report,
        resolved_mentions=resolved,
    )


def extract_subgraph(
    graph: FlowGraph,
    pinned_node_ids: list[int | str] | int | str,
    *,
    depth: int | None = None,
    resolve_schemas: bool = True,
) -> SubgraphSnapshot:
    """Walk upstream from ``pinned_node_ids``, returning a snapshot.

    ``depth=None`` walks the full transitive upstream; ``depth=0`` is
    the pinned set only; ``depth=N`` is the pinned set plus ``N``
    levels of parents. Nodes are returned in topological upstream-first
    order so :mod:`budget` can drop the furthest-upstream entries first.

    ``resolve_schemas`` (default ``True``) is forwarded to
    :func:`snapshot_node` — see the module docstring for the
    schema-resolution semantics.
    """

    pinned_list = _coerce_to_list(pinned_node_ids)
    pinned_nodes: list[FlowNode] = [
        node for node in (graph.get_node(node_id) for node_id in pinned_list) if node is not None
    ]
    pinned_resolved_ids = {node.node_id for node in pinned_nodes}

    visited: dict[int | str, FlowNode] = {node.node_id: node for node in pinned_nodes}
    order: list[FlowNode] = list(pinned_nodes)
    edges: set[tuple[int | str, int | str]] = set()

    queue: deque[tuple[FlowNode, int]] = deque((node, 0) for node in pinned_nodes)
    while queue:
        current, level = queue.popleft()
        if depth is not None and level >= depth:
            continue
        for parent in current.all_inputs:
            edges.add((parent.node_id, current.node_id))
            if parent.node_id in visited:
                continue
            visited[parent.node_id] = parent
            order.append(parent)
            queue.append((parent, level + 1))

    topo: list[FlowNode] = list(reversed(order))

    snapshots = [
        snapshot_node(
            node,
            samples_mode="off",
            sample_rows=0,
            is_pinned=node.node_id in pinned_resolved_ids,
            resolve_schemas=resolve_schemas,
        )
        for node in topo
    ]

    return SubgraphSnapshot(
        pinned_node_ids=list(pinned_resolved_ids),
        nodes=snapshots,
        edges=sorted(edges),
        samples_mode="off",
    )


def snapshot_node(
    node: FlowNode,
    *,
    samples_mode: SamplesMode = "off",
    sample_rows: int = 0,
    is_pinned: bool = False,
    resolve_schemas: bool = True,
    user_id: int | None = None,
) -> NodeSnapshot:
    """Project ``node`` into a JSON-safe :class:`NodeSnapshot`.

    Sample rows are only attached when ``samples_mode != "off"`` and
    the node has cached predicted data with ``data`` populated. PII
    scrubbing is **not** applied here — the safety module wraps this
    seam.

    When ``resolve_schemas=True`` (default) and the cached predicted
    schema is empty, this fires the tier-1 resolver for predictable
    upstreams; see the module docstring.
    """

    settings_dict = _settings_to_dict(node.setting_input)
    columns: list[ColumnSnapshot] | None = None
    status: Literal["known", "unknown"] = "unknown"

    predicted = _safe_get_predicted_schema(node)
    if predicted is None and resolve_schemas:
        predicted = _resolve_predicted_schema_if_predictable(node)
    if predicted is not None:
        columns = [_column_snapshot(col) for col in predicted]
        status = "known"

    if samples_mode != "off" and sample_rows > 0 and columns is not None:
        sample_rows_data = _safe_get_sample_data(node, sample_rows)
        if not sample_rows_data and user_id is not None and send_data_allowed():
            from flowfile_core.ai.context.catalog_samples import catalog_reader_rows

            sample_rows_data = catalog_reader_rows(node, user_id, sample_rows)
        if sample_rows_data:
            columns = _attach_samples_to_columns(columns, sample_rows_data)

    return NodeSnapshot(
        node_id=node.node_id,
        name=getattr(node, "name", None) or str(node.node_id),
        node_type=node.node_type,
        settings=settings_dict,
        schema_columns=columns,
        schema_status=status,
        is_pinned=is_pinned,
    )


def assemble_system_prompt(
    surface: SurfaceLiteral,
    *,
    stage: str | None = None,
    picked_node_type: str | None = None,
    local: bool = False,
    formula_reference: bool = False,
    offered: Sequence[Any] | None = None,
    code_reference: bool = False,
    reference_for: Sequence[str] | None = None,
) -> str:
    """Compose the layered system prompt for ``surface``.

    Reads ``prompts/base.md`` plus ``prompts/{level}.md`` (where
    ``level`` is mapped from ``surface`` via :data:`SURFACE_TO_LEVEL`),
    strips HTML comment markers, and joins them with a blank line.

    Tool-calling surfaces (``agent_complex``, ``cmd_k``, ``ghost_node``,
    and the staged surfaces) get a ``Tool catalog`` block — agent-shaped
    "when to call this tool" prose used to disambiguate which tool to
    dispatch. Read-only / advisory surfaces (``explain``, ``lineage``,
    ``docgen``) get a separate ``Flowfile node reference`` block built
    from per-node ``user_instructions`` (palette label, sidebar
    section, key settings, worked example, pitfalls) so the chat can
    answer "how do I X" with the user's actual UI vocabulary instead of
    inventing names like "transform node". ``settings_autocomplete``
    is a constrained-JSON surface and skips both blocks.

    For ``surface="agent_staged"`` the suffix is selected from
    :data:`_STAGE_TO_PROMPT` per the supplied ``stage``. The catalog
    block also varies by stage: the full catalog at ``"pick_type"``, a
    single-node block at ``"fill_settings"`` (using
    ``picked_node_type``), and an empty catalog at the other stages.

    ``local=True`` is the on-device (llama.cpp) variant: assist-level
    surfaces take ``prompts/local_assist.md`` instead of ``assist.md``
    (no exact-block instruction a small model
    would parrot) and the node reference collapses to one line per
    node so the whole prompt fits a small context window. The default
    ``False`` produces the cloud prompt byte for byte.

    ``formula_reference`` ends the prompt with the formula language's
    function list (:func:`_build_formula_function_reference_block`), once:
    a catalog block that already holds it (``fill_settings`` for a
    ``formula`` node) is left as it is.

    ``offered`` is the tool selection of the call this prompt is for (the
    planner's :func:`~flowfile_core.ai.agents.planner.catalog.turn_tools`):
    the catalog block then describes those tools and no other, and the
    formula functions are left out when none of them can write a formula.
    ``None`` describes every tool of the surface. The planner sections
    about a tool the call does not have are then left out, and so are the
    parts the planner sends in its own message, beside what they are about
    (:func:`_sections_for`). A run that named the steps it needs gets the
    formula functions there too, with the step that writes a formula, so
    its system prompt is the same whatever it named.

    A prompt may mark a part ``<!-- for: group_by, pivot -->``: it is sent only when ``picked_node_type`` is
    one of those steps, and always when no step is picked. A part marked ``<!-- not at: fill_settings -->`` is
    left out at those stages of the staged machine and sent everywhere else (:func:`_for_call`).

    ``code_reference`` ends the prompt with how Polars code behaves
    (:data:`~flowfile_core.ai.tools.node_docs.POLARS_CODE_FACTS`) for a stage that may change a
    ``polars_code`` step and has no description of it; a prompt that already holds them is left as it is.

    ``reference_for`` names the node types whose entry of the node reference goes whole on a read-only surface; every
    other node type goes as one line (:func:`_render_flow_node_reference`). ``None`` sends every entry whole. At
    ``pick_type`` it does the same for the tool catalog (:func:`_render_type_menu`), and the prompt's parts marked
    ``<!-- not at: pick_type_by_line -->`` are left out for those marked ``<!-- not at: pick_type -->``.

    Raises ``ValueError`` for unknown surfaces.
    """

    if surface not in SURFACE_TO_LEVEL:
        raise ValueError(f"Unknown surface {surface!r}. Expected one of {sorted(get_args(SurfaceLiteral))}.")

    staged_stage = stage if surface in ("agent_staged", "agent_live") else None
    base = _load_prompt("base", stage=staged_stage)
    # ``agent_live`` reuses the same per-stage suffix routing as
    # ``agent_staged``: identical state machine through fill_settings,
    # only the post-apply behaviour differs.
    if surface in ("agent_staged", "agent_live") and stage:
        suffix_name = _STAGE_TO_PROMPT.get(stage, SURFACE_TO_LEVEL[surface])
    else:
        suffix_name = SURFACE_TO_LEVEL[surface]
    if local and suffix_name == "assist":
        suffix_name = _LOCAL_ASSIST_PROMPT
    by_line = staged_stage == "pick_type" and reference_for is not None
    suffix = _load_prompt(
        suffix_name,
        picked_node_type if stage == "fill_settings" else None,
        (_PICK_TYPE_BY_LINE if by_line else stage) if staged_stage == "pick_type" else None,
    )
    live_only = _load_prompt(_LIVE_FILL_SETTINGS_PROMPT) if surface == "agent_live" and stage == "fill_settings" else ""
    catalog = _build_catalog_block(
        surface,
        stage=stage,
        picked_node_type=picked_node_type,
        local=local,
        offered=offered,
        reference_for=reference_for,
    )
    if suffix_name == _PLANNER_PROMPT and offered is not None:
        suffix = _sections_for(suffix, offered, described=_CATALOG_HEADER in catalog)
    formulas = ""
    if formula_reference and _FORMULA_REFERENCE_HEADER not in catalog and _may_write_formula(offered):
        formulas = _build_formula_function_reference_block()
    code = _build_polars_code_block() if code_reference and not _holds_polars_code_facts(catalog) else ""
    blocks = [block for block in (base, suffix, live_only, catalog, formulas, code) if block]
    return "\n\n".join(blocks)


_CATALOG_HEADER = "## Tool catalog"
_PLANNER_PROMPT = "planner"
_NODE_REFERENCE_HEADER = "## Flowfile node reference"
_LOCAL_ASSIST_PROMPT = "local_assist"
# What a part of ``stage_pick_type.md`` is marked with when it is not for the call that gets one line per type.
_PICK_TYPE_BY_LINE = "pick_type_by_line"
# How to read the observation Live appends after a step; a staged run never gets one.
_LIVE_FILL_SETTINGS_PROMPT = "stage_fill_settings_live"

# Surface that gets the full catalog block. ``agent_complex`` is the
# one-shot full-catalog surface; ``agent_staged`` renders the catalog
# only at the ``pick_type`` stage via the per-stage branch in
# :func:`_build_catalog_block`.
_FULL_CATALOG_SURFACES: frozenset[str] = frozenset({"agent_complex"})

# Surfaces that get a narrowed catalog filtered to their preset.
_PRESET_CATALOG_SURFACES: frozenset[str] = frozenset({"cmd_k", "ghost_node"})

# Read-only / advisory ("assist-level") surfaces — they don't call tools
# but they advise the user about Flowfile, so they need user-facing UI
# vocabulary. We give them a per-node-type reference rendered from
# ``user_instructions`` (palette label, sidebar, settings labels, worked
# example, pitfalls) so "how do I X" answers cite real UI elements
# instead of hallucinating names like "transform node" or "expression
# editor".
_ASSIST_CATALOG_SURFACES: frozenset[str] = frozenset({"explain", "lineage", "docgen"})

_NODE_TYPE_TOOL_PREFIX = "flowfile.graph.add_"

# The planner.md sections about adding a source, and the start of the one bullet in them that always applies.
SOURCE_SECTION = "### Do not auto-wire freshly added source nodes"
_TABLES_SECTION = "## Tables from the catalog"
_TABLES_GENERAL_RULE = "* Never make up a table or an id."
_CATALOG_SECTION = "## Consult the tool catalog"

_ADDS = "add"
_CONNECT = "flowfile.graph.connect"
_UPDATE = "flowfile.graph.update_node_settings"
_SECTION_TOOLS: dict[str, tuple[str, ...]] = {
    "## Node id discipline": (_ADDS,),
    "## Connection discipline": (_ADDS, _CONNECT),
    SOURCE_SECTION: (_CONNECT,),
    "### Combining / joining sources is an `add`, not a `connect`": (_ADDS, _CONNECT),
    "## Modification discipline": (_UPDATE,),
    "### Re-routing a node's input": (_UPDATE, _CONNECT, "flowfile.graph.delete_connection"),
    "## Upstream id discipline": (_ADDS,),
}
"""The planner.md sections that are about a tool, each with the tools one of which a call must have to get it;
:data:`_ADDS` stands for any tool that adds a step."""


def _planner_sections(planner: str) -> list[str]:
    return re.split(r"(?m)^(?=#{2,3} )", planner)


def planner_section(heading: str) -> str:
    """The section of ``prompts/planner.md`` under ``heading``, for a caller that sends it in its own message, beside
    what it is about; ``""`` when the file has no such heading."""
    for section in _planner_sections(_load_prompt(_PLANNER_PROMPT)):
        if section.partition("\n")[0].strip() == heading:
            return section.strip()
    return ""


def catalog_table_rules() -> str:
    """The bullets of ``prompts/planner.md`` on adding a table the message lists. They go beside that list, in the
    planner's message, and not in a system prompt built for a tool selection (:func:`_sections_for`)."""
    lines = planner_section(_TABLES_SECTION).splitlines()
    return "\n".join(x for x in lines if x.startswith("* ") and not x.startswith(_TABLES_GENERAL_RULE))


def _sections_for(planner: str, offered: Sequence[Any], described: bool = True) -> str:
    """``planner`` for a call that may use the tools ``offered``: without the sections about a tool it does not have
    (:data:`_SECTION_TOOLS`), and without the pointer to the tool catalog when none is ``described`` in this prompt.
    A run that named its steps gets how to leave a new source unwired only with a source tool of its own (the host
    refuses such a wire anyway). The bullets on adding a listed catalog table are left out: the planner sends them
    beside the list (:func:`catalog_table_rules`). The words that open those bullets stay with the rule never to
    make a table up, which speaks of the section they introduce. A heading this does not know always goes."""
    from flowfile_core.ai.tools import step_menu
    from flowfile_core.ai.tools.classification import classify_node_type

    def is_source(step: str) -> bool:
        return classify_node_type(step) == "source" or step_menu.custom_inputs(step) == 0

    names = {tool.name for tool in offered}
    whole = {name.removeprefix(_NODE_TYPE_TOOL_PREFIX) for name in names if name.startswith(_NODE_TYPE_TOOL_PREFIX)}
    has = {*names, *([_ADDS] if whole or step_menu.PLACE_STEP in names else [])}
    scoped = step_menu.is_scoped(offered)
    kept: list[str] = []
    for section in _planner_sections(planner):
        heading = section.partition("\n")[0].strip()
        needed = _SECTION_TOOLS.get(heading)
        if needed is not None and not has.intersection(needed):
            continue
        if heading == _CATALOG_SECTION and not described:
            continue
        if heading == _TABLES_SECTION:
            lines = section.splitlines(keepends=True)
            section = "".join(x for x in lines if not x.startswith("* ") or x.startswith(_TABLES_GENERAL_RULE))
        elif heading == SOURCE_SECTION and scoped and not any(map(is_source, whole)):
            continue
        kept.append(section)
    return "".join(kept)


def _build_catalog_block(
    surface: str,
    *,
    stage: str | None = None,
    picked_node_type: str | None = None,
    local: bool = False,
    offered: Sequence[Any] | None = None,
    reference_for: Sequence[str] | None = None,
) -> str:
    """Build the narrative block for ``surface``.

    Two views over one source-of-truth:

    * **Tool-calling surfaces** (``agent_complex`` / ``cmd_k`` /
      ``ghost_node``) — emit ``## Tool catalog`` with each tool's
      ``long_description`` plus, where set, a fenced
      ``agent_payload_example`` showing the literal JSON the executor
      accepts. Agent-shaped: *"when to call this tool"*.
    * **Assist-level surfaces** (``explain`` / ``lineage`` / ``docgen``)
      — emit ``## Flowfile node reference`` with each node-type tool's
      ``user_instructions`` only (palette label / sidebar / settings
      labels / worked example / pitfalls). User-shaped: *"how does the
      user do this in the UI"*. Agent specs and payload examples are
      omitted: the chat surface can't call tools, surfacing them would
      only confuse the model into mixing UI advice with tool-call talk.
    * ``settings_autocomplete`` — returns ``""`` (constrained-JSON
      output, no narrative grounding needed).
    * ``local=True`` swaps the assist-level reference for the one-line
      per node form (:func:`_render_compact_node_reference`).
    * ``reference_for`` (node types) gives the assist-level reference as
      that one-line form followed by the whole entries of those node types
      (:func:`_render_flow_node_reference`); ``None`` gives every entry whole.

    ``agent_staged`` is per-stage:

    * ``stage="pick_type"`` — full ``## Tool catalog`` with every node
      type's narrative grounding so the LLM picks the right one; with
      ``reference_for`` one line per type and those types' narratives
      (:func:`_render_type_menu`).
    * ``stage="fill_settings"`` — a single-node block scoped to
      ``picked_node_type`` (description + payload example). Other
      stages get ``""`` — they don't need catalog content because
      their decision space is already constrained by the
      function-calling enum.

    ``offered`` is the call's own tool selection when the planner made
    one: the agent surfaces then describe exactly those tools (at
    ``pick_type`` the node types in the offered enum), so the prompt
    never explains a tool the call cannot use. ``None`` describes every
    tool of the surface.

    Lazy-imports ``tools.registry`` so the prompts package stays
    independently importable in tests that mock the catalog.
    """

    from flowfile_core.ai.tools import availability
    from flowfile_core.ai.tools.registry import build_tool_catalog

    full_catalog = build_tool_catalog()

    if surface in ("agent_staged", "agent_live"):
        if stage == "pick_type":
            # Only what this stage can pick: the node types in the pick_node_type enum of this call.
            picker = offered if offered is not None else build_tool_catalog(surface="staged_pick_type")
            tools = availability.documented(picker, build_tool_catalog(surface="agent_complex"))
            if reference_for is not None:
                return _render_type_menu(tools, reference_for)
            catalog_block = _render_tool_catalog(tools)
            # Append palette-label vs node_type disambiguation. Only
            # at pick_type (other stages don't pick types and don't
            # need the warning).
            disambig = _build_palette_label_disambiguation_block()
            if disambig:
                return f"{catalog_block}\n\n{disambig}"
            return catalog_block
        if stage == "classify":
            # Some models bypass classify_intent and emit
            # pick_node_type directly at this stage. Surface the
            # disambiguation block at classify too so the warning
            # reaches the LLM regardless of bypass. Cheap (~600 chars)
            # and only runs at the classify round, which has the
            # smallest budget anyway.
            disambig = _build_palette_label_disambiguation_block()
            return disambig or ""
        if stage == "fill_settings" and picked_node_type:
            return _build_single_node_block(picked_node_type, full_catalog)
        return ""

    if surface in _FULL_CATALOG_SURFACES:
        tools = list(offered) if offered is not None else build_tool_catalog(surface="agent_complex")
        return _render_tool_catalog(tools)
    if surface in _PRESET_CATALOG_SURFACES:
        tools = build_tool_catalog(surface=surface)
        return _render_tool_catalog(tools)
    if surface in _ASSIST_CATALOG_SURFACES:
        node_tools = [tool for tool in full_catalog if tool.name.startswith(_NODE_TYPE_TOOL_PREFIX)]
        if local:
            return _render_compact_node_reference(node_tools)
        if reference_for is not None:
            return _render_flow_node_reference(node_tools, reference_for)
        return _render_node_reference(node_tools)
    return ""


_LEADS_WITH_THE_LABEL = "The catalog above leads with the palette label (in *italics* or quotes)."


@functools.lru_cache(maxsize=1)
def _palette_label_disambiguation_pairs() -> tuple[tuple[str, str], ...]:
    """Return ``(node_type, palette_label)`` pairs where snake-casing
    the palette label produces a different identifier from the
    registered ``node_type``.

    These are the exact mismatches that confuse small LLMs into
    emitting the snake-cased palette label as a ``node_type``. The
    disambiguation block (rendered at ``stage="pick_type"``) lists
    these so the LLM sees the explicit do/don't pairing.

    Cached at module level — palette labels are static at runtime.
    """
    try:
        from flowfile_core.ai.tools.node_docs import palette_label_for
        from flowfile_core.schemas.schemas import NODE_TYPE_TO_SETTINGS_CLASS
    except Exception:
        return ()

    pairs: list[tuple[str, str]] = []
    for nt in sorted(NODE_TYPE_TO_SETTINGS_CLASS.keys()):
        label = palette_label_for(nt)
        if not label or label == nt:
            continue
        snake = label.lower().replace(" ", "_")
        if snake != nt and snake.replace("-", "_") != nt:
            pairs.append((nt, label))
    return tuple(pairs)


def _build_palette_label_disambiguation_block(leads_with: str = _LEADS_WITH_THE_LABEL) -> str:
    """Render the do/don't section warning the LLM that the
    function-calling enum is the snake_case ``node_type``, not the
    snake-cased palette label. Rendered at the ``pick_type`` stage of
    ``agent_staged`` (where the LLM is about to pick a node_type).
    ``leads_with`` says what the catalog above it shows first.
    """
    pairs = _palette_label_disambiguation_pairs()
    if not pairs:
        return ""

    lines: list[str] = [
        "## Important: enum is `node_type`, NOT the palette label",
        "",
        (
            "The function-calling enum on ``flowfile.meta.pick_node_type`` "
            f"is the registered snake_case ``node_type``. {leads_with} DO NOT "
            "snake-case the palette label and submit it — the enum will "
            "reject every value not on this list. Common confusions:"
        ),
        "",
    ]
    for nt, label in pairs:
        lines.append(f"- ✅ ``{nt}``  ❌ ``{label.lower().replace(' ', '_')}`` (palette label *\"{label}\"*)")
    return "\n".join(lines)


def _formula_function_names() -> tuple[str, ...]:
    """The formula language's functions, from the one list the parse messages read too
    (:func:`flowfile_core.flowfile.flow_data_engine.formula_entries.formula_function_names`); empty when the
    library cannot say. Imported here so the prompts package stays light to import."""
    from flowfile_core.flowfile.flow_data_engine.formula_entries import formula_function_names

    return formula_function_names()


def _build_sql_query_caveat_block() -> str:
    """Conditional sql_query-specific guidance. Renders ONLY at stage
    ``fill_settings`` when ``picked_node_type == "sql_query"`` (gated
    by the caller in ``_build_single_node_block``). Other node types
    don't see this block. Pick_type / agent_complex full-catalog
    rounds also don't render it — keeping the caveat scoped to the one
    prompt where the LLM is about to stage a sql_query, exactly when
    the guidance is actionable.

    **Table-name convention.** Upstream inputs are registered
    positionally as ``input_1``, ``input_2``, ... by
    :func:`flowfile_core.flowfile.flow_data_engine.flow_data_engine.execute_sql_query`
    (``ctx.register(f"input_{i + 1}", ...)``). The chat LLM
    previously hallucinated ``join_<node_id>``-shaped table names
    from the prior worked example; the agent inherited the
    hallucination and produced ``FROM join_5`` SQL that hit
    ``relation 'join_5' was not found`` at runtime.

    (``add_sql_query`` now registers a ``schema_callback`` that
    resolves the output schema by running the query plan over 0-row
    inputs, so the node predicts like any other and no longer needs a
    Development-mode refusal caveat.)
    """
    return (
        "## sql_query-specific guidance\n"
        "\n"
        "**Upstream table names — positional, NEVER node-id-based.** "
        "When you stage this node, the host registers each upstream "
        "input as ``input_1``, ``input_2``, ... (in connect order). "
        "Always write ``FROM input_1`` (single upstream) or "
        "``FROM input_1 a JOIN input_2 b ON ...`` (multiple "
        "upstreams). Do **NOT** invent table names from the upstream "
        "node's id, type, or display name (e.g. ``FROM join_5`` is "
        "wrong — it will fail at runtime with ``relation 'join_5' "
        "was not found``). This is true regardless of what the chat "
        "trail above may have suggested."
    )


_FORMULA_REFERENCE_HEADER = "## Formula functions (Flowfile expression library)"
_FORMULA_FALLBACK_NAMES = (
    "concat",
    "contains",
    "lowercase",
    "replace",
    "round",
    "to_date",
    "to_float",
    "to_integer",
    "to_string",
    "trim",
    "uppercase",
)


def _build_formula_function_reference_block() -> str:
    """The functions a Flowfile formula may call, with the mistakes a model makes most.

    One block for every prompt that writes, changes or diagnoses a formula: the staged loop's
    ``fill_settings`` for a ``formula`` node, Single-shot full, the modify step and the assist
    surfaces when a formula step is in view (:func:`assemble_system_prompt`, ``formula_reference``).
    A function outside this list does not exist, so a prompt that reads a formula without it
    invents one (``to_float64``) or blames a real one (``replace``).
    """
    from flowfile_core.ai.tools.formula_check import EVERY_ENTRY, FORMULA_PITFALLS

    names = _formula_function_names() or _FORMULA_FALLBACK_NAMES
    body = ", ".join(f"``{n}``" for n in names)
    return (
        f"{_FORMULA_REFERENCE_HEADER}\n"
        "\n"
        "These are ALL the functions a Flowfile formula may call (a Formula node's expression, a "
        "Multi-field formula, an advanced filter, a gate's formula). A name that is not in this list "
        "does not exist. "
        "Call them like ``uppercase([col])`` or ``concat([first], ' ', "
        "[last])``. Column references use SQL-style ``[column_name]`` "
        "(square brackets), NOT ``pl.col(...)``.\n"
        "\n"
        f"**Common mistakes.** {FORMULA_PITFALLS} {EVERY_ENTRY}\n"
        "\n"
        f"{body}"
    )


_POLARS_CODE_HEADER = "## Polars code (`polars_code` steps)"


def _build_polars_code_block() -> str:
    """How Polars code behaves where a model gets it wrong without an error, for a prompt that may change a
    ``polars_code`` step and does not describe that step."""
    from flowfile_core.ai.tools.node_docs import POLARS_CODE_FACTS

    return f"{_POLARS_CODE_HEADER}\n\n{POLARS_CODE_FACTS}"


def _holds_polars_code_facts(catalog: str) -> bool:
    from flowfile_core.ai.tools.node_docs import POLARS_CODE_FACTS

    return POLARS_CODE_FACTS in catalog


_FORMULA_TEXT_NODE_TYPES: frozenset[str] = frozenset({"formula", "multi_field_formula"})
_FORMULA_WRITING_TOOLS: frozenset[str] = frozenset(
    {f"{_NODE_TYPE_TOOL_PREFIX}{node_type}" for node_type in (*_FORMULA_TEXT_NODE_TYPES, "filter", "gate")}
    | {"flowfile.graph.update_node_settings"}
)


def _may_write_formula(offered: Sequence[Any] | None) -> bool:
    """Whether the system prompt of a call offered ``offered`` holds the formula functions: a call with no selection
    of its own, and one that can write formula text. Not a run that named its steps: it gets them in its messages,
    with a step that writes a formula (:func:`formula_step`), so its system prompt stays the same."""
    from flowfile_core.ai.tools import step_menu

    if offered is None:
        return True
    return not step_menu.is_scoped(offered) and any(tool.name in _FORMULA_WRITING_TOOLS for tool in offered)


def formula_step(node_type: str | None) -> bool:
    """Whether adding a step of ``node_type`` may write text in the formula language."""
    return f"{_NODE_TYPE_TOOL_PREFIX}{node_type}" in _FORMULA_WRITING_TOOLS


def writes_formula(node: Any) -> bool:
    """Whether ``node``'s settings hold text in the formula language: a Formula or Multi-field formula node,
    a filter in advanced mode, a gate on a formula."""
    node_type = getattr(node, "node_type", None)
    if node_type in _FORMULA_TEXT_NODE_TYPES:
        return True
    settings = getattr(node, "setting_input", None)
    if node_type == "filter":
        return getattr(getattr(settings, "filter_input", None), "mode", None) == "advanced"
    if node_type == "gate":
        return getattr(getattr(settings, "gate_input", None), "condition_source", None) == "formula"
    return False


def _wants_formula_reference(surface: str, graph: Any, node_ids: Iterable[int | str]) -> bool:
    """Whether a prompt for ``surface`` over ``node_ids`` needs the formula functions: Single-shot full always,
    since any step it adds may be a formula; an assist surface when one of those nodes holds formula text."""
    if surface in _FULL_CATALOG_SURFACES:
        return True
    if surface not in _ASSIST_CATALOG_SURFACES:
        return False
    return any(writes_formula(graph.get_node(node_id)) for node_id in node_ids)


def _build_single_node_block(node_type: str, full_catalog: list[Any]) -> str:
    """Render one node's narrative + payload example for stage 3.

    Used by ``agent_staged`` at stage ``fill_settings``: the LLM has
    already picked the node type at stage 1, so the system prompt only
    needs that one type's settings reference (not the full 40-type
    catalog). Mirrors :func:`_render_tool_catalog` for the single-tool
    case, including the fenced ``Example payload`` block when one
    exists in ``NODE_AGENT_PAYLOAD_EXAMPLES``.

    When the stage-3 tool exposes the inner-input shape (e.g.
    ``GroupByInput`` for ``group_by``), the rendered example is
    trimmed to the inner shape too. Without this trim the LLM would
    see the full envelope (``{"flow_id": 1, "node_id": 99,
    "groupby_input": {"agg_cols": [...]}}``) but a tool spec that
    expects only ``{"agg_cols": [...]}`` — confusing for any model and
    especially for smaller ones.

    Returns ``""`` when no matching tool is found in the catalog
    (defensive: stage 1 enforces a registered node type via the
    ``pick_node_type`` enum).
    """
    add_name = f"{_NODE_TYPE_TOOL_PREFIX}{node_type}"
    tool = next((t for t in full_catalog if t.name == add_name), None)
    if tool is None:
        return ""

    from flowfile_core.ai.tools.registry import get_staged_fill_inner_field_name

    inner_field = get_staged_fill_inner_field_name(node_type)
    example = tool.agent_payload_example.strip() if tool.agent_payload_example else ""
    if example and inner_field is not None:
        example = _trim_example_to_inner_shape(example, inner_field)

    lines: list[str] = ["## Node settings reference", ""]
    description = (tool.long_description or tool.description or "").strip()
    if description:
        lines.append(description)
        lines.append("")
    if example:
        lines.append("Example payload (use this exact shape):")
        lines.append("```json")
        lines.append(example)
        lines.append("```")
        lines.append("")

    # When the picked type is ``formula``, append the canonical
    # Flowfile-expression function list. Gated to this exact case so
    # the catalog at pick_type / agent_complex never carries the
    # (potentially long) function-name dump on every round.
    if node_type in _FORMULA_TEXT_NODE_TYPES:
        lines.append(_build_formula_function_reference_block())

    # sql_query has two issues that need pre-warning the LLM about
    # at the moment of staging: (a) upstream tables are registered
    # positionally as ``input_1``/``input_2``/... (the chat LLM has
    # been observed to hallucinate ``join_<node_id>`` table names),
    # and (b) Development mode trips ``UnpredictableSchema`` because
    # the node has no ``schema_callback``. polars_code has its own
    # predictor path that works fine, so it's NOT included in this
    # gate.
    if node_type == "sql_query":
        lines.append(_build_sql_query_caveat_block())

    return "\n".join(lines).rstrip()


def _trim_example_to_inner_shape(example_json: str, inner_field: str) -> str:
    """Strip the wrapper envelope from a payload example.

    ``NODE_AGENT_PAYLOAD_EXAMPLES`` carries the full validated payload
    (``{"flow_id": 1, "node_id": 99, "<inner_field>": {...}}``). The
    inner-input stage-3 tool spec only accepts ``{...}`` (the inner
    object directly), so the example must be trimmed to match. Returns
    the original ``example_json`` unchanged when parsing fails or the
    inner field is missing — defensive: a stale example surface still
    renders, and the LLM has the JSON-schema spec to fall back on.
    """
    import json as _json

    try:
        data = _json.loads(example_json)
    except (TypeError, ValueError):
        return example_json
    if not isinstance(data, dict):
        return example_json
    inner_value = data.get(inner_field)
    if inner_value is None:
        return example_json
    try:
        return _json.dumps(inner_value, indent=2)
    except (TypeError, ValueError):
        return example_json


def _render_tool_catalog(tools: list[Any]) -> str:
    """Render the agent-shaped ``## Tool catalog`` block.

    Includes ``long_description`` for every documented tool, plus a
    fenced JSON ``Example payload`` block for the seven node types
    whose Pydantic shape diverges from the natural LLM guess
    (group_by / pivot / join / fuzzy_match / select / unpivot /
    text_to_rows — see ``NODE_AGENT_PAYLOAD_EXAMPLES``).
    """

    documented = [tool for tool in tools if tool.long_description]
    if not documented:
        return ""
    documented.sort(key=lambda tool: tool.name)
    lines: list[str] = [
        _CATALOG_HEADER,
        "",
        (
            "Detailed guidance per tool below — use this to choose which tool "
            "fits the user's request. The JSON Schema parameters are sent "
            "separately on each call; this section is the *when to use* "
            "narrative. Match the user's intent to the closest match here "
            "before emitting a tool call. For a handful of node types whose "
            "Pydantic shape diverges from the natural guess, an `Example "
            "payload` block follows the description — copy that exact shape, "
            "don't re-derive it from the JSON Schema."
        ),
        "",
    ]
    for tool in documented:
        lines += _render_tool_entry(tool)
    return "\n".join(lines).rstrip()


def _render_tool_entry(tool: Any) -> list[str]:
    """One tool of the catalog: its heading, its long description and its example payload when it has one.

    For ``flowfile.graph.add_<type>`` entries the snake_case node_type goes beside the heading, so the LLM sees the
    enum value at every catalog entry, not only in the trailing disambiguation block. Catches the common confusion
    where the LLM snake-cases the palette label (*"Sort data"* → ``sort_data``): the heading reads
    ``add_sort  (node_type: `sort`)``.
    """
    heading = f"### {tool.name}"
    if tool.name.startswith(_NODE_TYPE_TOOL_PREFIX):
        heading += f"  (node_type: `{tool.name.removeprefix(_NODE_TYPE_TOOL_PREFIX)}`)"
    lines = [heading, tool.long_description.strip()]
    if tool.agent_payload_example:
        lines += ["", "Example payload:", "```json", tool.agent_payload_example.strip(), "```"]
    return [*lines, ""]


_TYPE_MENU_INTRO = (
    "Every node type you can pick, one line each: the `node_type` and what the step does. Pick the one whose line "
    "matches the request; its settings are described to you after you picked it."
)
_TYPES_IN_FULL_HEADING = "## Types this flow or your plan already has, in full"


def _render_type_menu(tools: list[Any], node_types: Sequence[str]) -> str:
    """The tool catalog of the staged path's pick-type call: one line per type
    (:func:`~flowfile_core.ai.tools.step_menu.pick_lines`), the warning on palette labels, then the whole entry of each
    of ``node_types``. The first two are the same for every flow with a step, so they stay the start a provider
    reuses. Choosing takes what a step does; its settings and pitfalls come with the stage that fills them in."""
    from flowfile_core.ai.tools import step_menu

    listed = sorted(tools, key=lambda tool: tool.name)
    wanted = {f"{_NODE_TYPE_TOOL_PREFIX}{node_type}" for node_type in node_types}
    blocks = [
        "\n".join([_CATALOG_HEADER, "", _TYPE_MENU_INTRO, "", *step_menu.pick_lines(listed)]),
        _build_palette_label_disambiguation_block("Each line above starts with it."),
    ]
    whole = [line for tool in listed if tool.name in wanted for line in _render_tool_entry(tool)]
    if whole:
        blocks.append("\n".join([_TYPES_IN_FULL_HEADING, "", *whole]).rstrip())
    return "\n\n".join(block for block in blocks if block)


def _render_node_reference(tools: list[Any]) -> str:
    """Render the user-shaped ``## Flowfile node reference`` block.

    Pulled from each node-type tool's :attr:`ToolSpec.user_instructions`.
    Empty entries are dropped (caught at test time — every node type
    must populate them).
    """

    documented = [tool for tool in tools if tool.user_instructions]
    if not documented:
        return ""
    documented.sort(key=lambda tool: tool.name)
    lines: list[str] = [
        _NODE_REFERENCE_HEADER,
        "",
        (
            "Reference of every Flowfile node type and how the user creates "
            "and configures it in the canvas UI. When advising the user on "
            "how to accomplish a task, cite the actual palette labels and "
            "settings field names from this reference — never invent UI "
            "elements (no 'transform node', no 'aggregator', no "
            "'expression editor'; only what appears here exists)."
        ),
        "",
    ]
    for tool in documented:
        node_type = tool.name.removeprefix(_NODE_TYPE_TOOL_PREFIX)
        lines.append(f"### {node_type}")
        lines.append(tool.user_instructions.strip())
        lines.append("")
    return "\n".join(lines).rstrip()


_COMPACT_REFERENCE_SENTENCE_CAP = 160
_SENTENCE_END_RE = re.compile(r"(?<=[.!?])\s+(?=[A-Z(])")
_ABBREVIATIONS = ("e.g.", "i.e.", "vs.", "etc.")


def _first_sentence(text: str, cap: int = _COMPACT_REFERENCE_SENTENCE_CAP) -> str:
    """The first sentence of ``text`` (markdown emphasis stripped), capped."""
    flat = " ".join(text.split()).replace("**", "")
    first = ""
    for piece in _SENTENCE_END_RE.split(flat):
        first = f"{first} {piece}".strip()
        if not first.endswith(_ABBREVIATIONS):
            break
    if len(first) > cap:
        first = first[: cap - 1].rstrip() + "…"
    return first


def _render_compact_node_reference(tools: list[Any]) -> str:
    """One line per node type — the on-device form of the node reference.

    ``- <palette label> (<sidebar section>): <first sentence>`` using the
    palette label and sidebar section from the node store and the
    first sentence of the node's ``long_description`` (what the node
    does; the user-shaped ``user_instructions`` lead with the settings
    panel, which a one-liner can't carry). A ~10k-token reference
    becomes ~1.5k, which is what lets the whole local system prompt fit
    a 16k window with room for the flow and the conversation.
    """

    from flowfile_core.ai.tools.node_docs import palette_label_for, sidebar_section_for

    documented = [tool for tool in tools if tool.user_instructions]
    if not documented:
        return ""
    documented.sort(key=lambda tool: tool.name)
    lines: list[str] = [
        _NODE_REFERENCE_HEADER,
        "",
        (
            "Every Flowfile node as `palette label (sidebar section): what it "
            "does`. Cite these labels verbatim when telling the user what to "
            "drag or configure; nothing else exists in the UI."
        ),
        "",
    ]
    for tool in documented:
        node_type = tool.name.removeprefix(_NODE_TYPE_TOOL_PREFIX)
        label = palette_label_for(node_type)
        section = sidebar_section_for(node_type)
        summary = _first_sentence(tool.long_description or tool.user_instructions)
        where = f" ({section})" if section else ""
        lines.append(f"- {label}{where}: {summary}")
    return "\n".join(lines).rstrip()


_FLOW_REFERENCE_HEADER = "## The node types you are shown, in full"
FLOW_REFERENCE_NOTE = (
    "For each node type of the nodes you are shown: how the user creates and configures it in the canvas UI, with "
    "its settings field names, a worked example and common pitfalls. A node type that is only on the list above has "
    "its settings field names left out here."
)


def _render_flow_node_reference(tools: list[Any], node_types: Sequence[str]) -> str:
    """The node reference for a call that is about the nodes it sends and no other, such as explaining why one failed.

    First one line for every node type (:func:`_render_compact_node_reference`), so a reply can still name any step
    by its palette label. That part is the same for every flow, so it stays the start a provider reuses. Then the
    whole entry of each of ``node_types`` that has one, by name. An explanation leans on the settings of the nodes it
    is shown; the 52 whole entries were 84% of the system message of such a call.
    """
    listed = _render_compact_node_reference(tools)
    wanted = set(node_types)
    whole = sorted(
        (tool.name.removeprefix(_NODE_TYPE_TOOL_PREFIX), tool.user_instructions.strip())
        for tool in tools
        if tool.user_instructions and tool.name.removeprefix(_NODE_TYPE_TOOL_PREFIX) in wanted
    )
    if not listed or not whole:
        return listed
    lines = [listed, "", _FLOW_REFERENCE_HEADER, "", FLOW_REFERENCE_NOTE, ""]
    for node_type, instructions in whole:
        lines += [f"### {node_type}", instructions, ""]
    return "\n".join(lines).rstrip()


# Settings keys that are verbose AND render-redundant: the predicted output
# schema is already emitted separately as ``schema_columns`` and sample data
# under ``samples_mode``, so a node's full column/field list, inline raw data,
# and long code bodies add tokens without adding signal. Stripped only when
# ``compact_settings`` is on (small-window local model). Applied recursively so
# nested envelopes (e.g. ``received_file.fields``) are caught.
_VERBOSE_SETTINGS_KEYS: frozenset[str] = frozenset(
    {
        "fields",
        "columns",
        "raw_data",
        "data",
        "code",
        "polars_code",
        "sql_code",
        "function",
        "advanced_filter",
    }
)

_COMPACT_STR_CAP = 200


def _shrink_node_settings(value: Any) -> Any:
    """Recursively drop verbose/redundant keys and cap long strings.

    Keeps the structural/config knobs the model needs (file_type, how, mode,
    delimiter, aggregations, …) while removing the megabyte-scale column lists
    and code bodies that overflow a small context window. Pure — returns a new
    structure, never mutates the input.
    """
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if k in _VERBOSE_SETTINGS_KEYS:
                # Replace with a compact marker so the model knows the node has
                # columns/code without seeing all of it.
                if isinstance(v, list):
                    out[k] = f"<{len(v)} items omitted>"
                elif isinstance(v, str) and len(v) > _COMPACT_STR_CAP:
                    out[k] = v[: _COMPACT_STR_CAP - 3] + "..."
                else:
                    out[k] = v
                continue
            out[k] = _shrink_node_settings(v)
        return out
    if isinstance(value, list):
        return [_shrink_node_settings(v) for v in value]
    if isinstance(value, str) and len(value) > _COMPACT_STR_CAP:
        return value[: _COMPACT_STR_CAP - 3] + "..."
    return value


def render_user_message(
    snapshot: SubgraphSnapshot,
    *,
    user_text: str | None = None,
    compact_settings: bool = False,
    same_columns: bool = False,
) -> str:
    """Render the user prompt body from a :class:`SubgraphSnapshot`.

    The format is markdown-flavoured but stable enough for the prompt
    cache to hash. Pinned nodes are flagged inline; unknown schemas
    surface a clear marker so the model knows to refuse column refs.

    ``compact_settings`` strips verbose, render-redundant settings keys
    (column/field lists, inline data, code bodies) before serialising — used
    for small-context-window models (local) so a wide node doesn't blow the
    window. The predicted schema + samples are rendered separately, so no
    signal is lost.

    ``same_columns`` writes the schema of a node that passes its one input's
    columns on as ``same columns as node N`` (:func:`_same_columns`) in place
    of listing them again. The default lists the columns of every node; who
    asks for which is :func:`render_prompt_context`'s to say.
    """

    lines: list[str] = []

    if user_text is not None and user_text.strip():
        lines.append("## User request")
        lines.append(user_text.strip())
        lines.append("")

    lines.append("## Subgraph")
    if not snapshot.nodes:
        lines.append("(empty)")
        return "\n".join(lines)

    lines.append(f"Pinned: {sorted(str(n) for n in snapshot.pinned_node_ids)}")
    lines.append(f"Samples mode: {snapshot.samples_mode}")
    if any(_is_quoted(col) for node in snapshot.nodes for col in node.schema_columns or []):
        lines.append(QUOTED_NAMES_NOTE)
    repeated = _repeated_samples(snapshot)
    if repeated:
        lines.append(SAME_SAMPLE_NOTE)
    pointed = _same_columns(snapshot, repeated) if same_columns else {}
    if pointed:
        lines.append(SAME_COLUMNS_NOTE)
    lines.append("")

    known = {node.node_id for node in snapshot.nodes if _schema_known(node)}
    for node in snapshot.nodes:
        marker = " (pinned)" if node.is_pinned else ""
        lines.append(f"### {node.name} (id={node.node_id}, type={node.node_type}){marker}")
        if node.settings:
            rendered_settings = _shrink_node_settings(node.settings) if compact_settings else node.settings
            lines.append(f"settings: {_compact_json(rendered_settings)}")
        if not _schema_known(node):
            lines.append(_unknown_schema_line(node, snapshot.edges, known))
        elif node.node_id in pointed:
            lines += pointed[node.node_id]
        else:
            lines += _schema_lines(node, node.schema_columns, repeated)
        if node.run_error:
            lines += ["last run: failed with this error:", "```", node.run_error, "```"]
        lines.append("")

    if snapshot.edges:
        lines.append("## Edges (upstream → downstream)")
        for src, dst in snapshot.edges:
            lines.append(f"- {src} → {dst}")

    return "\n".join(lines).rstrip() + "\n"


# Internals


def _schema_lines(
    node: NodeSnapshot, columns: Sequence[ColumnSnapshot], repeated: set[tuple[int | str, str]]
) -> list[str]:
    """``schema:`` and one line for each of ``columns`` of ``node``, with its sample unless that only repeats."""
    lines = ["schema:"]
    for col in columns:
        line = f"  - {_shown_column_name(col)}: {col.data_type}"
        if not col.name_exact:
            line += f" {INEXACT_NAME_NOTE}"
        if col.nullable is False:
            line += " (not null)"
        lines.append(line)
        if col.sample and (node.node_id, col.name) not in repeated:
            lines.append(f"      sample: {col.sample}")
    return lines


def _passed_on(col: ColumnSnapshot, was: ColumnSnapshot | None) -> bool:
    """Whether ``col`` is the column ``was`` of the node above as a reader sees it: name, type and null marks match,
    and it has no sample values of its own to show."""
    if was is None or (col.data_type, col.name_exact, col.nullable) != (was.data_type, was.name_exact, was.nullable):
        return False
    return not col.sample or col.sample == was.sample


SAME_COLUMNS_NOTE = (
    '"schema: same columns as node N" stands for the columns listed under node N, with their types, in that order; '
    '"without:" names the ones this node does not have, and columns listed under that line come after them.'
)


def _cut_short(node: NodeSnapshot) -> bool:
    """Whether the budget left the last columns of ``node`` out of its list (``budget._truncate_columns``)."""
    return any(col.name == "__truncated__" for col in node.schema_columns or [])


def _same_columns(snapshot: SubgraphSnapshot, repeated: set[tuple[int | str, str]]) -> dict[int | str, list[str]]:
    """The schema lines of each node that is best described by the list of a node it gets its columns from.

    A filter, a sort or a unique step passes every column on, and a formula adds one: in a chain every node listed
    the same columns again, over four tenths of the snapshot of a 15-step flow. Such a node says ``same columns as
    node N``, then which of them it does not have, then its own columns in full. N always lists its columns in full,
    so a reader follows one pointer and never a chain of them.

    Only for a node with one input, both in the snapshot with known columns, whose columns are some of N's in N's
    order followed by its own, and only when that is shorter than its list. A column counts as N's when name, type
    and null marks match and it has no sample values of its own to show. A node that a node with unknown columns
    reads from keeps its list: that node's line says the columns are listed there (:func:`_unknown_schema_line`).
    A list the budget cut (:func:`_cut_short`) is pointed at only by one that reads the same: what a cut list leaves
    out is not known here, so no column can be said to be missing or added.
    None when all of it saves less than the line that explains it (:data:`SAME_COLUMNS_NOTE`) costs.
    """
    by_id = {node.node_id: node for node in snapshot.nodes}
    inputs: dict[int | str, list[int | str]] = {}
    for source, target in snapshot.edges:
        inputs.setdefault(target, []).append(source)
    read_by_unknown = {s for s, t in snapshot.edges if t in by_id and not _schema_known(by_id[t])}

    def above(node: NodeSnapshot) -> NodeSnapshot | None:
        sources = inputs.get(node.node_id, [])
        found = by_id.get(sources[0]) if len(sources) == 1 else None
        return found if found is not None and _schema_known(found) and _schema_known(node) else None

    def depth(node: NodeSnapshot) -> int:
        steps, seen = 0, {node.node_id}
        while (node := above(node)) is not None and node.node_id not in seen:
            seen.add(node.node_id)
            steps += 1
        return steps

    listed_at: dict[int | str, int | str] = {}
    pointed: dict[int | str, list[str]] = {}
    saved = 0
    for node in sorted(snapshot.nodes, key=depth):
        listed_at[node.node_id] = node.node_id
        source = above(node)
        if source is None or node.node_id in read_by_unknown:
            continue
        base = by_id[listed_at.get(source.node_id, source.node_id)]
        theirs = {col.name: col for col in base.schema_columns}
        place = {col.name: at for at, col in enumerate(base.schema_columns)}
        kept = [col for col in node.schema_columns if _passed_on(col, theirs.get(col.name))]
        own = node.schema_columns[len(kept) :]
        order = [place[col.name] for col in kept]
        if not kept or node.schema_columns[: len(kept)] != kept or order != sorted(order):
            continue
        if (_cut_short(base) or _cut_short(node)) and not len(kept) == len(node.schema_columns) == len(place):
            continue
        names = {col.name for col in kept}
        gone = [_shown_column_name(col) for col in base.schema_columns if col.name not in names]
        line = f"schema: same columns as node {base.node_id}"
        if gone:
            line += f", without: {', '.join(gone)}"
        lines = [line + ", then:" if own else line, *_schema_lines(node, own, repeated)[1:]]
        whole = _schema_lines(node, node.schema_columns, repeated)
        shorter = sum(map(len, whole)) + len(whole) - sum(map(len, lines)) - len(lines)
        if shorter > 0:
            pointed[node.node_id] = lines
            listed_at[node.node_id] = base.node_id
            saved += shorter
    return pointed if saved > len(SAME_COLUMNS_NOTE) + 1 else {}


SAME_SAMPLE_NOTE = (
    "A column listed without a sample has the same values as that column of the node it reads from, shown above."
)


def _repeated_samples(snapshot: SubgraphSnapshot) -> set[tuple[int | str, str]]:
    """The ``(node id, column)`` pairs whose sample only repeats what the node's one input shows for that column.

    A step passes most columns through untouched, so in a chain every node listed every column's values again:
    the same lines once per step, which is what the budget then cuts upstream nodes for. A column whose values a
    step changed (same name, other sample) keeps its sample, as does every column of a node with several inputs.
    """
    by_id = {node.node_id: node for node in snapshot.nodes}
    inputs: dict[int | str, list[int | str]] = {}
    for source, target in snapshot.edges:
        inputs.setdefault(target, []).append(source)
    repeated: set[tuple[int | str, str]] = set()
    for node in snapshot.nodes:
        sources = inputs.get(node.node_id, [])
        above = by_id.get(sources[0]) if len(sources) == 1 else None
        if above is None or not _schema_known(above) or not _schema_known(node):
            continue
        shown = {col.name: col.sample for col in above.schema_columns if col.sample}
        repeated.update(
            (node.node_id, col.name) for col in node.schema_columns if col.sample and shown.get(col.name) == col.sample
        )
    return repeated


def _schema_known(node: NodeSnapshot) -> bool:
    return node.schema_status != "unknown" and node.schema_columns is not None


def _unknown_schema_line(node: NodeSnapshot, edges: list[tuple[int | str, int | str]], known: set[int | str]) -> str:
    """The ``schema: unknown`` line of a node, saying whose schema is missing.

    A node that makes its own columns (Polars code, a script) has none until
    it runs, also when every input's schema is listed. Saying "upstream" for
    that node sent models to ask for an upstream run that changes nothing, so
    the line names the inputs whose columns are known. Any other case keeps
    the upstream wording.
    """
    inputs = [source for source, target in edges if target == node.node_id]
    if inputs and all(source in known for source in inputs):
        which = "node " + str(inputs[0]) if len(inputs) == 1 else "nodes " + ", ".join(str(i) for i in inputs)
        return (
            "schema: unknown — this node's own output columns are known once it runs. "
            f"Its input columns are known: they are listed under {which} above."
        )
    return "schema: unknown — upstream node has no predicted schema"


def _coerce_to_list(node_ids: list[int | str] | int | str) -> list[int | str]:
    if isinstance(node_ids, list):
        return list(node_ids)
    return [node_ids]


def _coerce_mentions(
    mentions: list[Mention] | str | None,
) -> tuple[list[Mention], str | None]:
    if mentions is None:
        return [], None
    if isinstance(mentions, str):
        return parse_mentions(mentions), mentions
    return list(mentions), None


def _attach_samples(
    snapshot: SubgraphSnapshot,
    graph: FlowGraph,
    *,
    samples_mode: SamplesMode,
    sample_rows: int,
    user_id: int | None = None,
) -> SubgraphSnapshot:
    """Attach cached sample rows to each snapshot node, scrubbed for PII.

    Reads from :func:`_safe_get_sample_data`, which calls
    :meth:`FlowNode.get_table_example` (the same surface as
    ``GET /node/data``). For an unrun plain Read from Catalog step (when
    ``user_id`` is provided), falls back to cached, time-bounded table preview
    rows (:func:`flowfile_core.ai.context.catalog_samples.catalog_reader_rows`)
    under the same permission and confidentiality checks. No node is ever
    executed by this path — any other unrun node yields no samples.
    """

    if samples_mode == "off" or sample_rows <= 0 or not send_data_allowed():
        return snapshot

    from flowfile_core.ai.context.catalog_samples import catalog_reader_rows

    safety_config = FlowSafetyConfig(sample_mode=samples_mode, sample_row_count=sample_rows)
    enriched: list[NodeSnapshot] = []
    for node_snapshot in snapshot.nodes:
        node = graph.get_node(node_snapshot.node_id)
        if node is None or node_snapshot.schema_columns is None:
            enriched.append(node_snapshot)
            continue
        raw_rows = _safe_get_sample_data(node, sample_rows)
        if not raw_rows and user_id is not None:
            raw_rows = catalog_reader_rows(node, user_id, sample_rows)
        if not raw_rows:
            enriched.append(node_snapshot)
            continue
        scrubbed_rows = prepare_samples(raw_rows, safety_config)
        if not scrubbed_rows:
            enriched.append(node_snapshot)
            continue
        new_cols = _attach_samples_to_columns(node_snapshot.schema_columns, scrubbed_rows)
        enriched.append(node_snapshot.model_copy(update={"schema_columns": new_cols}))
    return snapshot.model_copy(update={"nodes": enriched})


def _attach_run_errors(
    snapshot: SubgraphSnapshot,
    graph: FlowGraph,
    *,
    send_values: bool,
    kept_columns: frozenset[str] | set[str],
) -> SubgraphSnapshot:
    """Each node of the snapshot with the error it last failed with, under the data rule.

    The error is the node's own (``results.errors``), which a change to its
    settings or its inputs clears, so a failure the person has since fixed is
    never shown. Its text can quote cells: it goes whole only when values may
    go, on this request and on this server, and no column is kept back, else
    as its exception class alone; either way cut to ``RUN_ERROR_CHARS``.
    """
    from flowfile_core.ai import data_rule

    values = send_values and send_data_allowed()
    nodes: list[NodeSnapshot] = []
    for node_snapshot in snapshot.nodes:
        node = graph.get_node(node_snapshot.node_id)
        error = getattr(getattr(node, "results", None), "errors", None)
        error = error.strip() if isinstance(error, str) else ""
        if not error:
            nodes.append(node_snapshot)
            continue
        shown = data_rule.error_for_model(error, values, kept_columns)
        update = {
            "run_error": data_rule.without_names(shown, kept_columns)[:RUN_ERROR_CHARS],
            "run_error_whole": shown == error,
        }
        nodes.append(node_snapshot.model_copy(update=update))
    return snapshot.model_copy(update={"nodes": nodes})


def _apply_data_rule(
    snapshot: SubgraphSnapshot,
    graph: FlowGraph,
    *,
    send_values: bool,
    kept_columns: frozenset[str] | set[str],
) -> SubgraphSnapshot:
    """The snapshot as :mod:`flowfile_core.ai.data_rule` lets it go: settings without data when values may not be
    sent or a column is kept back (a filter value on it is one of its values), and the kept-back columns out of every
    node's schema and settings. No settings go while a kept table's columns are not known."""
    if send_values and not kept_columns:
        return snapshot
    from flowfile_core.ai import data_rule

    hidden = set(kept_columns) | {_sanitize_column_name(name) for name in kept_columns}
    nodes: list[NodeSnapshot] = []
    for node_snapshot in snapshot.nodes:
        settings = node_snapshot.settings
        if data_rule.columns_not_known(kept_columns):
            settings = {}
        elif not send_values or kept_columns:
            node = graph.get_node(node_snapshot.node_id)
            settings = data_rule.settings_without_values(node.setting_input) if node is not None else {}
        update: dict[str, Any] = {"settings": data_rule.without_names(settings, kept_columns)}
        if kept_columns and node_snapshot.schema_columns is not None:
            update["schema_columns"] = [c for c in node_snapshot.schema_columns if c.name not in hidden]
        nodes.append(node_snapshot.model_copy(update=update))
    return snapshot.model_copy(update={"nodes": nodes})


def _settings_to_dict(setting_input: Any) -> dict[str, Any]:
    if setting_input is None:
        return {}
    dump = getattr(setting_input, "model_dump", None)
    if callable(dump):
        try:
            return dump(mode="json", exclude_none=True)
        except TypeError:
            return dump()
    if hasattr(setting_input, "__dict__"):
        return {k: v for k, v in vars(setting_input).items() if not k.startswith("_")}
    return {}


def _safe_get_predicted_schema(node: FlowNode) -> list[FlowfileColumn] | None:
    """Read predicted schema without forcing recomputation.

    Prefers the cached :attr:`NodeSchemaInformation.predicted_schema`
    attribute so the cache-only tier stays cheap. The optional tier-1
    step lives in :func:`_resolve_predicted_schema_if_predictable` and
    is gated by the ``resolve_schemas`` kwarg in
    :func:`snapshot_node`.
    """

    node_schema = getattr(node, "node_schema", None)
    if node_schema is None:
        return None
    cached = getattr(node_schema, "predicted_schema", None)
    return cached or None


def _resolve_predicted_schema_if_predictable(node: FlowNode) -> list[FlowfileColumn] | None:
    """Apply tier-1 schema resolution for predictable upstreams.

    Mirrors the pattern in
    :func:`flowfile_core.ai.tools.predictor._resolve_upstream_schemas`.
    For ``static`` / ``source`` / ``passthrough`` node types — i.e.
    anything for which
    :func:`flowfile_core.ai.tools.classification.is_predictable_via_mirror`
    returns ``True`` — we call
    :meth:`FlowNode.get_predicted_schema(force=True)`, which fires the
    registered ``schema_callback`` (or the ``_predicted_data_getter``
    fallback) without invoking ``LazyFrame.collect``.

    Dynamic node types (``polars_code`` / ``python_script`` /
    ``sql_query`` / ``pivot`` / etc.) need kernel dry-run, which stays
    out of this surface; this helper returns ``None`` for them so the
    snapshot keeps ``schema_status="unknown"``.

    Any exception falls back to ``None`` so a malformed flow can't
    crash the prompt build.
    """

    if not is_predictable_via_mirror(node.node_type):
        return None
    try:
        forced = node.get_predicted_schema(force=True)
    except Exception:
        return None
    if not forced:
        return None
    # Be explicit about the in-place mutation so same-session repeat
    # reads (next render_prompt_context call) hit the cache via
    # _safe_get_predicted_schema.
    node.node_schema.predicted_schema = list(forced)
    return list(forced)


def _safe_get_sample_data(node: FlowNode, n: int) -> list[dict[str, Any]] | None:
    """Pull cached sample rows from a node's existing data-preview endpoint.

    Reads the same surface the frontend's data-preview tab uses
    (:meth:`FlowNode.get_table_example` with ``include_data=True``, wired to
    ``GET /node/data``). That returns rows from
    :attr:`NodeResults.example_data_generator` — cached PyArrow / parquet
    populated during a real node run, zero compute on read.

    Returns ``None`` when the node has not been run with its current
    setup (``has_run_with_current_setup=False``) or when the cached
    sample is empty. The chat preamble must never trigger node
    execution — calling ``node._predicted_data_getter()`` runs the
    node's ``_function`` on materialized upstream data and can hang on
    any node whose ``_function`` calls ``.collect()`` (e.g.
    ``random_split``) or trains a model (``train_model``). The
    contract is "cached only".

    Cached means in this process's memory. ``None`` too for a node whose
    rows the preview endpoint would read from the compute backend or
    collect: a sink (it previews its input, which is in the context
    itself), a node with named outputs, and a node whose sample has not
    been read yet (``is_loaded`` on its generator). A prompt is built on
    every chat and agent request, so it may not wait on a worker.
    """

    getter = getattr(node, "get_table_example", None)
    has_run = bool(getattr(getattr(node, "node_stats", None), "has_run_with_current_setup", False))
    if not callable(getter) or not has_run or not _sample_in_memory(node):
        return None
    try:
        example = getter(True)
    except Exception:
        logger.exception("sample-fetch error node=%s", getattr(node, "node_id", "?"))
        return None
    if example is None:
        return None
    rows = getattr(example, "data", None)
    if not rows:
        return None
    return list(rows)[:n] if n > 0 else []


RUN_ERROR_CHARS = 1500
# Rows of cached sample data a flow's context shows per node when values may go.
CONTEXT_SAMPLE_ROWS = 3


def _sample_in_memory(node: FlowNode) -> bool:
    """Whether the node's preview rows can be read without the compute backend and without a collect."""
    if getattr(getattr(node, "node_template", None), "node_group", None) == "output":
        return False
    if getattr(node, "_named_outputs", None):
        return False
    generator = getattr(getattr(node, "results", None), "example_data_generator", None)
    if generator is None:
        return False
    loaded = getattr(generator, "is_loaded", None)
    return loaded() if callable(loaded) else True


_COLUMN_NAME_MAX_LEN = 128
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]")
# A name written bare in the prompt: word characters, ``-`` and ``.``, single spaces between them.
_PLAIN_COLUMN_NAME_RE = re.compile(r"[\w\-.]+(?: [\w\-.]+)*")
QUOTED_NAMES_NOTE = 'Column names in "double quotes" are exact: write the text inside the quotes, without the quotes.'
INEXACT_NAME_NOTE = "(name not shown exactly: do not reference this column by name)"


def _sanitize_column_name(raw: str) -> str:
    """The column name as the prompt carries it.

    A name is kept character for character, punctuation included
    (``Sale (Dollars)``, ``Invoice/Item Number``): the model writes names back
    into settings and code, so any substitution makes it reference a column
    that does not exist. Only what cannot sit on one prompt line is taken out:
    control characters and line separators are removed and the name is cut at
    128 characters. A name changed that way is prefixed with ``~`` and is no
    longer the column's name (:attr:`ColumnSnapshot.name_exact`).

    The name is untrusted text; :func:`_shown_column_name` writes one holding
    anything but plain characters as a JSON string, so its ends are
    unambiguous on the line.
    """
    cleaned = _CONTROL_CHAR_RE.sub("", raw)[:_COLUMN_NAME_MAX_LEN]
    if cleaned != raw:
        logger.info(
            "sanitized column name for LLM context",
            extra={"original_length": len(raw), "sanitized": cleaned},
        )
        return f"~{cleaned}"
    return cleaned


def _is_quoted(column: ColumnSnapshot) -> bool:
    return column.name_exact and _PLAIN_COLUMN_NAME_RE.fullmatch(column.name) is None


def _shown_column_name(column: ColumnSnapshot) -> str:
    """A column's name on its schema line: bare when plain, else a JSON string holding the exact name."""
    return json.dumps(column.name, ensure_ascii=False) if _is_quoted(column) else column.name


def _column_snapshot(column: FlowfileColumn) -> ColumnSnapshot:
    nullable = None
    empty = getattr(column, "number_of_empty_values", None)
    if isinstance(empty, int) and empty == 0:
        nullable = False
    raw_name = getattr(column, "column_name", "?")
    name = _sanitize_column_name(raw_name)
    return ColumnSnapshot(
        name=name,
        data_type=getattr(column, "data_type", "Unknown"),
        nullable=nullable,
        name_exact=name == raw_name,
    )


def _attach_samples_to_columns(columns: list[ColumnSnapshot], rows: list[dict[str, Any]]) -> list[ColumnSnapshot]:
    """Each column with its values from ``rows``, whose keys are the columns' real names."""
    shown = [{_sanitize_column_name(str(key)): value for key, value in row.items()} for row in rows]
    out: list[ColumnSnapshot] = []
    for col in columns:
        values = [_stringify(row.get(col.name)) for row in shown if col.name in row]
        out.append(col.model_copy(update={"sample": values or None}))
    return out


def _stringify(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    if len(text) > 64:
        text = text[:61] + "..."
    return text


def _compact_json(value: Any) -> str:
    import json

    try:
        return json.dumps(value, default=str, separators=(",", ":"), sort_keys=True)
    except (TypeError, ValueError):
        return repr(value)


@functools.cache
def _load_prompt(name: str, node_type: str | None = None, stage: str | None = None) -> str:
    """The prompt file ``name`` without its comments, with the parts marked for a step kept for ``node_type`` and the
    parts marked as not for a stage left out at ``stage`` (:func:`_for_call`)."""
    path = _PROMPTS_DIR / f"{name}.md"
    if not path.is_file():
        return ""
    text = _for_call(path.read_text(encoding="utf-8"), node_type, stage)
    return _strip_html_comments(text).strip()


_MARKED = r"(?:for|not at): [a-z0-9_, ]+"
_PART = re.compile(rf"<!-- (for|not at): ([a-z0-9_, ]+) -->\n(.*?)(?=<!-- (?:{_MARKED}|end) -->)", re.DOTALL)


def _for_call(text: str, node_type: str | None, stage: str | None = None) -> str:
    """``text`` without the parts that are for another call. A part starts at a marked line and runs to the next
    marked line or ``<!-- end -->``. ``<!-- for: group_by, pivot -->`` keeps it for those steps only;
    ``<!-- not at: pick_upstream, fill_settings -->`` leaves it out at those stages. With no step or no stage
    known the part stays, since it may apply."""

    def kept(match: re.Match[str]) -> str:
        named = {name.strip() for name in match[2].split(",")}
        if match[1] == "for":
            return match[3] if node_type is None or node_type in named else ""
        return match[3] if stage is None or stage not in named else ""

    return _PART.sub(kept, text).replace("<!-- end -->\n", "")


def _strip_html_comments(text: str) -> str:
    out = []
    i = 0
    while i < len(text):
        start = text.find(_HTML_COMMENT_OPEN, i)
        if start == -1:
            out.append(text[i:])
            break
        out.append(text[i:start])
        end = text.find(_HTML_COMMENT_CLOSE, start + len(_HTML_COMMENT_OPEN))
        if end == -1:
            break
        i = end + len(_HTML_COMMENT_CLOSE)
    return "".join(out)


__all__ = [
    "ColumnSnapshot",
    "NodeSnapshot",
    "PromptContext",
    "SamplesMode",
    "SubgraphSnapshot",
    "SURFACE_TO_LEVEL",
    "SurfaceLiteral",
    "PromptLevel",
    "Mention",
    "ResolvedMention",
    "BudgetReport",
    "assemble_system_prompt",
    "extract_subgraph",
    "parse_mentions",
    "render_prompt_context",
    "render_user_message",
    "resolve_mentions",
    "snapshot_node",
]
