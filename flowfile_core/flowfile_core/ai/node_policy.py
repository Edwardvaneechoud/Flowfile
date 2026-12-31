"""The one node policy: what the AI may do to a node, by node type, operation and surface.

Every AI path reads it: the executor's add, update and delete handlers (so ``/ai/diff/stage``, the planner, Cmd+K and
Simple build's one-shot mode), the agent tool catalogs, Simple build's filters, the planner's Live dispatch, Live
observation, and the re-check when a person accepts a diff.

A node type maps to a class; a class has one decision per operation and surface. A type with no class (a custom node
that is not installed, an internal type) is refused. An installed custom node is classed per call: a writer when its
class declares an output node, else code. A Write to Catalog step that can only make a table that is not there yet
(:func:`makes_a_new_table`; :mod:`flowfile_core.ai.context.catalog_targets` checks its schema and name) is staged for a
person like a code node, and is no AI's to change or delete once it is on the canvas; any other catalog write is a
writer. Writers and ``promise`` are refused on every surface, and so is adding a
``python_script`` node. Code nodes (``polars_code``, ``sql_query``, ``python_script``), ``run_flow``, ``train_model``
and custom nodes that do not write are staged for a person to apply; Live never applies one but puts it into the change
the session ends with, and keys refuse them. Simple build places none of them (:func:`refused_by_simple_build`); its
code mode places no reader of a stored resource either (:func:`refused_by_code_build`), and a pasted query or script
may place a Polars Code or SQL Query node (:func:`refused_by_paste`). The canvas agent's one-call path reads code
mode's rule, except that it keeps a Read from Catalog step of the canvas as it stands
(:func:`refused_by_one_call`) and adds a plain one for a table its message offered (:func:`one_call_adds_catalog_read`).
The table such an added step reads passes :func:`catalog_read_check`. The executor refuses no Read from Catalog step
for its table; one added by id alone gets its table's names (:func:`named_catalog_read`). A ``read`` whose path has a
scheme (``https://``, ``s3://``, ...) or starts with two slashes or backslashes (a network share) is a URL reader;
otherwise it reads a local file, which Live applies at once only when its path is read on the canvas already or is in
the person's words for the run.

Decisions: ``propose`` (staged; one click), ``person`` (staged; a person applies it), ``apply`` (Live applies it at
once) and ``refuse``. In Live, ``propose`` and ``person`` put the step into the change the session ends with.

Nothing reads the ``key`` column yet (no caller passes that surface), and no caller tells ``propose`` from
``person``: the staged surfaces only ask whether a step is refused, Live whether it applies. Both wait for the keys.
A type with no row is refused, and a test checks that every registered node type has one (:func:`missing_rows`).
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable
from pathlib import PurePath
from typing import Any, Literal
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

Surface = Literal["staged", "live", "key"]
Operation = Literal["add", "update", "delete"]
Decision = Literal["propose", "person", "apply", "refuse"]

_GRAPH_PREFIX = "flowfile.graph."
_ADD = "add_"

_CLASS_OF_TYPE: dict[str, str] = {
    **dict.fromkeys(
        (
            "filter", "formula", "multi_field_formula", "dynamic_rename", "data_cleansing", "select", "sort",
            "record_id", "sample", "random_split", "unique", "group_by", "window_functions", "pivot", "unpivot",
            "text_to_rows", "graph_solver", "explode_hierarchy", "join", "cross_join", "fuzzy_match", "record_count",
            "explore_data", "union", "gate", "wait_for", "evaluate_model", "flow_output", "api_response",
            "geo_create_points", "geo_buffer", "geo_spatial_info", "geo_distance", "geo_spatial_match",
            "geo_find_nearest", "geo_generalize", "geo_spatial_process", "geo_build_shapes", "geo_make_grid",
        ),
        "transform",
    ),
    **dict.fromkeys(("manual_input", "flow_input"), "inline_data"),
    "read": "local_file",
    **dict.fromkeys(("catalog_reader", "apply_model"), "catalog_read"),
    **dict.fromkeys(
        (
            "list_files", "database_reader", "cloud_storage_reader", "kafka_source", "google_analytics_reader",
            "rest_api_reader", "external_source",
        ),
        "source",
    ),
    **dict.fromkeys(("output", "database_writer", "cloud_storage_writer"), "writer"),
    "catalog_writer": "new_table",
    **dict.fromkeys(("polars_code", "sql_query", "user_defined"), "code"),
    "python_script": "script",
    "run_flow": "runs_flow",
    "train_model": "trains_model",
    "promise": "never",
}  # fmt: skip


def _row(*, add: tuple, update: tuple, delete: tuple) -> dict[str, dict[str, Decision]]:
    surfaces = ("staged", "live", "key")
    ops = (("add", add), ("update", update), ("delete", delete))
    return {op: dict(zip(surfaces, values, strict=True)) for op, values in ops}


_REFUSED = ("refuse", "refuse", "refuse")
_STAGED_EVERYWHERE = ("propose", "propose", "propose")
_STAGED_CODE = ("person", "person", "refuse")

# Each operation lists its decision on the surfaces (staged, live, key).
_TABLE: dict[str, dict[str, dict[str, Decision]]] = {
    "transform": _row(
        add=("propose", "apply", "propose"), update=("propose", "apply", "propose"), delete=_STAGED_EVERYWHERE
    ),
    "inline_data": _row(
        add=("propose", "apply", "propose"), update=("propose", "apply", "propose"), delete=_STAGED_EVERYWHERE
    ),
    "local_file": _row(
        add=("propose", "apply", "propose"), update=("person", "propose", "propose"), delete=_STAGED_EVERYWHERE
    ),
    "catalog_read": _row(add=_STAGED_EVERYWHERE, update=("person", "propose", "propose"), delete=_STAGED_EVERYWHERE),
    "source": _row(
        add=("person", "propose", "propose"), update=("person", "propose", "propose"), delete=_STAGED_EVERYWHERE
    ),
    "writer": _row(add=_REFUSED, update=_REFUSED, delete=_REFUSED),
    "new_table": _row(add=_STAGED_CODE, update=_REFUSED, delete=_REFUSED),
    "code": _row(add=_STAGED_CODE, update=_STAGED_CODE, delete=_STAGED_CODE),
    "script": _row(add=_REFUSED, update=_STAGED_CODE, delete=_STAGED_CODE),
    "runs_flow": _row(add=_STAGED_CODE, update=_STAGED_CODE, delete=_STAGED_CODE),
    "trains_model": _row(add=_STAGED_CODE, update=_STAGED_CODE, delete=_STAGED_CODE),
    "never": _row(add=_REFUSED, update=_REFUSED, delete=_REFUSED),
}

_SAFE_CLASSES = frozenset({"transform", "inline_data", "local_file", "catalog_read", "source"})
_RUNS_CODE = frozenset({"code", "script", "runs_flow", "trains_model"})
_OUTPUTS_OTHERS_READ = frozenset({"flow_output", "api_response"})
_STORED_CLASSES = frozenset({"source", "catalog_read"})
_NETWORK_SHARE = re.compile(r"[\\/]{2}")

REFUSED_TYPES: frozenset[str] = frozenset(
    node_type for node_type, cls in _CLASS_OF_TYPE.items() if _TABLE[cls]["add"]["staged"] == "refuse"
)
"""Node types no AI surface adds."""

WRITER_TYPES: frozenset[str] = frozenset(t for t, cls in _CLASS_OF_TYPE.items() if cls == "writer")

PASTED_CODE_TYPES: frozenset[str] = frozenset(
    t for t, cls in _CLASS_OF_TYPE.items() if cls == "code" and t != "user_defined"
)
"""The code nodes a pasted query or script may place (:func:`refused_by_paste`)."""


def missing_rows() -> list[str]:
    """Node types of the settings registry the table does not class (empty when every type has a row)."""
    from flowfile_core.schemas.schemas import NODE_TYPE_TO_SETTINGS_CLASS

    return sorted(set(NODE_TYPE_TO_SETTINGS_CLASS) - set(_CLASS_OF_TYPE))


def _field(settings: Any, name: str) -> Any:
    if isinstance(settings, dict):
        return settings.get(name)
    return getattr(settings, name, None)


def _read_paths(settings: Any) -> list[str]:
    received = _field(settings, "received_file")
    if received is None:
        return []
    paths = (_field(received, "path"), _field(received, "abs_file_path"))
    return [path for path in paths if isinstance(path, str) and path]


def _reads_a_url(settings: Any) -> bool:
    """Whether a ``read`` reaches beyond this machine's disk: no path, a scheme, or a network share (``\\\\host``)."""
    paths = _read_paths(settings)
    return not paths or any(len(urlsplit(path).scheme) > 1 or _NETWORK_SHARE.match(path) for path in paths)


def makes_a_new_table(settings: Any) -> bool:
    """Whether a Write to Catalog step can only make a table that is not there yet: write mode ``error`` in this
    machine's catalog, with nothing that belongs to another way of writing. True for a step with no settings yet."""
    written = _field(settings, "catalog_write_settings") if settings else None
    if not written:
        return True
    return (
        _field(written, "write_mode") == "error"
        and _field(written, "source") in (None, "local")
        and not _field(written, "merge_keys")
        and not _field(written, "scd2")
        and not _field(written, "track_changes")
    )


def _custom_node_class(node_type: str) -> str | None:
    """An installed custom node is a writer when its class declares an output node, else code."""
    from flowfile_core.configs.node_store import CUSTOM_NODE_STORE, node_dict

    template = node_dict.get(node_type)
    if template is None or not template.custom_node or node_type not in CUSTOM_NODE_STORE:
        return None
    return "writer" if template.writes else "code"


def node_class(node_type: str, settings: Any = None) -> str | None:
    """The policy class of a node, or ``None`` when the table has no row for it (refused)."""
    cls = _CLASS_OF_TYPE.get(node_type)
    if cls is None:
        return _custom_node_class(node_type)
    if cls == "local_file" and _reads_a_url(settings):
        return "source"
    if cls == "new_table" and not makes_a_new_table(settings):
        return "writer"
    if _field(settings, "is_user_defined") is True:
        return None
    return cls


def decide(node_type: str, operation: Operation, surface: Surface, settings: Any = None) -> Decision:
    """The decision for one operation on one node type on one surface; ``settings`` decide a ``read``'s row."""
    cls = node_class(node_type, settings)
    if cls is None:
        return "refuse"
    return _TABLE[cls][operation][surface]


def refused(node_type: str, operation: Operation, settings: Any = None) -> bool:
    """Whether every surface refuses this operation (the staged surface refuses nothing the others allow)."""
    return decide(node_type, operation, "staged", settings) == "refuse"


def refused_by_simple_build(node_type: str, settings: Any = None) -> bool:
    """Whether Simple build drops a node: what the policy refuses, and every node that runs code or other work (code
    nodes, ``run_flow``, ``train_model``, custom nodes) or writes a new catalog table, which only the staged planner,
    Cmd+K and ``/ai/diff/stage`` propose."""
    return refused(node_type, "add", settings) or node_class(node_type, settings) in (*_RUNS_CODE, "new_table")


def reads_stored_resource(node_type: str) -> bool:
    """Whether a node type reads a stored connection, a catalog table or model, or a folder listing; decided by the
    type alone, so a ``read`` of a URL is not one."""
    return _CLASS_OF_TYPE.get(node_type) in _STORED_CLASSES


def refused_by_code_build(node_type: str, settings: Any = None) -> bool:
    """Whether Simple build's code mode drops a node its clean run produced: what Simple build drops, and every reader
    of a stored resource, which code mode's dialect does not offer."""
    return reads_stored_resource(node_type) or refused_by_simple_build(node_type, settings)


def refused_by_one_call(node_type: str, settings: Any = None) -> bool:
    """Whether the canvas agent's one-call path leaves a canvas holding this node to the stages: what code mode drops,
    except a Read from Catalog step of this install, whose table the clean run reads only as the person may
    (``_resolve_catalog_table_info``'s ``authorized``). The path itself checks what the reader's tables keep from AI
    and keeps the step as it stands."""
    local = _field(settings, "source") in (None, "local")
    if node_type == "catalog_reader" and local:
        return refused_by_simple_build(node_type, settings)
    return refused_by_code_build(node_type, settings)


_READ_PINS = ("catalog_table_id", "catalog_namespace_id", "catalog_table_name", "catalog_full_table_name")


def _catalog_row(db: Any, catalog: Any, settings: Any) -> Any:
    """The catalog row a reader's settings name, as a run resolves them: by id, else by name; ``None`` when none."""
    from flowfile_core.database.models import CatalogTable

    if settings.catalog_table_id is not None:
        return db.get(CatalogTable, int(settings.catalog_table_id))
    reference = settings.catalog_full_table_name or settings.catalog_table_name
    if not reference:
        return None
    try:
        return catalog.resolve_table(reference, default_namespace_id=settings.catalog_namespace_id)
    except Exception:  # noqa: BLE001
        return None


def catalog_table_name(settings: Any, user_id: int | None) -> str | None:
    """The full name of the local catalog table a reader's ``settings`` name by id or by name, for the record alone;
    ``None`` when there is none, ``user_id`` may not use it or the catalog cannot be read. A step whose table keeps a
    column from AI holds only the id (:func:`catalog_read_check` pins no such table)."""
    from flowfile_core.auth import sharing
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.catalog.validators import format_full_name
    from flowfile_core.database.connection import get_db_context

    if settings.source != "local":
        return None
    try:
        with get_db_context() as db:
            catalog = CatalogService(SQLAlchemyCatalogRepository(db))
            row = _catalog_row(db, catalog, settings)
            if row is None or not sharing.user_id_can_use(db, user_id, "catalog_table", row.id):
                return None
            return format_full_name(catalog.resolve_namespace_full_name(row.namespace_id), row.name)
    except Exception:  # noqa: BLE001
        logger.warning("node policy: a catalog table could not be named", exc_info=True)
        return None


def catalog_read_check(settings: Any, user_id: int | None, *, virtual: bool = False) -> Any | None:
    """``settings`` (a ``NodeCatalogReader``) pinned to its table, when it reads one table of this catalog plainly
    (source local, no SQL) that ``user_id`` may use and of which the semantic model keeps nothing from AI
    (``read_withheld``, which fails closed); else ``None``, also when the catalog cannot be read.

    By default only physical tables pass (so prompt-time preview readers never touch virtual tables); pass
    ``virtual=True`` when staging or naming a Read from Catalog node for a flow, which checks a virtual table's
    upstream sources and kept-back column names via :func:`~flowfile_core.ai.data_rule.virtual_tables_withheld`.

    The table resolves as a run resolves it, by id, else by name under the namespace. Pinned means its id, namespace,
    name and full name are written in. The one-call path asks it before it adds a Read from Catalog step, which that
    path could not add at all before; no other surface is refused by it."""
    from flowfile_core.ai import data_rule
    from flowfile_core.auth import sharing
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.catalog.constants import KEPT_ELSEWHERE_FORMAT
    from flowfile_core.catalog.validators import format_full_name
    from flowfile_core.database.connection import get_db_context

    if settings.source != "local" or settings.sql_query or _field(settings, "is_user_defined") is True:
        return None
    allowed_types = ("physical", "virtual") if virtual else ("physical",)
    try:
        with get_db_context() as db:
            catalog = CatalogService(SQLAlchemyCatalogRepository(db))
            row = _catalog_row(db, catalog, settings)
            if row is None or not sharing.user_id_can_use(db, user_id, "catalog_table", row.id):
                return None
            if row.table_type not in allowed_types or row.storage_format == KEPT_ELSEWHERE_FORMAT:
                return None
            if row.table_type == "virtual":
                if data_rule.virtual_tables_withheld(db, [row.id]):
                    return None
            elif data_rule.withheld_for(db, [row.id]):
                return None
            full_name = format_full_name(catalog.resolve_namespace_full_name(row.namespace_id), row.name)
            pins = dict(zip(_READ_PINS, (row.id, row.namespace_id, row.name, full_name), strict=True))
    except Exception:  # noqa: BLE001
        logger.warning("node policy: a catalog read could not be checked", exc_info=True)
        return None
    return settings.model_copy(update=pins)


def named_catalog_read(settings: Any, user_id: int | None) -> Any:
    """``settings`` (a ``NodeCatalogReader``) with the id, namespace, name and full name of its table filled in where
    they are missing, when :func:`catalog_read_check` can name the table (physical or virtual); else ``settings`` as
    given.

    It refuses nothing and overwrites nothing: the executor's add handler calls it so a step an AI adds by the table's
    id alone names its table as a step a person adds does."""
    pinned = catalog_read_check(settings, user_id, virtual=True)
    if pinned is None:
        return settings
    missing = {name: getattr(pinned, name) for name in _READ_PINS if getattr(settings, name) is None}
    return settings.model_copy(update=missing) if missing else settings


def one_call_adds_catalog_read(settings: Any) -> bool:
    """Whether the one-call path may add this Read from Catalog step: a plain read of the table as it is now: source
    local, no SQL, no version, history view or change feed, not user defined. Which table it reads, and whether the
    person may use it, is :func:`catalog_read_check`'s to judge."""
    unset = ("delta_version", "scd2_view", "scd2_as_of", "cdc_consumer_name", "cdc_from_version")
    return (
        _field(settings, "source") in (None, "local")
        and not _field(settings, "sql_query")
        and _field(settings, "is_user_defined") is not True
        and _field(settings, "cdc_mode") in (None, "off")
        and not _field(settings, "cdc_from_timestamp")
        and all(_field(settings, name) is None for name in unset)
    )


def refused_by_paste(node_type: str, settings: Any = None) -> bool:
    """Whether a pasted query or script drops a node: what code mode drops, except a Polars Code or SQL Query node,
    which paste checks itself before it stages one."""
    if node_type in PASTED_CODE_TYPES and node_class(node_type, settings) == "code":
        return False
    return refused_by_code_build(node_type, settings)


def refusal_detail(node_type: str, operation: Operation) -> str:
    """What the model and the user are told when the policy refuses an operation."""
    verb = {"add": "add", "update": "change", "delete": "delete"}[operation]
    return (
        f"The assistant does not {verb} this {node_type!r} node. Writers, custom output nodes among them, are added, "
        "changed and deleted by the user, and so is a new python_script node. Describe the step for the user "
        "instead, or use a transformation or polars_code node."
    )


def _node(flow: Any, node_id: Any) -> Any:
    try:
        return flow.get_node(int(node_id))
    except (TypeError, ValueError):
        return None


def _is_live(flow: Any, node_id: Any) -> bool:
    return node_id is not None and _node(flow, node_id) is not None


def _person_level(node: Any) -> bool:
    node_type = getattr(node, "node_type", "") or ""
    if node_type in _OUTPUTS_OTHERS_READ:
        return True
    return node_class(node_type, getattr(node, "setting_input", None)) not in _SAFE_CLASSES


def _walk(start: Any, step: str) -> Iterable[Any]:
    seen: set[int] = set()
    pending = [start]
    while pending:
        node = pending.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        yield node
        nxt = getattr(node, step, None) or []
        pending.extend(nxt)


def _feeds_an_output(node: Any) -> bool:
    return any(_person_level(n) for n in _walk(node, "leads_to_nodes"))


def _named_in(path: str, words: str) -> bool:
    return re.search(rf"(?<![\w./\\~-]){re.escape(path)}(?![\w/\\-]|\.\w)", words) is not None


def _read_known(flow: Any, settings: Any, words: str | None) -> bool:
    """Whether every path a local ``read`` names is read on the canvas already or stands in the person's words.

    A ``name`` its path does not end in would be joined onto the path, so the read would name another file: not known.
    """
    paths = _read_paths(settings)
    name = _field(_field(settings, "received_file"), "name")
    if isinstance(name, str) and name and not (paths and name in PurePath(paths[0]).name):
        return False
    nodes = getattr(flow, "nodes", None) or []
    on_canvas = {path for node in nodes for path in _read_paths(getattr(node, "setting_input", None))}
    return all(path in on_canvas or (words is not None and _named_in(path, words)) for path in paths)


def live_choice(
    flow: Any, tool_name: str, tool_args: dict[str, Any], insertion_context: Any = None, *, words: str | None = None
) -> str:
    """How Live handles one tool call: ``apply`` it at once, ``stage`` it into the closing change, or ``refuse``.

    ``apply`` only when the call's row says so, every node it names is on the canvas, and nothing at or below the
    node it changes is a writer, a flow or API output, or a node with no safe row. Adding a flow or API output is
    staged, and so is a local ``read`` of a path neither read on the canvas already nor in ``words``, the person's
    own words for this run (none given: only paths on the canvas). Deletes and removed connections are always staged.
    Calls outside ``flowfile.graph`` change nothing and answer ``apply``.
    """
    if not tool_name.startswith(_GRAPH_PREFIX):
        return "apply"
    op = tool_name[len(_GRAPH_PREFIX) :]
    args = tool_args or {}
    if op.startswith(_ADD):
        node_type = op[len(_ADD) :]
        decision = decide(node_type, "add", "live", args)
        if decision != "apply":
            return "refuse" if decision == "refuse" else "stage"
        if node_type in _OUTPUTS_OTHERS_READ:
            return "stage"
        if node_class(node_type, args) == "local_file" and not _read_known(flow, args, words):
            return "stage"
        upstream = list(getattr(insertion_context, "upstream_node_ids", None) or [])
        right = getattr(insertion_context, "right_input_node_id", None)
        named = [*upstream, *([right] if right is not None else [])]
        return "apply" if all(_is_live(flow, node_id) for node_id in named) else "stage"
    if op == "update_node_settings":
        node = _node(flow, args.get("node_id"))
        if node is None:
            return "stage"
        decision = decide(node.node_type, "update", "live", args.get("settings"))
        if decision != "apply":
            return "refuse" if decision == "refuse" else "stage"
        return "stage" if _feeds_an_output(node) else "apply"
    if op == "delete_node":
        node = _node(flow, args.get("node_id"))
        if node is not None and refused(node.node_type, "delete", node.setting_input):
            return "refuse"
        return "stage"
    if op == "connect":
        target = _node(flow, args.get("to_node_id"))
        if target is None or not _is_live(flow, args.get("from_node_id")):
            return "stage"
        return "stage" if _feeds_an_output(target) else "apply"
    return "stage"


def observable(flow: Any, node_id: int) -> bool:
    """Whether Live may run ``node_id`` to look at its result: it and every node above it read only files and
    manual inputs, or transform them."""
    node = _node(flow, node_id)
    if node is None:
        return False
    return all(
        decide(getattr(n, "node_type", "") or "", "add", "live", getattr(n, "setting_input", None)) == "apply"
        for n in _walk(node, "all_inputs")
    )
