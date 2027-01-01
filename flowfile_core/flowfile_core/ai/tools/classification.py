"""Node-type classification.

The executor routes tool execution along two axes that depend on
the node type:

* **target node bucket** ``static`` / ``dynamic`` / ``source`` /
  ``passthrough`` — decides whether to predict via the ephemeral
  mirror-graph (``static`` / ``source`` / ``passthrough``) or kernel
  dry-run (``dynamic``).

* **upstream tier** — when the upstream node's ``predicted_schema``
  is ``None``, we delegate to the existing ``schema_callback``
  registered by the production ``add_<node_type>`` method. The
  callbacks are worker-aware: they use
  :class:`FlowDataEngine.create_from_path` (which routes through the
  worker for non-trivial cases) or pure-Python derivers (e.g. GA's
  ``derive_schema``). The executor does NOT do its own ``pl.scan_*``
  calls — that would bypass the worker.

The 31-entry explicit ``static`` set covers everything in
``NODE_TYPE_TO_SETTINGS_CLASS`` whose schema is derivable from
``(settings, upstream_schema)`` without code execution. The 8-entry ``dynamic``
set names the nodes whose schema callback either reads the upstream lazy frame
(``pivot``, and ``dynamic_rename`` whose ``first_row`` mode promotes data
values to column names) or executes user code (``polars_code`` /
``python_script``) or expands rows in non-deterministic ways
(``text_to_rows`` / ``graph_solver``). ``user_defined`` is
dynamic because the underlying class is runtime-registered, and ``run_flow``
is dynamic because its output schema only exists after the referenced subflow
is executed.
"""

from __future__ import annotations

from typing import Any, Final, Literal

NodeClass = Literal["static", "dynamic", "source", "passthrough"]

_NODE_CLASS_MAP: Final[dict[str, NodeClass]] = {
    "manual_input": "source",
    "filter": "static",
    "formula": "static",
    # multi_field_formula derives its output columns from the settings plus the upstream
    # schema, exactly like formula — the lazy with_columns yields them without reading data.
    "multi_field_formula": "static",
    "select": "static",
    "dynamic_rename": "dynamic",
    # data_cleansing never changes a dtype and registers no schema_callback, so the
    # mirror predicts input schema verbatim. remove_null_columns can drop columns at
    # run time, but that is data-dependent the way filter's row count is — the
    # prediction path itself reads no data.
    "data_cleansing": "static",
    "sort": "static",
    "record_id": "static",
    "sample": "static",
    "random_split": "static",
    "unique": "static",
    "group_by": "static",
    "window_functions": "static",
    "pivot": "dynamic",
    # unpivot's columns are its index columns plus variable and value, resolved over the input's columns alone.
    "unpivot": "static",
    "text_to_rows": "dynamic",
    "graph_solver": "dynamic",
    # Unlike graph_solver, the output columns are fixed per output_detail.
    "explode_hierarchy": "static",
    # Lazy plans built from the settings and the input schemas; geo_spatial_match and geo_find_nearest predict output-0.
    "geo_create_points": "static",
    "geo_buffer": "static",
    "geo_spatial_info": "static",
    "geo_distance": "static",
    "geo_spatial_match": "static",
    "geo_find_nearest": "static",
    "geo_generalize": "static",
    "geo_spatial_process": "static",
    "geo_build_shapes": "static",
    "geo_make_grid": "static",
    "python_script": "dynamic",
    "polars_code": "dynamic",
    # sql_query has a schema_callback (add_sql_query) that resolves the output
    # schema by running the query plan lazily over 0-row inputs, so the mirror
    # can predict it (fails safe to None for >2 inputs it cannot wire).
    "sql_query": "static",
    "join": "static",
    "cross_join": "static",
    "fuzzy_match": "static",
    "record_count": "static",
    "explore_data": "static",
    "union": "static",
    "output": "static",
    "api_response": "static",
    "read": "source",
    # Fixed output schema (LIST_FILES_SCHEMA) regardless of the folder, so the
    # mirror predicts it without walking the filesystem.
    "list_files": "source",
    "database_reader": "source",
    "database_writer": "static",
    "cloud_storage_reader": "source",
    "cloud_storage_writer": "static",
    "catalog_reader": "source",
    "catalog_writer": "static",
    "kafka_source": "source",
    "google_analytics_reader": "source",
    "rest_api_reader": "source",
    "external_source": "source",
    "promise": "passthrough",
    "user_defined": "dynamic",
    "train_model": "static",
    "apply_model": "static",
    "evaluate_model": "static",
    "wait_for": "static",
    # gate is an identity passthrough of its data input — the condition only
    # decides whether downstream nodes run, never the output schema.
    "gate": "static",
    # Flow-in-flow authoring primitives. flow_input has no input port (source);
    # flow_output is a passthrough sink; run_flow's output schema only exists
    # after the referenced subflow is run, so it's dynamic.
    "flow_input": "source",
    "flow_output": "static",
    "run_flow": "dynamic",
}


def classify_node_type(node_type: str, settings: Any = None) -> NodeClass:
    """Return the node-class bucket for ``node_type``.

    With its ``settings`` a ``dynamic_rename`` is ``static`` in every mode but ``first_row``, the only one that reads
    data: the other modes make the new names from the input's names alone.

    Unknown node types default to ``"dynamic"`` — safe because dynamic routes
    through the kernel dry-run path which fails closed (refusal on missing
    upstream sample) rather than producing a wrong schema.
    """
    if node_type == "dynamic_rename":
        mode = getattr(getattr(settings, "dynamic_rename_input", None), "rename_mode", "first_row")
        return "dynamic" if mode == "first_row" else "static"
    return _NODE_CLASS_MAP.get(node_type, "dynamic")


def is_predictable_via_mirror(node_type: str, settings: Any = None) -> bool:
    """Return ``True`` iff this node type can be predicted by the mirror-graph
    path (i.e. it's static / source / passthrough — anything but ``dynamic``).

    Dynamic nodes need the kernel dry-run instead.
    """
    return classify_node_type(node_type, settings) in ("static", "source", "passthrough")


__all__ = [
    "NodeClass",
    "classify_node_type",
    "is_predictable_via_mirror",
]
