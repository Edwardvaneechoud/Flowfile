"""Schema introspection tools.

Read-only surface so the LLM can ground references in the actual
schema before proposing edits. Reuses
``NodeData.main_output.table_schema`` from ``GET /node?get_data=…``.

This module declares the specs; the executor resolves each call
against the live ``FlowGraph`` state. MCP-shaped names:
``flowfile.schema.<op>``.
"""

from __future__ import annotations

from typing import Final

from flowfile_core.ai.providers.base import ToolSpec

JSON_SCHEMA_DIALECT: Final[str] = "https://json-schema.org/draft/2020-12/schema"


def _schema(properties: dict, required: list[str]) -> dict:
    return {
        "$schema": JSON_SCHEMA_DIALECT,
        "type": "object",
        "additionalProperties": False,
        "properties": properties,
        "required": required,
    }


DESCRIBE_STEP: Final[str] = "flowfile.schema.describe_step"
"""Answers one step's settings; it reads no step of the flow, so it is offered on an empty one too."""


SCHEMA_OPS_TOOLS: Final[list[ToolSpec]] = [
    ToolSpec(
        name=DESCRIBE_STEP,
        description=(
            "Return the settings of one kind of step (its JSON Schema, when to use it and an example; for a custom "
            "node its form), by node_type. Reads no data and changes nothing."
        ),
        long_description=(
            "Read how to configure a step before adding it with 'flowfile.graph.place_step', or before changing the "
            "settings of such a step. Not needed for a step with a 'flowfile.graph.add_<type>' tool of its own."
        ),
        parameters=_schema(properties={"node_type": {"type": "string"}}, required=["node_type"]),
    ),
    ToolSpec(
        name="flowfile.schema.read_node_schema",
        description=(
            "Return the column-level schema (name, data type, nullability) of a node's "
            "primary output. Use this before proposing settings that reference columns — "
            "the executor will reject column references not in the upstream schema. "
            "Mirrors GET /node?get_data=false."
        ),
        long_description=(
            "Read a live node's schema or a staged addition's predicted schema. "
            "Reuse predicted columns from the add tool reply when already known."
        ),
        parameters=_schema(
            properties={
                "flow_id": {"type": "integer"},
                "node_id": {"type": "integer"},
            },
            required=["flow_id", "node_id"],
        ),
    ),
    ToolSpec(
        name="flowfile.schema.read_node_preview",
        description=(
            "Return a few sample values per column of a node's primary output (at most 10 rows), plus its "
            "schema. Use sparingly — sample rows may contain user PII. The values come back under "
            "'sample_values' as column name -> list of values. Rows are returned only when data values may "
            "be sent to this model, and only for a step that has already run, a Read from Catalog step "
            "that reads one catalog table plainly, or a local Read file step (Parquet, IPC, NDJSON, "
            "UTF-8 CSV); a step is never run to produce them. Otherwise the reply "
            "says why there are no rows and returns the schema only."
        ),
        long_description=(
            "Read a node's schema and available sample rows. Use when the "
            "schema alone isn't enough — e.g. you need to confirm a categorical "
            "column's actual values before writing a 'filter' predicate, or to "
            "inspect a date format before a cast. Don't use as a default schema "
            "lookup — 'read_node_schema' is cheaper and the columns are usually "
            "what you need. For a staged catalog reader, only samples already in the "
            "catalog context are available. Reuse those directly when present. "
            "Sample rows may be redacted to '<<redacted>>' or omitted "
            "entirely depending on the flow's samples_mode; never "
            "assume a particular value is present. When a transform step has not "
            "run yet, read the Read from Catalog or Read file step it gets its data from instead: "
            "that step's table or local file can be previewed without running the flow. Example: "
            "to choose a date format for a String column, call this on the reader, "
            "look at 'sample_values' for that column, then write the format that "
            "matches (for '11/20/2015' that is '%m/%d/%Y')."
        ),
        parameters=_schema(
            properties={
                "flow_id": {"type": "integer"},
                "node_id": {"type": "integer"},
                "n_rows": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 100,
                    "default": 20,
                },
            },
            required=["flow_id", "node_id"],
        ),
    ),
]


__all__ = ["DESCRIBE_STEP", "SCHEMA_OPS_TOOLS"]
