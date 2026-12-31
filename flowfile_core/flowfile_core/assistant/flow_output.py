"""Read the selected output on a copy of its upstream branch. Only the calculation is kept."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from fastapi import HTTPException

from flowfile_core.ai.local_model import code_build
from flowfile_core.schemas.history_schema import undescribed_hash
from shared.flow_merge.edges import incoming_edges, source_handles


@dataclass
class FlowOutput:
    node_id: int
    payload: dict[str, Any]
    source: dict[str, Any]
    schema: list[dict[str, str]] = field(default_factory=list)

    @property
    def line(self) -> str:
        return f"# step is the FlowFrame of the current output of node {self.node_id}"

    def context(self) -> code_build.CanvasContext:
        """Build the calculation against the worker's schema. No source rows enter the clean run."""
        empty = {"columns": self.schema, "data": [[] for _ in self.schema]}
        return code_build.CanvasContext(
            cells=[("source", f"import flowfile as ff\nstep = ff.from_raw_data({empty!r})")],
            provenance={"source": [("manual_input", self.node_id)]},
        )

    def attach(self, built: dict, result_id: int) -> tuple[dict, dict]:
        """Replace the clean run's deferred node with the real branch. Keep only the steps feeding the answer."""
        by_id = {n["id"]: n for n in built["nodes"]}
        needed = _upstream(by_id, result_id)
        if self.node_id not in needed:
            raise ValueError("The calculation must use step.")
        added = needed - {self.node_id}
        if any(by_id[i]["type"] in {"read", "catalog_reader", "manual_input"} for i in added):
            raise ValueError("Use step as the only source.")
        spec = code_build.spec_from_flowfile_data(built, added)
        nodes = [
            {
                **n,
                "outputs": by_id[self.node_id]["outputs"],
                "output_handles": by_id[self.node_id].get("output_handles"),
            }
            if n["id"] == self.node_id
            else n
            for n in self.payload["nodes"]
        ]
        nodes.extend(n for n in built["nodes"] if n["id"] in added)
        return {**self.payload, "nodes": nodes}, {"calculation": spec, "schema": self.schema}


# The judge's auxiliary counts, repair runs and notes must use the same snapshot as the main calculation.
_active: ContextVar[FlowOutput | None] = ContextVar("assistant_output", default=None)


@contextmanager
def using(output: FlowOutput | None):
    token = _active.set(output)
    try:
        yield
    finally:
        _active.reset(token)


def active() -> FlowOutput | None:
    return _active.get()


def _upstream(nodes: dict[int, dict], node_id: int) -> set[int]:
    handles = source_handles(nodes)
    pending = [node_id]
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        if current not in nodes:
            raise ValueError("A step is missing. Check the connections and ask again.")
        seen.add(current)
        for edges in incoming_edges(nodes[current], nodes, handles).values():
            pending.extend(parent for parent, _ in edges)
    return seen


def snapshot(flow: Any, node_id: int | None, expected: str | None = None) -> FlowOutput:
    """Pick a single terminal output when nothing is selected. Never guess across branches."""
    with flow.edit_lock():
        payload = flow.get_flowfile_data().model_dump(mode="json")
    nodes = {n["id"]: n for n in payload["nodes"]}
    if node_id is None:
        ends = [i for i, n in nodes.items() if not n.get("outputs")]
        if len(ends) != 1:
            raise HTTPException(422, "Select one step in the Designer to ask about its output.")
        node_id = ends[0]
    if node_id not in nodes:
        raise HTTPException(409, "That step is no longer available. Select a step and ask again.")
    try:
        keep = _upstream(nodes, node_id)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    payload.update(nodes=[n for i, n in nodes.items() if i in keep], groups=[], comments=[])
    for node in payload["nodes"]:
        node["group_id"] = None
        outputs = node.get("outputs") or []
        if handles := node.get("output_handles"):
            node["output_handles"] = [h for i, h in zip(outputs, handles, strict=False) if i in keep]
        node["outputs"] = [i for i in outputs if i in keep]
    signature = str(undescribed_hash(payload))
    if expected is not None and signature != expected:
        raise HTTPException(409, "The steps behind this answer changed. Ask the question again.")
    source = {
        "flow_id": flow.flow_id,
        "node_id": node_id,
        "signature": signature,
        "name": f"{nodes[node_id]['type'].replace('_', ' ').capitalize()} #{node_id}",
    }
    return FlowOutput(node_id, payload, source)
