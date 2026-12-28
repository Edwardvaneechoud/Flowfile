"""How many characters each AI place sends in its first request and a staged run in its later ones, on a small flow,
after a long chat and over a wide source, and how few different starts two places have.

The real routes and message builders run for one small flow; litellm is a stub, so no model is called and no worker is
needed. A size is what the provider gets: every message and the tool list, in characters.

A ceiling is about 10% above what the place sent when it was set. **A ceiling is raised on purpose, with the reason
beside it, never by reflex.** Prompts only grow one good reason at a time, and the quick path's doubled once without a
test noticing. When a test here fails, first ask whether every request needs the new text: it can go with the canvas or
the message it is about (``ai/agents/one_call.py::prompt_sections``), with the step it is about
(``<!-- for: … -->`` in a prompt) or in the reply to the call that went wrong. When a place shrinks, lower its ceiling.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler
from flowfile_core.ai import diff, sessions
from flowfile_core.ai.context import source_facts
from flowfile_core.ai.providers import _litellm_base
from flowfile_core.configs import settings
from flowfile_core.configs.settings import MutableBool
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.notebook.runner import install_notebook_runner
from flowfile_core.schemas import input_schema, schemas, transform_schema

_FLOW_ID = 9841
_STRONG = "openai/gpt-6-luna"
_SMALL = "openai/gpt-4o-mini"
_ADD_SHARE = "Add a column that shows each order's share of the total amount."
_PER_REGION = "What is the total amount per region?"
_CHAT = [
    turn
    for i in range(1, 6)
    for turn in (
        {"role": "user", "content": f"Question {i}: what about the orders of last month?"},
        {"role": "assistant", "content": f"Answer {i}: " + "the numbers follow from the rows shown in the flow. " * 12},
    )
]
_LONG_CHAT = [
    turn
    for i in range(1, 31)
    for turn in (
        {"role": "user", "content": f"Question {i}: keep column {i} as it is, and say what it holds."},
        {"role": "assistant", "content": f"Answer {i}: " + "the numbers follow from the rows shown in the flow. " * 18},
    )
]
_NEEDS_UNION = '```json\n{"needs_other_steps": "Puts two tables under each other.", "steps": ["union"]}\n```'


@dataclass
class _Sent:
    """One call as the provider got it: its messages and its tools."""

    messages: list[dict[str, Any]]
    tools: list[dict[str, Any]]

    @property
    def size(self) -> int:
        return sum(len(json.dumps(part, ensure_ascii=False)) for part in (self.messages, self.tools))

    @property
    def start(self) -> str:
        """What a provider can reuse from one request to the next: the system message and the tool list."""
        return json.dumps([self.messages[0], self.tools], ensure_ascii=False)

    @property
    def offered(self) -> list[str]:
        return [tool["function"]["name"].rpartition("__")[2] for tool in self.tools]


@dataclass
class _Model:
    """``litellm.acompletion`` answering each call with the next reply, a text or ``(tool, arguments)``, and an empty
    text after the last one; ``calls`` holds what each call was sent."""

    replies: list[str | tuple[str, dict[str, Any]]] = field(default_factory=list)
    calls: list[_Sent] = field(default_factory=list)

    async def __call__(self, **kwargs: Any) -> Any:
        self.calls.append(_Sent(kwargs["messages"], kwargs.get("tools") or []))
        if kwargs.get("stream"):
            return self._stream()
        reply = self.replies.pop(0) if self.replies else ""
        calls = None
        if not isinstance(reply, str):
            called = SimpleNamespace(name=reply[0].replace(".", "__"), arguments=json.dumps(reply[1]))
            reply, calls = None, [SimpleNamespace(id=f"call_{len(self.calls)}", type="function", function=called)]
        message = SimpleNamespace(content=reply, tool_calls=calls)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)

    async def _stream(self):  # type: ignore[no-untyped-def]
        delta = SimpleNamespace(content="ok", tool_calls=None)
        yield SimpleNamespace(choices=[SimpleNamespace(delta=delta, finish_reason="stop")], usage=None)


class _World:
    """The routes, the stubbed model and one flow: orders read from a csv file, a filter and a sort."""

    def __init__(self, client: TestClient, model: _Model, folder: Path) -> None:
        self.client, self.model, self.folder = client, model, folder
        self.orders = folder / "orders.csv"
        self.orders.write_text(
            "order_id,customer_id,region,status,amount,order_date\n"
            "1,10,North,settled,120.0,2026-01-05\n2,11,South,open,80.0,2026-01-17\n"
            "3,10,North,paid,310.0,2026-02-02\n4,12,East,settled,45.0,2026-02-14\n"
        )

    def flow(self, *, empty: bool = False, filtered: str = "[amount] > 100") -> FlowGraph:
        flow_settings = schemas.FlowSettings(
            flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path=str(self.folder / "f.yaml")
        )
        flow = FlowGraph(flow_settings=flow_settings, name="orders")
        if not empty:
            received = input_schema.ReceivedTable.create_from_path(str(self.orders), "csv")
            flow.add_read(input_schema.NodeRead(flow_id=_FLOW_ID, node_id=1, received_file=received))
            keep = transform_schema.FilterInput(mode="advanced", advanced_filter=filtered)
            flow.add_filter(
                input_schema.NodeFilter(flow_id=_FLOW_ID, node_id=2, depending_on_id=1, filter_input=keep)
            )
            by_amount = [transform_schema.SortByInput(column="amount", how="desc")]
            flow.add_sort(input_schema.NodeSort(flow_id=_FLOW_ID, node_id=3, depending_on_id=2, sort_input=by_amount))
            for above, below in ((1, 2), (2, 3)):
                add_connection(flow, input_schema.NodeConnection.create_from_simple_input(above, below))
            flow.run_graph()
        flow_file_handler._flows[_FLOW_ID] = flow
        flow_file_handler._register_user_session(1, _FLOW_ID)
        return flow

    def wide(self, columns: int = 200) -> FlowGraph:
        """A flow that reads one csv file of ``columns`` columns."""
        path = self.folder / "wide.csv"
        names = [f"measure_{i}_of_the_order" for i in range(columns - 2)]
        rows = [["region", "amount", *names], *([region, "12.5", *["7"] * len(names)] for region in ("North", "South"))]
        path.write_text("".join(",".join(row) + "\n" for row in rows))
        flow = self.flow(empty=True)
        received = input_schema.ReceivedTable.create_from_path(str(path), "csv")
        flow.add_read(input_schema.NodeRead(flow_id=_FLOW_ID, node_id=3, received_file=received))
        flow.run_graph()
        return flow

    def post(self, path: str, body: dict[str, Any]) -> _Sent:
        """The first call the request made."""
        before = len(self.model.calls)
        response = self.client.post(path, json={"provider": "openai", "send_values": True, **body})
        assert response.status_code == 200, response.text
        if path == "/ai/assistant/ask":
            self.client.get(f"/ai/assistant/tasks/{response.json()['id']}")
        assert len(self.model.calls) > before, response.text
        return self.model.calls[before]

    def agent(self, prompt: str = _ADD_SHARE, *replies: Any, model: str = _STRONG, **body: Any) -> _Sent:
        self.model.replies = list(replies)
        body = {"flow_id": _FLOW_ID, "prompt": prompt, "asked": prompt, "surface": "agent_staged", **body}
        return self.post("/ai/agent/start", {"model": model, "skip_plan": True, **body})

    def fallback(self, prompt: str, *steps: str) -> _Sent:
        """The first call after the quick path handed the run over for a step it cannot write."""
        before = len(self.model.calls)
        self.agent(prompt, _NEEDS_UNION.replace('["union"]', json.dumps(steps)))
        return self.model.calls[before + 1]

    def staged(self, *, pick: str, settings: dict[str, Any], plan: str, **body: Any) -> dict[str, _Sent]:
        """The calls of a staged run on a small model that adds one step, by the tool each was offered."""
        before = len(self.model.calls)
        self.agent(
            _PER_REGION,
            ("flowfile.meta.emit_plan", {"plan": plan, "rationale": "x"}),
            ("flowfile.meta.classify_intent", {"op_kind": "add", "rationale": "x"}),
            ("flowfile.meta.pick_node_type", {"node_type": pick, "rationale": "x"}),
            ("flowfile.meta.pick_upstream", {"upstream_node_ids": [3], "rationale": "x"}),
            (f"flowfile.graph.add_{pick}", settings),
            model=_SMALL,
            skip_plan=False,
            **body,
        )
        calls: dict[str, _Sent] = {}
        for call in self.model.calls[before:]:
            calls.setdefault(call.offered[0], call)
        return calls

    def per_region(self, history: Sequence[dict[str, str]] = ()) -> dict[str, _Sent]:
        total = {"agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amount", "agg": "sum"}]}
        plan = "1. Add the total amount of each region."
        return self.staged(pick="group_by", settings=total, plan=plan, history=list(history))

    def route(self, history: Sequence[dict[str, str]] = ()) -> _Sent:
        body = {"message": _ADD_SHARE, "model": _STRONG, "history": list(history) or None, "has_flow": True}
        page = {"name": "designer", "refs": []}
        more = {"sources_in_context": 0, "page": page, "selected_nodes": 0, "steps_addable": True}
        return self.post("/ai/route", {**body, **more})

    def chat(self) -> _Sent:
        said = [*_CHAT, {"role": "user", "content": _PER_REGION}]
        body = {"flow_id": _FLOW_ID, "model": _STRONG, "messages": said, "chat_mode": "auto_agent"}
        return self.post("/ai/chat/stream", body)

    def fix(self) -> _Sent:
        self.flow(filtered="[amunt] > 100")
        return self.post("/ai/assistant/fix_run", {"flow_id": _FLOW_ID, "model": _STRONG})


@pytest.fixture
def world(admin_client: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[_World]:
    install_notebook_runner()
    source_facts.clear_cache()
    model = _Model()
    monkeypatch.setenv("OPENAI_API_KEY", "not-a-key")
    monkeypatch.setattr(settings, "OFFLOAD_TO_WORKER", MutableBool(False))
    monkeypatch.setattr(_litellm_base, "_lazy_litellm", lambda: SimpleNamespace(acompletion=model))
    try:
        yield _World(admin_client, model, tmp_path)
    finally:
        flow_file_handler._flows.pop(_FLOW_ID, None)
        flow_file_handler._unregister_user_session(1, _FLOW_ID)
        sessions.clear_for_tests()
        diff.clear_for_tests()


def _on_the_flow(send: Callable[[_World], _Sent]) -> Callable[[_World], _Sent]:
    def sent(world: _World) -> _Sent:
        world.flow()
        return send(world)

    return sent


def _quick_on_an_empty_canvas(world: _World) -> _Sent:
    world.flow(empty=True)
    return world.agent(f"read {world.orders} and give the total amount per region")


def _on_a_wide_source(send: Callable[[_World], _Sent]) -> Callable[[_World], _Sent]:
    def sent(world: _World) -> _Sent:
        world.wide()
        return send(world)

    return sent


def _after_a_long_chat(tool: str) -> Callable[[_World], _Sent]:
    return _on_the_flow(lambda world: world.per_region(_LONG_CHAT)[tool])


def _question_over_a_file(world: _World) -> _Sent:
    return world.post(
        "/ai/assistant/ask", {"question": _PER_REGION, "files": [str(world.orders)], "table_ids": [], "model": _STRONG}
    )


_PLACES: dict[str, tuple[int, Callable[[_World], _Sent]]] = {
    "quick path, empty canvas": (21_000, _quick_on_an_empty_canvas),
    "quick path, a flow with steps": (27_200, _on_the_flow(lambda w: w.agent())),
    "the fallback after a hand-over": (45_300, _on_the_flow(lambda w: w.fallback("stack last year under it", "union"))),
    "Single-shot": (108_700, _on_the_flow(lambda w: w.agent(surface="agent_complex"))),
    "staged, the plan": (19_100, _on_the_flow(lambda w: w.per_region()["emit_plan"])),
    "staged, classify": (25_200, _on_the_flow(lambda w: w.per_region()["classify_intent"])),
    "staged, pick the type": (27_500, _on_the_flow(lambda w: w.per_region()["pick_node_type"])),
    "staged, fill in the settings": (11_200, _on_the_flow(lambda w: w.per_region()["add_group_by"])),
    "staged, pick the input": (12_000, _on_the_flow(lambda w: w.per_region()["pick_upstream"])),
    "router, first message": (38_200, _on_the_flow(lambda w: w.route())),
    "router, with a chat": (52_200, _on_the_flow(lambda w: w.route(_CHAT))),
    "a data question over a file": (26_600, _question_over_a_file),
    "the chat": (63_300, _on_the_flow(lambda w: w.chat())),
    "a failed run": (21_900, _World.fix),
    "quick path, after a long chat": (62_000, _on_the_flow(lambda w: w.agent(history=_LONG_CHAT))),
    # with a plan the person's words are enough to classify and pick the type; the input and the settings need the chat
    "staged, the plan after a long chat": (53_500, _after_a_long_chat("emit_plan")),
    "staged, classify after a long chat": (27_800, _after_a_long_chat("classify_intent")),
    "staged, pick the type after a long chat": (30_200, _after_a_long_chat("pick_node_type")),
    "staged, pick the input after a long chat": (22_300, _after_a_long_chat("pick_upstream")),
    "staged, fill in the settings after a long chat": (22_000, _after_a_long_chat("add_group_by")),
    "quick path, a wide source": (29_000, _on_a_wide_source(lambda w: w.agent())),
    "staged, the plan over a wide source": (25_700, _on_a_wide_source(lambda w: w.per_region()["emit_plan"])),
    "staged, fill in the settings over a wide source": (
        19_000,
        _on_a_wide_source(lambda w: w.per_region()["add_group_by"]),
    ),
}
"""Each place's ceiling in characters and how the request it measures is made."""


def test_the_places_measured_here_are_the_ones_they_are_named_after(world: _World) -> None:
    """A call that took another path would be measured under the wrong name."""
    world.flow()

    assert world.agent().tools == [] and "place_step" in world.fallback("stack it", "union").offered
    assert "add_group_by" in world.agent(surface="agent_complex").offered
    tools = ["emit_plan", "classify_intent", "pick_node_type", "pick_upstream", "add_group_by"]
    assert list(world.per_region())[:5] == list(world.per_region(_LONG_CHAT))[:5] == tools
    asked = json.dumps(world.agent(history=_LONG_CHAT).messages)
    assert "Answer 1: " in asked and "Answer 30: " in asked
    world.wide()
    assert list(world.per_region())[:5] == tools
    settings_call = json.dumps(world.per_region()["add_group_by"].messages)
    assert "measure_0_of_the_order" in settings_call and "measure_197_of_the_order" in settings_call


@pytest.mark.parametrize("place", _PLACES)
def test_the_request_of_a_place_stays_under_its_ceiling(world: _World, place: str) -> None:
    """Raise a ceiling on purpose and say why beside it, never by reflex (see the module)."""
    ceiling, send = _PLACES[place]

    size = send(world).size

    assert size <= ceiling, f"{place} sends {size:,} characters, over its ceiling of {ceiling:,}"


def test_two_places_a_person_uses_most_have_few_fixed_starts(world: _World) -> None:
    """The system message and the tool list open each request, and a provider reuses them only when they are the same.
    The quick path has one for an empty canvas and one for this flow, whatever is asked; the fallback has one, whatever
    steps the hand-over named (``ai/tools/step_menu.py``)."""
    quick, handed = [_quick_on_an_empty_canvas(world), world.agent("make a table of three regions")], []
    world.flow()
    for asked in (_ADD_SHARE, "keep the paid orders", "rename amount to total", "why are there two rows?"):
        quick.append(world.agent(asked))
    for asked, *steps in (
        ("stack last year under it", "union"),
        ("run it only on Mondays", "gate"),
        ("match the names that are only similar", "fuzzy_match", "read"),
        ("clean the names in code", "polars_code", "data_cleansing"),
    ):
        handed.append(world.fallback(asked, *steps))

    assert not any(call.tools for call in quick) and all("place_step" in call.offered for call in handed)
    assert len({call.start for call in quick}) == 2
    assert len({call.start for call in handed}) == 1
