"""``POST /ai/route`` endpoint tests.

Cases:

* ``test_route_returns_agent_verdict_for_build_phrase`` — happy path:
  the heuristic short-circuits on a clear build phrase and the route
  returns ``verdict="agent"``.
* ``test_route_returns_chat_verdict_for_question`` — heuristic-driven
  chat verdict.
* ``test_route_returns_chat_verdict_when_classifier_fails`` —
  ``classify_intent`` raises every internal failure into a chat
  fallback; the route mirrors that and returns 200, never 5xx.
* ``test_route_unknown_provider_returns_404``.
* ``test_route_unconfigured_returns_409``.
* ``test_route_disabled_returns_503`` — ``FEATURE_FLAG_AI=False``
  short-circuits via the router-level dependency.
* ``test_route_validates_message_present`` — empty ``message`` → 422.
* ``test_route_emits_audit_event`` — every classification persists an
  ``auto_promotion_classified`` audit row with the expected fields.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.ai import audit, call, intent_router, record
from flowfile_core.ai import intent_router_routes as routes_module
from flowfile_core.ai.byok import ProviderNotConfiguredError
from flowfile_core.ai.intent_router import IntentClassification
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.configs import settings as core_settings
from flowfile_core.database.connection import get_db_context
from tests.ai.fake_providers import ScriptedProvider


# Fixtures


class _FakeProvider:
    name: str = "fake"
    model: str = "fake-haiku"
    supports_tools: bool = True
    supports_streaming: bool = True

    async def chat(self, *_a: Any, **_kw: Any) -> Any:  # pragma: no cover - not exercised
        raise AssertionError(
            "tests must monkeypatch classify_intent so chat() is never called from /ai/route"
        )

    def stream(self, *_a: Any, **_kw: Any) -> Any:  # pragma: no cover
        raise AssertionError("stream() must not be called by /ai/route")


@pytest.fixture
def authed_client() -> Iterator[TestClient]:
    fake_user = PydanticUser(id=1, username="local_user")
    main.app.dependency_overrides[get_current_active_user] = lambda: fake_user
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


@pytest.fixture
def patch_get_configured_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[_FakeProvider]:
    fake = _FakeProvider()

    def _factory(*_args: Any, **_kwargs: Any) -> _FakeProvider:
        return fake

    monkeypatch.setattr(call, "get_configured_provider", _factory)
    yield fake


@pytest.fixture
def patch_classify(monkeypatch: pytest.MonkeyPatch):
    """Replace ``classify_intent`` with a stub that returns a configurable
    :class:`IntentClassification`. Returns the recording dict so tests can
    inspect what the route forwarded."""

    state: dict[str, Any] = {"calls": [], "result": None, "raise": None}

    async def _stub(message: str, **kwargs: Any) -> IntentClassification:
        state["calls"].append({"message": message, "kwargs": kwargs})
        if state["raise"] is not None:
            raise state["raise"]
        return state["result"] or IntentClassification(
            kind="chat",
            confidence=0.0,
            reason="default-stub",
        )

    monkeypatch.setattr(routes_module, "classify_intent", _stub)
    yield state


# Verdict mapping


def test_route_returns_agent_verdict_for_build_phrase(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    patch_classify["result"] = IntentClassification(
        kind="build",
        confidence=0.85,
        reason="user wants to add a group_by",
    )
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "add a group_by node grouping by status",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["verdict"] == "agent"
    assert payload["kind"] == "build"
    assert payload["confidence"] == pytest.approx(0.85)
    assert payload["reason"] == "user wants to add a group_by"
    assert isinstance(payload["latency_ms"], int)
    assert payload["latency_ms"] >= 0


def test_route_returns_chat_verdict_for_question(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    patch_classify["result"] = IntentClassification(
        kind="chat",
        confidence=0.9,
        reason="message opens with a question word",
    )
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "what columns does node 2 have",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["verdict"] == "chat"
    assert payload["kind"] == "chat"


def test_a_data_question_is_an_ask_and_a_build_without_a_flow_is_agent_in_every_mode(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _post(kind: str, **extra: Any) -> dict[str, Any]:
        patch_classify["result"] = IntentClassification(kind=kind, confidence=0.9, reason="-", follow=True)
        response = authed_client.post("/ai/route", json={"message": "and by region?", "provider": "anthropic", **extra})
        assert response.status_code == 200, response.text
        return response.json()

    asked = _post("data", has_flow=False, sources_in_context=1)
    built_with_flow = _post("build", has_flow=True)
    built_without_flow = _post("build", has_flow=False)
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    asked_on_server = _post("data", has_flow=False, sources_in_context=1)
    built_on_server = _post("build", has_flow=False)

    assert (asked["verdict"], asked["follow"]) == ("ask", True)
    assert patch_classify["calls"][0]["kwargs"]["has_flow"] is False
    assert patch_classify["calls"][0]["kwargs"]["sources_in_context"] == 1
    assert (built_with_flow["verdict"], built_with_flow["follow"]) == ("agent", False)
    assert (built_without_flow["verdict"], built_without_flow["kind"], built_without_flow["follow"]) == (
        "agent",
        "build",
        True,
    )
    assert (asked_on_server["verdict"], asked_on_server["follow"]) == (asked["verdict"], asked["follow"])
    assert (built_on_server["verdict"], built_on_server["kind"], built_on_server["follow"]) == ("agent", "build", True)


def test_a_data_question_says_so_and_is_an_ask_on_a_server_too(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _post(kind: str, confidence: float) -> dict[str, Any]:
        patch_classify["result"] = IntentClassification(kind=kind, confidence=confidence, reason="-")
        body = {"message": "how many currencies are there?", "provider": "anthropic", "has_flow": True}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text
        return response.json()

    on_desktop = _post("data", 0.85)
    unsure = _post("data", 0.4)
    built = _post("build", 0.9)
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    on_server = _post("data", 0.85)

    assert (on_desktop["verdict"], on_desktop["data_question"]) == ("ask", True)
    assert (unsure["verdict"], unsure["data_question"]) == ("chat", False)
    assert (built["verdict"], built["data_question"]) == ("agent", False)
    assert (on_server["verdict"], on_server["kind"], on_server["data_question"]) == ("ask", "data", True)


def test_route_low_confidence_build_falls_back_to_chat(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    """Below the promotion threshold, even a ``build`` kind stays as chat."""
    patch_classify["result"] = IntentClassification(
        kind="build",
        confidence=0.3,
        reason="weak signal",
    )
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "maybe drop the trailing whitespace",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 200
    assert response.json()["verdict"] == "chat"


def test_route_forwards_history_to_classifier(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    """round 2 — the route forwards ``history`` to ``classify_intent``
    as a list of ``Message`` objects so the LLM can use prior chat context
    to disambiguate short follow-ups like *"can you implement?"*."""
    patch_classify["result"] = IntentClassification(
        kind="build",
        confidence=0.85,
        reason="follow-up to a suggestion",
    )
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "can you implement?",
            "provider": "anthropic",
            "send_values": True,
            "history": [
                {"role": "user", "content": "how do I count customers per city?"},
                {"role": "assistant", "content": "Add a group_by node grouping on city ..."},
            ],
        },
    )
    assert response.status_code == 200
    assert response.json()["verdict"] == "agent"

    assert len(patch_classify["calls"]) == 1
    forwarded = patch_classify["calls"][0]["kwargs"]["history"]
    assert forwarded is not None
    assert len(forwarded) == 2
    assert forwarded[0].role == "user"
    assert "customers per city" in forwarded[0].content
    assert forwarded[1].role == "assistant"
    assert forwarded[1].content.startswith("Add a group_by")


def test_route_history_omitted_passes_none_to_classifier(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    """When the frontend omits ``history`` (e.g. first message of a thread),
    the classifier sees ``history=None`` and decides on the message alone."""
    response = authed_client.post(
        "/ai/route",
        json={"message": "add a sort node", "provider": "anthropic"},
    )
    assert response.status_code == 200
    assert patch_classify["calls"][0]["kwargs"].get("history") is None


def test_route_promotes_pronoun_followup_after_build_shaped_prior_turn(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    """round 4 regression — the *"Can you implement?"* smoke-test case.

    A short pronoun-y follow-up after an assistant turn that proposed
    concrete nodes / steps must classify as ``build`` with confidence at
    or above the promotion threshold. The route then flips the verdict
    to ``"agent"`` and the audit row carries that decision plus the
    ``intent_classifier`` surface marker.

    Tests the wire contract end-to-end: the stubbed classifier mimics
    what a real LLM returns when handed the prior context, and the
    route forwards both that context and the resulting verdict.
    """
    patch_classify["result"] = IntentClassification(
        kind="build",
        confidence=0.85,
        reason=(
            "user is asking the assistant to execute the prior group_by suggestion"
        ),
    )
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "Can you implement?",
            "provider": "anthropic",
            "send_values": True,
            "history": [
                {
                    "role": "user",
                    "content": "How do I get the number of customers per city?",
                },
                {
                    "role": "assistant",
                    "content": (
                        "Add a group_by node grouping by `city` and aggregating "
                        "customer count..."
                    ),
                },
            ],
        },
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["verdict"] == "agent"
    assert payload["kind"] == "build"
    # Promotion threshold guard — verifies the route's verdict_for() actually
    # gates on the classifier's confidence rather than blindly accepting kind.
    from flowfile_core.ai.intent_router import PROMOTION_CONFIDENCE_THRESHOLD

    assert payload["confidence"] >= PROMOTION_CONFIDENCE_THRESHOLD

    # The classifier saw the prior turns: history forwarding is wired, the
    # LLM has the context it needs to disambiguate "Can you implement?"
    forwarded = patch_classify["calls"][0]["kwargs"]["history"]
    assert forwarded is not None
    assert len(forwarded) == 2
    assert forwarded[0].role == "user"
    assert "customers per city" in forwarded[0].content.lower()
    assert forwarded[1].role == "assistant"
    assert "group_by" in forwarded[1].content


# Failure-mode tolerance


def test_route_returns_chat_verdict_when_classifier_fails(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The classifier itself collapses provider failures to a chat fallback,
    so the route must surface a 200 with ``verdict="chat"`` rather than
    propagating the exception."""

    fallback = IntentClassification(
        kind="chat",
        confidence=0.0,
        reason="classifier call failed",
    )

    async def _stub(*_args: Any, **_kwargs: Any) -> IntentClassification:
        return fallback

    monkeypatch.setattr(routes_module, "classify_intent", _stub)

    response = authed_client.post(
        "/ai/route",
        json={
            "message": "add a sort node",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["verdict"] == "chat"
    assert payload["confidence"] == 0.0
    assert "failed" in payload["reason"].lower()


# Provider error mapping


def test_route_unknown_provider_returns_404(authed_client: TestClient) -> None:
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "add a sort node",
            "provider": "imaginary",
        },
    )
    assert response.status_code == 404
    assert "imaginary" in response.json()["detail"]


def test_route_unconfigured_returns_409(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _raise(*_args: Any, **_kwargs: Any) -> None:
        raise ProviderNotConfiguredError("anthropic")

    monkeypatch.setattr(call, "get_configured_provider", _raise)
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "add a sort node",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "AI_NOT_SET_UP"


def test_route_disabled_returns_503(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    """Inheriting's router-level dependency: flipping the flag off
    must return 503 here too. Read ``FEATURE_FLAG_AI`` off the module via
    ``core_settings`` rather than caching the symbol — see the
    :mod:`test_chat_routes` note for context."""
    original = core_settings.FEATURE_FLAG_AI.value
    core_settings.FEATURE_FLAG_AI.set(False)
    try:
        response = authed_client.post(
            "/ai/route",
            json={
                "message": "add a sort node",
                "provider": "anthropic",
            },
        )
    finally:
        core_settings.FEATURE_FLAG_AI.set(original)
    assert response.status_code == 503
    assert "AI features are disabled" in response.json()["detail"]


# Request validation


def test_route_validates_message_present(authed_client: TestClient) -> None:
    response = authed_client.post(
        "/ai/route",
        json={"message": "", "provider": "anthropic"},
    )
    assert response.status_code == 422


def test_route_without_provider_resolves_as_the_chat_does(
    authed_client: TestClient,
    patch_classify: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[Any] = []

    def _resolve(*_args: Any, provider: Any, **_kwargs: Any) -> _FakeProvider:
        asked.append(provider)
        return _FakeProvider()

    monkeypatch.setattr(routes_module, "resolve", _resolve)
    response = authed_client.post(
        "/ai/route",
        json={"message": "add a sort node"},
    )
    assert response.status_code == 200, response.text
    assert asked == [None]


# Audit-event emission


def test_route_emits_audit_event(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every classification must emit an ``auto_promotion_classified``
    audit row with the kind / confidence / reason / latency_ms fields
    populated. The frontend's promotion banner copy is the same
    ``reason`` string."""

    captured: list[audit.AuditEvent] = []

    def _capture(event: audit.AuditEvent, db: Any = None) -> Any:  # noqa: ARG001
        captured.append(event)
        return None

    monkeypatch.setattr(routes_module.audit, "record_event", _capture)

    patch_classify["result"] = IntentClassification(
        kind="build",
        confidence=0.78,
        reason="message uses an imperative build verb",
    )
    response = authed_client.post(
        "/ai/route",
        json={
            "message": "add a group_by node grouping by status, calculating average salary",
            "provider": "anthropic",
            "model": "claude-haiku-4-5",
        },
    )
    assert response.status_code == 200
    assert len(captured) == 1
    event = captured[0]
    assert event.tool_name == "internal.intent_classification"
    assert event.user_id == 1
    assert event.provider == "anthropic"
    # ``model`` resolution favours the explicit body model when the
    # provider stub lacks a real surface_models map.
    assert event.model in {"claude-haiku-4-5", "fake-haiku"}
    assert event.tool_args is not None
    args = event.tool_args
    assert args["event"] == "auto_promotion_classified"
    # round 4 — audit row carries the dedicated ``intent_classifier``
    # surface so post-launch tuning can filter classifier rows independently
    # of the ``settings_autocomplete`` autocomplete tier they used to
    # share.
    assert args["surface"] == "intent_classifier"
    assert args["kind"] == "build"
    assert args["confidence"] == pytest.approx(0.78)
    assert args["reason"] == "message uses an imperative build verb"
    assert args["verdict"] == "agent"
    assert args["latency_ms"] >= 0
    assert "group_by" in args["message_preview"]


def test_route_writes_one_intent_record(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
) -> None:
    patch_classify["result"] = IntentClassification(kind="build", confidence=0.85, reason="adds a node")
    response = authed_client.post("/ai/route", json={"message": "add a sort node", "provider": "anthropic"})
    assert response.status_code == 200, response.text

    kept = record.read(1, response.json()["record_id"])

    assert kept is not None
    assert (kept["kind"], kept["status"], kept["outcome"], kept["provider"]) == ("intent", "done", "answered", "fake")
    assert (kept["request"], kept["sent"]["level"]) == ({"message": "add a sort node"}, "nothing")


def test_an_earlier_reply_goes_only_with_values_and_the_record_says_which(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[list[str]] = []

    async def _asked(message: str, *, usage: Any, history: Any = None, **kwargs: Any) -> IntentClassification:
        usage["calls"] += 1
        sent.append([m.role for m in history or []])
        kwargs["sent"].extend(history or [])
        return IntentClassification(kind="chat", confidence=0.9, reason="a question")

    monkeypatch.setattr(routes_module, "classify_intent", _asked)
    history = [
        {"role": "user", "content": "how do I count customers?"},
        {"role": "assistant", "content": "Add a group_by on city."},
    ]
    levels = []
    for values in (None, False, True):
        body = {"message": "and then?", "provider": "anthropic", "history": history}
        if values is not None:
            body["send_values"] = values
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text
        levels.append(record.read(1, response.json()["record_id"])["sent"]["level"])

    assert sent == [["user"], ["user"], ["user", "assistant"]]
    assert levels == ["nothing", "nothing", "values"]


def test_with_values_off_the_apps_own_card_lines_still_go_and_any_other_reply_does_not(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[list[tuple[str, str]]] = []

    async def _asked(message: str, *, usage: Any, history: Any = None, **_kwargs: Any) -> IntentClassification:
        usage["calls"] += 1
        sent.append([(m.role, m.content) for m in history or []])
        return IntentClassification(kind="data", confidence=0.9, reason="asks again")

    monkeypatch.setattr(routes_module, "classify_intent", _asked)
    app_lines = (
        "I answered that from the data.",
        "I showed what the data holds.",
        "I could not answer that from the data.",
        "I could not show what the data holds.",
        "I answered that from the names and types.",
    )
    history = [{"role": "user", "content": "what columns do I have?"}]
    history += [{"role": "assistant", "content": line} for line in app_lines]
    history += [
        {"role": "assistant", "content": "I could not answer that from the data. Total was 5,817.25."},
        {"role": "assistant", "content": " I answered that from the data."},
        {"role": "assistant", "content": "I answered that from the names and types of shop.sales."},
    ]
    response = authed_client.post(
        "/ai/route", json={"message": "try again", "provider": "anthropic", "history": history, "send_values": False}
    )
    assert response.status_code == 200, response.text

    assert sent == [[("user", "what columns do I have?"), *(("assistant", line) for line in app_lines)]]
    assert record.read(1, response.json()["record_id"])["sent"]["level"] == "nothing"


def test_route_audit_failure_does_not_break_response(
    authed_client: TestClient,
    patch_get_configured_provider: _FakeProvider,
    patch_classify: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Audit DB hiccups must not surface as 5xx — the classifier verdict
    is the user-facing contract, not the audit row."""

    def _explode(*_a: Any, **_kw: Any) -> None:
        raise RuntimeError("simulated audit failure")

    monkeypatch.setattr(routes_module.audit, "record_event", _explode)

    patch_classify["result"] = IntentClassification(
        kind="build", confidence=0.85, reason="…"
    )
    response = authed_client.post(
        "/ai/route",
        json={"message": "add a sort node", "provider": "anthropic"},
    )
    assert response.status_code == 200
    assert response.json()["verdict"] == "agent"


# Lazy-litellm contract


def test_lazy_litellm_contract_for_intent_router_routes() -> None:
    """Importing the routes module mustn't drag ``litellm`` into ``sys.modules``."""
    import importlib
    import sys

    sys.modules.pop("litellm", None)
    importlib.reload(intent_router)
    importlib.reload(routes_module)
    assert "litellm" not in sys.modules


def test_an_earlier_reply_goes_to_the_on_device_model_with_the_switch_off_and_the_record_says_it_stayed(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[list[str]] = []

    async def _asked(message: str, *, usage: Any, history: Any = None, **kwargs: Any) -> IntentClassification:
        usage["calls"] += 1
        sent.append([m.role for m in history or []])
        kwargs["sent"].extend(history or [])
        return IntentClassification(kind="chat", confidence=0.9, reason="a question")

    monkeypatch.setattr(routes_module, "classify_intent", _asked)
    history = [
        {"role": "user", "content": "how do I count customers?"},
        {"role": "assistant", "content": "Add a group_by on city."},
    ]
    kept = []
    for name in (LOCAL_PROVIDER_ID, "anthropic"):
        model = ScriptedProvider()
        model.name = name
        monkeypatch.setattr(routes_module, "resolve", lambda *_a, _model=model, **_k: _model)
        body = {"message": "and then?", "provider": name, "history": history, "send_values": False}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text
        kept.append(record.read(1, response.json()["record_id"])["sent"])

    assert sent == [["user", "assistant"], ["user"]]
    assert [(k["level"], k["on_device"]) for k in kept] == [("values", True), ("nothing", False)]


def _said(kind: str, **extra: Any) -> str:
    return json.dumps({"kind": kind, "confidence": 0.9, "follow": False, "reason": "-", **extra})


def test_a_build_with_no_flow_open_follows_the_chat_as_the_model_says_and_a_bare_confirmation_always_does(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([_said("build", follow=True), _said("build", follow=False), _said("build", follow=True)])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    offered = [
        {"role": "user", "content": "How do I join sales to the regions?"},
        {"role": "assistant", "content": 'Join them on region_id. Say "do it" and I\'ll build this as a new flow.'},
    ]

    def _post(message: str, has_flow: bool) -> tuple[str, str, bool]:
        body = {"message": message, "send_values": True, "history": offered, "has_flow": has_flow}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text
        answer = response.json()
        return answer["verdict"], answer["kind"], answer["follow"]

    answers = [
        _post("Implement it in a flow", has_flow=False),
        _post("Build a flow that counts customers per country from the customers table", has_flow=False),
        _post("Implement it in a flow", has_flow=True),
        _post("do it", has_flow=False),
    ]

    assert answers == [
        ("agent", "build", True),
        ("agent", "build", False),
        ("agent", "build", False),
        ("agent", "build", True),
    ]
    assert len(model.calls) == 3


def test_the_router_is_told_the_page_as_kinds_and_counts_never_a_name_or_an_id(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([_said("chat"), _said("chat")])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    refs = [
        {"kind": "table", "id": 4711},
        {"kind": "table", "id": 4711},
        {"kind": "table", "id": 4712},
        {"kind": "namespace", "id": 9001},
    ]
    for page in ({"name": "catalog", "refs": refs}, {"name": "sales_orders_2024", "refs": []}):
        body = {"message": "what is this?", "has_flow": False, "page": page}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text

    told = [messages[-2].content for messages in model.calls]

    assert told[0].endswith(
        "Context: no flow is open; tables in the chat's context: 0.\n"
        "Page: the catalog; in view: 2 catalog tables, 1 catalog or schema."
    )
    assert not any(value in told[0] for value in ("4711", "4712", "9001"))
    assert told[1].endswith("Context: no flow is open; tables in the chat's context: 0.")
    assert "sales_orders_2024" not in told[1]


def test_file_schema_questions_get_the_file_rule_only_with_files(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    model = ScriptedProvider([_said("data"), _said("chat")])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    for count in (1, 0):
        response = authed_client.post(
            "/ai/route",
            json={"message": "What columns does this file have?", "sources_in_context": 1, "files_in_context": count},
        )
        assert response.status_code == 200
        assert response.json()["verdict"] == ("ask" if count else "chat")
        assert ("Only 'data' can read their schemas" in model.calls[-1][-2].content) == bool(count)


def test_profile_is_answered_only_with_ask(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([_said("data", profile=True), _said("chat", profile=True)])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    page = {"name": "catalog", "refs": [{"kind": "table", "id": 3}]}

    def _post() -> dict[str, Any]:
        body = {"message": "whats in this table", "sources_in_context": 1, "page": page}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text
        return response.json()

    asked, chatted = _post(), _post()

    assert (asked["verdict"], asked["profile"]) == ("ask", True)
    assert (chatted["verdict"], chatted["profile"]) == ("chat", False)


def test_the_designer_page_line_says_how_many_nodes_are_selected_and_no_name(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([_said("chat"), _said("chat")])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    for page in ({"name": "designer", "refs": []}, {"name": "catalog", "refs": []}):
        body = {"message": "what does this do?", "has_flow": True, "selected_nodes": 2, "page": page}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text

    told = [messages[-2].content for messages in model.calls]

    lines = (
        "Context: a flow is open; tables in the chat's context: 0.\n"
        "Page: the Designer, 2 nodes selected; in view: no catalog item."
    )
    # the rules about a selection follow the line that says there is one
    assert told[0].startswith(f"[App note]\n{lines}\nSELECTED NODES. In the Designer the page line may also say")
    assert told[1].endswith("Page: the catalog; in view: no catalog item.") and "SELECTED" not in told[1]


def test_a_catalog_or_dashboard_reading_is_answered_and_recorded_as_a_chat_with_its_flag(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([
        json.dumps({"kind": "catalog", "confidence": 0.85, "follow": True, "profile": True, "reason": "-"}),
        json.dumps({"kind": "dashboard", "confidence": 0.85, "follow": True, "profile": True, "reason": "-"}),
        json.dumps({"kind": "catalog", "confidence": 0.5, "reason": "-"}),
        json.dumps({"kind": "dashboard", "confidence": 0.5, "reason": "-"}),
    ])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    answers, states = [], []
    for _ in range(4):
        body = {"message": "what data do we have on sales?", "has_flow": True, "steps_addable": True}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text
        answers.append(response.json())
        with get_db_context() as db:
            states.append(json.loads(record.own_row(db, 1, response.json()["record_id"]).state_json))

    flags = [
        (a["verdict"], a["catalog"], a["dashboard"], a["data_question"], a["follow"], a["profile"]) for a in answers
    ]
    assert flags == [
        ("chat", True, False, False, False, False),
        ("chat", False, True, False, False, False),
        ("chat", False, False, False, False, False),
        ("chat", False, False, False, False, False),
    ]
    assert [(s["catalog"], s["dashboard"]) for s in states] == [(True, False), (False, True), (False, False), (False, False)]


def test_a_node_reading_is_answered_as_a_chat_with_its_flag_only_when_very_sure(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([
        json.dumps({"kind": "node", "confidence": 0.9, "follow": True, "profile": True, "reason": "-"}),
        json.dumps({"kind": "node", "confidence": 0.7, "reason": "-"}),
        json.dumps({"kind": "build", "confidence": 0.9, "reason": "-"}),
    ])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    answers, states = [], []
    for _ in range(3):
        body = {"message": "create a custom node that trims text", "has_flow": True, "steps_addable": True}
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text
        answers.append(response.json())
        with get_db_context() as db:
            states.append(json.loads(record.own_row(db, 1, response.json()["record_id"]).state_json))

    assert [(a["verdict"], a["node"], a["dashboard"], a["catalog"], a["follow"]) for a in answers] == [
        ("chat", True, False, False, True),
        ("chat", False, False, False, False),
        ("agent", False, False, False, False),
    ]
    assert [s["node"] for s in states] == [True, False, False]


def test_the_apps_question_about_a_custom_node_reaches_the_router_when_values_may_not_go(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([json.dumps({"kind": "node", "confidence": 0.9, "reason": "-"})])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    body = {
        "message": "yes please",
        "has_flow": False,
        "send_values": False,
        "history": [
            {"role": "user", "content": "create a custom node that trims text"},
            {"role": "assistant", "content": "A reply that may quote a value."},
            {"role": "assistant", "content": "I asked whether to build this as a custom node."},
        ],
    }
    response = authed_client.post("/ai/route", json=body)

    assert response.status_code == 200, response.text
    assert response.json()["node"] is True
    told = [m.content for m in model.calls[0][1:]]
    assert "I asked whether to build this as a custom node." in told
    assert "A reply that may quote a value." not in told


def test_a_reply_that_may_not_go_still_counts_as_a_chat_before_the_message(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    model = ScriptedProvider([_said("chat")] * 2)
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    reply = {"role": "assistant", "content": "Use to_integer on the 5,817 rows instead."}
    for history in ([reply], []):
        body = {"message": "fix that step", "has_flow": True, "send_values": False, "history": history}
        assert authed_client.post("/ai/route", json=body).status_code == 200

    withheld, first = model.calls
    assert not any("5,817" in m.content for m in withheld)
    assert ("CONVERSATION RULE" in withheld[0].content, "CONVERSATION RULE" in first[0].content) == (True, False)


def test_on_a_server_with_no_flow_a_custom_node_request_and_a_yes_to_the_offer_are_still_read_as_node(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    node = json.dumps({"kind": "node", "confidence": 0.9, "reason": "-"})
    model = ScriptedProvider([node, node])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    asked = authed_client.post(
        "/ai/route", json={"message": "create a custom node that trims text", "has_flow": False}
    )
    confirmed = authed_client.post(
        "/ai/route",
        json={
            "message": "yes",
            "has_flow": False,
            "history": [
                {"role": "user", "content": "create a custom node that trims text"},
                {"role": "assistant", "content": "I asked whether to build this as a custom node."},
            ],
        },
    )

    for response in (asked, confirmed):
        assert response.status_code == 200, response.text
        assert (response.json()["verdict"], response.json()["node"]) == ("chat", True)
    # a bare yes after the offer is no build-shaped reply, so the model is asked, not the fast path
    assert len(model.calls) == 2
    assert "I asked whether to build this as a custom node." in [m.content for m in model.calls[1][1:]]


def test_the_router_is_told_whether_steps_can_be_added_to_the_open_flow(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedProvider([_said("chat")] * 4)
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    for has_flow, addable in ((True, True), (True, False), (True, None), (False, False)):
        body: dict[str, Any] = {"message": "how many rows come out of this filter", "has_flow": has_flow}
        if addable is not None:
            body["steps_addable"] = addable
        response = authed_client.post("/ai/route", json=body)
        assert response.status_code == 200, response.text

    told = [messages[-2].content.split("\n")[1] for messages in model.calls]
    # only the line that says steps cannot be added is followed by the rule about it
    assert ["STEPS RULE." in messages[-2].content for messages in model.calls] == [False, True, False, False]

    assert told == [
        "Context: a flow is open; tables in the chat's context: 0; steps can be added to the flow.",
        "Context: a flow is open; tables in the chat's context: 0; steps cannot be added to the flow here.",
        "Context: a flow is open; tables in the chat's context: 0.",
        "Context: no flow is open; tables in the chat's context: 0.",
    ]


def test_undo_is_answered_only_on_the_designer_with_a_flow_open(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    def kind(confidence: float = 0.9, **body: Any) -> str:
        reply = json.dumps({"kind": "undo", "confidence": confidence, "follow": False, "reason": "-"})
        monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: ScriptedProvider([reply]))
        answer = authed_client.post("/ai/route", json={"message": "undo that", **body}).json()
        assert answer["verdict"] == "chat"
        return answer["kind"]

    assert kind(has_flow=True) == "undo"
    assert kind(has_flow=True, page={"name": "designer"}) == "undo"
    assert kind(has_flow=True, page={"name": "nodeDesigner"}) == "chat"
    assert kind(has_flow=False) == "chat" and kind() == "chat"
    assert kind(confidence=0.4, has_flow=True) == "chat"


def test_a_run_and_a_mode_change_are_answered_only_on_the_designer_with_a_flow_open(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    def answered(
        kind: str, mode: str | None, confidence: float = 0.9, model: str = "openai", **body: Any
    ) -> tuple[str, str | None]:
        reply = json.dumps({"kind": kind, "confidence": confidence, "follow": False, "mode": mode, "reason": "-"})
        provider = ScriptedProvider([reply])
        provider.name = model
        monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: provider)
        answer = authed_client.post("/ai/route", json={"message": "run the flow", **body}).json()
        assert answer["verdict"] == ("agent" if kind == "build" else "chat")
        return answer["kind"], answer["execution_mode"]

    assert answered("run", None, has_flow=True) == ("run", None)
    assert answered("run", "development", has_flow=True, page={"name": "designer"}) == ("run", "Development")
    assert answered("mode", "performance", has_flow=True) == ("mode", "Performance")
    # a mode change that names no mode, and either kind where the browser cannot carry it out
    assert answered("mode", None, has_flow=True) == ("chat", None)
    for kind in ("run", "mode"):
        assert answered(kind, "development", has_flow=True, page={"name": "nodeDesigner"}) == ("chat", None)
        assert answered(kind, "development", has_flow=False) == ("chat", None)
        assert answered(kind, "development") == ("chat", None)
        assert answered(kind, "development", confidence=0.4, has_flow=True) == ("chat", None)
        # the on-device model is not given the rule, so a run it answers anyway is none
        assert answered(kind, "development", model="local", has_flow=True) == ("chat", None)
    # the mode is no part of any other answer
    assert answered("build", "development", has_flow=True) == ("build", None)


def test_the_router_reads_which_flow_a_reply_was_about_and_what_was_taken_back_with_values_off(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    model = ScriptedProvider([_said("chat")])
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_k: model)
    staged = {"role": "assistant", "content": "I staged a change to the flow.", "values": False}
    history = [{**staged, "elsewhere": "Old sales"}, {**staged, "undone": True}]

    response = authed_client.post("/ai/route", json={"message": "and now?", "history": history, "has_flow": True})

    assert response.status_code == 200, response.text
    first, second = [m.content for m in model.calls[0][1:-2]]
    assert 'another flow, "Old sales"' in first and "took it back; it is not in the flow" in second
    assert record.read(1, response.json()["record_id"])["sent"]["level"] == "nothing"


@pytest.mark.parametrize("name", ["local", "openai"])
def test_the_record_holds_the_message_as_the_model_was_given_it(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """The on-device window is too small for a pasted list, so the message goes without its middle there."""
    from flowfile_core.ai.local_model import manager

    monkeypatch.setattr(manager, "get_ctx_size", lambda: 13_000)
    provider = ScriptedProvider([_said("build")])
    provider.name = name
    monkeypatch.setattr(routes_module, "resolve", lambda *_a, **_kw: provider)
    message = "Clean this list: " + "row, " * 1_900 + "and add it as a step."

    response = authed_client.post("/ai/route", json={"message": message, "has_flow": True})
    assert response.status_code == 200, response.text

    kept = record.read(1, response.json()["record_id"])
    went = provider.calls[0][-1].content
    assert kept["request"]["message"] == went
    assert ("(The middle of this message is left out.)" in went) is (name == "local")
    assert (went == message) is (name == "openai")
