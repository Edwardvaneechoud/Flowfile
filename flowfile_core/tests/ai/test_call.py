"""The one call helper: which provider answers (``resolve``) and how it is asked (``ask_model``, ``ask_json``)."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import HTTPException

from flowfile_core.ai import call
from flowfile_core.ai.call import AiNotSetUp, ask_json, ask_model, resolve
from flowfile_core.ai.credentials import ProviderCredentialInput, upsert_provider_credential
from flowfile_core.ai.providers.base import ChatResponse, Message, Usage
from flowfile_core.ai.scheduler import RateLimitScheduler
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AiProviderCredential, Secret, User

_KEY_VARS = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY", "GROQ_API_KEY")


def _drop_credentials() -> None:
    with get_db_context() as db:
        creds = db.query(AiProviderCredential).all()
        secret_ids = [c.api_key_secret_id for c in creds if c.api_key_secret_id is not None]
        db.query(AiProviderCredential).delete()
        if secret_ids:
            db.query(Secret).filter(Secret.id.in_(secret_ids)).delete(synchronize_session=False)
        db.commit()


@pytest.fixture
def user_id(monkeypatch: pytest.MonkeyPatch) -> Iterator[int]:
    for name in (*_KEY_VARS, "OPENROUTER_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    with get_db_context() as db:
        found = db.query(User).filter_by(username="local_user").first().id
    _drop_credentials()
    yield found
    _drop_credentials()


class _Replies:
    """Answers each ``chat`` with the next reply and records how it was asked."""

    name = "fake"
    model = "fake-model"

    def __init__(self, *replies: str) -> None:
        self.replies = list(replies)
        self.calls: list[dict[str, Any]] = []

    async def chat(self, messages, tools=None, max_tokens=None, response_format=None, **kwargs):  # type: ignore[no-untyped-def]
        self.calls.append({"messages": list(messages), "response_format": response_format, **kwargs})
        usage = Usage(prompt_tokens=3, completion_tokens=2, total_tokens=5)
        return ChatResponse(model=self.model, content=self.replies.pop(0), usage=usage)


def test_resolve_takes_the_named_provider_else_a_configured_one_else_the_on_device_model(
    user_id: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(call, "_local_status", lambda: (False, True))
    with get_db_context() as db:
        with pytest.raises(AiNotSetUp) as nothing:
            resolve(db, user_id, provider=None, model=None, surface="cron")
        assert nothing.value.status_code == 409
        assert nothing.value.detail == {"code": "AI_NOT_SET_UP", "message": call.NOT_SET_UP, "local_available": True}
        with pytest.raises(HTTPException) as unknown:
            resolve(db, user_id, provider="imaginary", model=None, surface="cron")
        assert unknown.value.status_code == 404
        for named in ("anthropic", "local"):
            with pytest.raises(AiNotSetUp):
                resolve(db, user_id, provider=named, model=None, surface="cron")

        monkeypatch.setattr(call, "_local_status", lambda: (True, True))
        assert resolve(db, user_id, provider=None, model=None, surface="cron").name == "local"

        upsert_provider_credential(db, user_id, "ollama", ProviderCredentialInput(api_base="http://localhost:11434"))
        assert resolve(db, user_id, provider=None, model=None, surface="cron").name == "ollama"

        upsert_provider_credential(db, user_id, "groq", ProviderCredentialInput(api_key="gsk-test"))
        first = resolve(db, user_id, provider=None, model=None, surface="cron")
        assert (first.name, first.model) == ("groq", "groq/qwen/qwen3-coder-30b-a3b-instruct")
        named = resolve(db, user_id, provider="ollama", model="llama3", surface="cron")
        assert (named.name, named.model) == ("ollama", "ollama_chat/llama3")


@pytest.mark.asyncio
async def test_ask_model_waits_for_the_scheduler_and_names_the_surface_and_the_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FLOWFILE_AI_FAKE_RPM", "1")
    clock, waits = [0.0], []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)
        clock[0] += seconds

    scheduler = RateLimitScheduler(time_source=lambda: clock[0], sleep=sleep)
    monkeypatch.setattr(call, "default_scheduler", lambda: scheduler)
    provider, usage = _Replies("one", "two"), {}
    for _ in range(2):
        await ask_model(provider, [Message(role="user", content="hi")], surface="cron", user_id=7, usage=usage)
    assert waits == [60.0]
    assert [(c["surface"], c["user_id"]) for c in provider.calls] == [("cron", 7), ("cron", 7)]
    assert usage == {"calls": 2, "prompt_tokens": 6, "completion_tokens": 4, "total_tokens": 10, "cached_tokens": 0}


@pytest.mark.asyncio
async def test_ask_json_sends_one_repair_round_at_most() -> None:
    provider = _Replies('{"n": 1}', '{"n": 2}', '{"n": 3}')
    read: list[str] = []

    def repair(text: str) -> str:
        read.append(text)
        return "n must be 3."

    payload = await ask_json(provider, [Message(role="user", content="n?")], surface="cron", user_id=7, repair=repair)
    assert payload == {"n": 2}
    assert read == ['{"n": 1}'] and len(provider.calls) == 2
    second = provider.calls[1]["messages"]
    assert [(m.role, m.content) for m in second[-2:]] == [("assistant", '{"n": 1}'), ("user", "n must be 3.")]
    assert {c["response_format"]["type"] for c in provider.calls} == {"json_object"}


def test_a_request_naming_ollama_without_a_saved_row_is_not_set_up(user_id: int) -> None:
    with get_db_context() as db:
        with pytest.raises(AiNotSetUp) as refused:
            resolve(db, user_id, provider="ollama", model=None, surface="cron")
    assert refused.value.detail["code"] == "AI_NOT_SET_UP"


@pytest.mark.asyncio
async def test_on_a_shared_server_only_an_administrator_starts_the_on_device_model(
    user_id: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    from flowfile_core.ai.local_model import manager

    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    monkeypatch.setattr(call, "_local_status", lambda: (True, True))
    running = {"url": None}
    monkeypatch.setattr(manager, "is_running", lambda: running["url"] is not None)
    monkeypatch.setattr(manager, "running_url", lambda: running["url"])

    def boot() -> str:
        raise AssertionError("the on-device model was started")

    monkeypatch.setattr(manager, "ensure_running", boot)
    with get_db_context() as db:
        plain, admin = User(username="plain_on_device", is_admin=False), User(username="admin_on_device", is_admin=True)
        db.add_all([plain, admin])
        db.commit()
        plain_id, admin_id = plain.id, admin.id
    try:
        with get_db_context() as db:
            for named in (None, "local"):
                with pytest.raises(AiNotSetUp) as refused:
                    resolve(db, plain_id, provider=named, model=None, surface="cron")
                assert refused.value.local_available is False
            assert resolve(db, admin_id, provider=None, model=None, surface="cron").may_start is True

            running["url"] = "http://127.0.0.1:1/v1"
            provider = resolve(db, plain_id, provider="local", model=None, surface="cron")
        running["url"] = None
        with pytest.raises(manager.LocalModelError):
            await provider._ensure_ready()
    finally:
        with get_db_context() as db:
            db.query(User).filter(User.id.in_((plain_id, admin_id))).delete(synchronize_session=False)
            db.commit()
