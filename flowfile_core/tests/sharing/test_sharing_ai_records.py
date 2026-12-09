"""Where sharing is on no AI place writes a record: a chat answer leaves no row and carries no record id."""

import pytest

from flowfile_core.ai import chat_routes
from flowfile_core.ai.providers.base import StreamChunk
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask


class _Provider:
    name = "fake"
    model = "fake-model"
    supports_tools = True
    supports_streaming = True

    def stream(self, messages, **kwargs):
        async def chunks():
            yield StreamChunk(content_delta="hello")
            yield StreamChunk(finish_reason="stop")

        return chunks()


@pytest.fixture
def ai_on():
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    yield
    FEATURE_FLAG_AI.set(original)


def test_a_chat_answer_on_a_shared_server_writes_no_record(client_for, users, ai_on, monkeypatch):
    monkeypatch.setattr(chat_routes, "resolve", lambda *args, **kwargs: _Provider())
    alice = client_for("alice")

    answer = alice.post("/ai/chat/stream", json={"messages": [{"role": "user", "content": "Which city sold most?"}]})

    assert answer.status_code == 200, answer.text
    assert 'event: done\ndata: {"finish_reason": "stop"}' in answer.text
    with get_db_context() as db:
        assert db.query(AssistantTask).filter_by(owner_id=users["alice"].id).count() == 0
