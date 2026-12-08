"""On a shared server only an administrator points a provider at an address, and never at a metadata one."""

import http.server
import json
import threading

import pytest

from flowfile_core.ai.credentials import get_provider_credential
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context

_COMPLETION = {
    "id": "chatcmpl-stub",
    "object": "chat.completion",
    "created": 0,
    "model": "gpt-4o-mini",
    "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
    "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
}


@pytest.fixture
def stub():
    """An OpenAI-compatible endpoint on loopback that records every path it is asked."""
    # litellm sets os.environ on its first import: make that on the main thread, not a request's.
    import litellm  # noqa: F401

    asked = []

    class _Completions(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            asked.append(self.path)
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            body = json.dumps(_COMPLETION).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), _Completions)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/v1", asked
    server.shutdown()
    server.server_close()


def test_only_an_admin_points_a_provider_at_an_address(client_for, users, stub):
    url, asked = stub
    alice, admin = client_for("alice"), client_for("admin")
    try:
        assert alice.post("/ai/providers/openai", json={"api_key": "sk-alice", "api_base": url}).status_code == 422
        assert alice.post("/ai/providers/openai", json={"api_key": "sk-alice"}).status_code == 200
        with get_db_context() as db:
            get_provider_credential(db, users["alice"].id, "openai").api_base = url
            db.commit()
        ping = alice.post("/ai/providers/openai/test").json()
        assert ping["ok"] is False and "administrator" in ping["error"]
        assert asked == []

        metadata = {"api_key": "sk-admin", "api_base": "http://169.254.169.254/v1"}
        assert admin.post("/ai/providers/openai", json=metadata).status_code == 422
        own = {"api_key": "sk-admin", "api_base": url, "default_model": "gpt-4o-mini"}
        assert admin.post("/ai/providers/openai", json=own).status_code == 200
        assert admin.post("/ai/providers/openai/test").json() == {"ok": True, "error": None}
        assert asked == ["/v1/chat/completions"]

        assert alice.post("/ai/local-model/stop").status_code == 403
    finally:
        with get_db_context() as db:
            db.query(db_models.AiProviderCredential).filter(
                db_models.AiProviderCredential.user_id.in_([users["alice"].id, users["admin"].id])
            ).delete(synchronize_session=False)
            db.commit()
