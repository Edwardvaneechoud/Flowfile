"""Where sharing is on, every ``/ai/assistant`` route answers 404 to a signed-in person and the sandbox runs nothing."""

import re

import pytest
from fastapi.routing import APIRoute, iter_route_contexts

from flowfile_core import main
from flowfile_core.assistant import sandbox
from flowfile_core.configs.settings import FEATURE_FLAG_AI

_BODY = {
    "question": "Which city sold the most?",
    "files": ["sales.csv"],
    "file": "sales.csv",
    "provider": "openai",
    "verdict": "right",
    "flow_id": 1,
    "text": "SELECT 1",
}
"""One body every assistant route reads as valid."""


@pytest.fixture
def ai_on():
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    yield
    FEATURE_FLAG_AI.set(original)


def _assistant_routes() -> list[tuple[str, str]]:
    """Every live ``/ai/assistant`` route by its mounted path (routers stay nested in ``app.routes``)."""
    return sorted(
        (method, route.path)
        for route in iter_route_contexts(main.app.routes)
        if isinstance(route.original_route, APIRoute) and route.path.startswith("/ai/assistant")
        for method in route.methods
    )


def test_every_assistant_route_answers_404_where_sharing_is_on_and_the_sandbox_runs_nothing(client_for, ai_on):
    alice = client_for("alice")
    routes = _assistant_routes()
    assert len(routes) >= 9

    for method, path in routes:
        url = re.sub(r"\{[^}]+\}", "00000000-0000-0000-0000-000000000000", path)
        response = alice.request(method, url, json=_BODY if method == "POST" else None)
        assert response.status_code == 404, (method, path, response.status_code, response.text[:200])
        assert response.json()["detail"] == "Not Found", (method, path, response.text[:200])

    refused = sandbox.run("import flowfile as ff\nanswer = ff.read_csv('sales.csv')\n", 1)
    assert refused.rows is None and "desktop only" in refused.refusal
