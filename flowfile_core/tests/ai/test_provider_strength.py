"""The strength of every provider's default agent model, stated here: a changed default changes which canvas path its
users take, so it should make someone look."""

from flowfile_core.ai.providers.registry import PROVIDERS
from flowfile_core.ai.providers.strength import strength_of

AGENT_DEFAULTS = {
    "anthropic": ("claude-haiku-4-5", "small"),
    "openai": ("gpt-6-luna", "strong"),
    "google": ("gemini-2.5-flash", "small"),
    "groq": ("qwen/qwen3-coder-30b-a3b-instruct", "small"),
    "openrouter": ("qwen/qwen3.6-35b-a3b", "small"),
    "ollama": ("qwen3.5:9b", "small"),
}


def test_every_providers_default_agent_model_has_the_strength_stated_here():
    found = {}
    for name, cls in PROVIDERS.items():
        model = cls.surface_models.get("agent_staged", cls.default_model)
        found[name] = (model, strength_of(name, model))

    assert found == AGENT_DEFAULTS
