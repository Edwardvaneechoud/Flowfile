"""How strong a model is, for the choices that differ by it: a short table of model families, nothing else.

``strong`` is a family that writes a whole flow script back in one answer; everything else is ``small``, a model
nobody listed included, and so is any model of the providers that run on the person's own machine. Only
``gpt-6-luna`` was measured on that path; the others are listed by tier: the providers' own picks for the agent
surface that hands a model everything in one call (Opus, Gemini 2.5 Pro) and Anthropic's default model one tier above
Haiku (Sonnet). A wrong listing costs at most two calls, since a script that does not build falls back to the stages.
A test states the strength of every provider's default agent model, so changing a default means looking here.
"""

from __future__ import annotations

from typing import Literal

Strength = Literal["strong", "small"]

STRONG_FAMILIES: tuple[str, ...] = ("gpt-6-luna", "claude-opus", "gemini-2.5-pro", "claude-sonnet")
ON_DEVICE_PROVIDERS: frozenset[str] = frozenset({"local", "ollama"})


def strength_of(provider_name: str | None, model: str | None) -> Strength:
    """``strong`` when the model's name (after its last ``/``, any case) starts with a listed family and the
    provider is not one that runs on the person's machine; ``small`` otherwise."""
    if (provider_name or "").lower() in ON_DEVICE_PROVIDERS:
        return "small"
    name = (model or "").rsplit("/", 1)[-1].lower()
    return "strong" if name.startswith(STRONG_FAMILIES) else "small"
