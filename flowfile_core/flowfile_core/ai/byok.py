"""BYOK runtime seam — load credentials and instantiate a Provider.

This is the module downstream callers use when they need a
configured :class:`~flowfile_core.ai.providers.base.Provider` for a
given ``(user, provider, surface)`` triple. Kept separate from
:mod:`flowfile_core.ai.credentials` so the credential CRUD layer
stays ``litellm``-import-free (``import flowfile_core.ai.credentials``
doesn't trigger any provider-class import; this module does).

Resolution order for the model passed to ``provider_factory``
(list-aware so OpenRouter / Groq users can curate several free
models per credential and still get sensible per-surface defaults):

1. Explicit ``model=`` argument (caller knows best — chat-drawer per-request
   overrides land here).
2. The credential row's ``default_model`` (user-configured override).
3. The provider class' ``surface_models[surface]`` if it appears in the
   user's curated ``models`` list (so per-surface routing still wins when the
   user has explicitly opted into the routed model).
4. Otherwise, the first entry of the user's curated ``models`` list (so a
   surface call doesn't silently fall back to the class default when the
   user has expressed a preference).
5. The provider class' ``surface_models[surface]`` (existing fallback).
6. The provider class' ``default_model`` (terminal fallback).

When no credential row exists for the user, ``get_configured_provider``
falls through to ``provider_factory(name)`` with no ``api_key`` /
``api_base``. ``litellm`` then picks up env vars like ``ANTHROPIC_API_KEY``
on its own — :func:`detect_env_fallback` exists so the
``GET /ai/providers`` route can surface that distinction in the UI.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field

from sqlalchemy.orm import Session

from flowfile_core.ai import policy
from flowfile_core.ai.credentials import (
    decode_models,
    decrypt_api_key,
    get_provider_credential,
    server_credential,
)
from flowfile_core.ai.providers import (
    LOCAL_PROVIDER_ID,
    PROVIDERS,
    LocalProvider,
    Provider,
    provider_factory,
)
from flowfile_core.auth.sharing import sharing_enabled
from flowfile_core.database import models as db_models
from shared import server_extension

logger = logging.getLogger(__name__)

# Per-provider env-var names that ``litellm`` reads when no api_key is passed.
# Ollama is always considered "available" (no key required) — surface it as
# ``configured`` only when the user has saved a row (otherwise ``unconfigured``
# pending the user pointing us at their local server).
_PROVIDER_ENV_VARS: dict[str, tuple[str, ...]] = {
    "anthropic": ("ANTHROPIC_API_KEY",),
    "openai": ("OPENAI_API_KEY",),
    "google": ("GEMINI_API_KEY", "GOOGLE_API_KEY"),
    "groq": ("GROQ_API_KEY",),
    "openrouter": ("OPENROUTER_API_KEY",),
    "ollama": (),  # no key required; falls into ``unconfigured`` until row saved.
}

_ADMIN_SETS_ADDRESS = "On a shared server only an administrator sets a provider's address."


class ProviderNotConfiguredError(RuntimeError):
    """Raised when no credential row exists and no env-var fallback is available.

    Also raised, with its own ``message`` (kept as ``.message``), for a stored ``api_base`` this server will not use.
    """

    def __init__(self, provider: str, message: str | None = None) -> None:
        super().__init__(
            message
            or (
                f"Provider {provider!r} is not configured. Save an API key via "
                f"POST /ai/providers/{provider} or set the appropriate env var."
            )
        )
        self.provider = provider
        self.message = message


def detect_env_fallback(provider: str) -> bool:
    """True iff a recognised env var is set for ``provider``.

    Used by ``GET /ai/providers`` to distinguish ``env_fallback`` from
    ``unconfigured`` so the UI can show the user "we'll fall back to your
    ANTHROPIC_API_KEY env var if you don't save a key here".
    """
    env_vars = _PROVIDER_ENV_VARS.get(provider, ())
    return any(os.environ.get(name) for name in env_vars)


@dataclass(frozen=True)
class ServerProvider:
    """A provider as a server offers it to everyone on it: the key its administrator saved for everyone, or the one
    its extension answers. Never stored when it comes from the extension, and its key is out of ``repr``."""

    api_key: str | None = field(default=None, repr=False)
    api_base: str | None = None
    default_model: str | None = None
    models: list[str] = field(default_factory=list)


def server_provider(db: Session, provider: str, *, with_key: bool = True) -> ServerProvider | None:
    """The provider this server offers everyone, or ``None``: what its extension answers (``ai_provider``), else the
    row an administrator saved for everyone. ``None`` where sharing is off. ``with_key=False`` leaves a saved row's
    key unopened, for a caller that only says what is offered."""
    if not sharing_enabled():
        return None
    answered = server_extension.call("ai_provider", provider)
    if isinstance(answered, dict):
        models = answered.get("models")
        return ServerProvider(
            api_key=answered.get("api_key") or None,
            api_base=answered.get("api_base") or None,
            default_model=answered.get("default_model") or None,
            models=[str(m) for m in models] if isinstance(models, list) else [],
        )
    if answered is not None:
        logger.error("The server extension's provider %s is not a mapping; it is not offered", provider)
        return None
    row = server_credential(db, provider)
    if row is None:
        return None
    return ServerProvider(
        api_key=decrypt_api_key(db, row) if with_key else None,
        api_base=row.api_base,
        default_model=row.default_model,
        models=decode_models(row) or [],
    )


def from_extension(provider: str) -> bool:
    """Whether the server's extension provides ``provider`` to everyone here, rather than a row saved on it."""
    return sharing_enabled() and isinstance(server_extension.call("ai_provider", provider), dict)


def offered_by_server(db: Session, provider: str) -> bool:
    """Whether this server offers ``provider`` to everyone on it, told without opening its key."""
    if not sharing_enabled():
        return False
    if server_extension.defines("ai_provider") and server_extension.call("ai_provider", provider) is not None:
        return True
    return server_credential(db, provider) is not None


def uses_own(cred: db_models.AiProviderCredential | None, provider: str) -> bool:
    """Whether a person's own row is what answers: one with a key, or any row for Ollama."""
    return cred is not None and (cred.api_key_secret_id is not None or provider == "ollama")


def own_credential(db: Session, user_id: int, provider: str) -> db_models.AiProviderCredential | None:
    """The person's own row, or ``None`` where the server's policy leaves personal keys unused."""
    if not policy.personal_keys(db.get(db_models.User, user_id), db):
        return None
    return get_provider_credential(db, user_id, provider)


def get_configured_provider(
    db: Session,
    user_id: int,
    provider: str,
    *,
    surface: str | None = None,
    model: str | None = None,
) -> Provider:
    """Load BYOK credentials and return a configured :class:`Provider`.

    Falls back to ``provider_factory(provider)`` (no key, no base) if no
    credential row exists — ``litellm`` will pick up env vars like
    ``ANTHROPIC_API_KEY`` on its own. Ollama needs no key but typically
    needs an ``api_base``; if neither a row nor a default base is set on
    the class, the call will fail when ``litellm`` actually dials out.

    Raises :class:`ProviderNotConfiguredError` only when the provider is
    completely unset — no row, no env var, and not Ollama. The vast
    majority of well-configured calls return cleanly without ever raising.
    Where sharing is on it also raises for a stored ``api_base`` whose owner
    is not an administrator, before the key is decrypted, and for a caller who
    is not one when no address is stored and the class default would be used
    (Ollama's, on the server itself).

    Where sharing is on, a person whose own row does not answer (no row, a row
    without a key, or personal keys left unused by the server's policy) is
    answered through the provider the server offers everyone
    (:func:`server_provider`), whole: its key, its address and its models.
    """
    # Local pseudo-provider: no BYOK row, no key, no env var. The base URL is
    # the live llama-server port, resolved lazily inside ``LocalProvider.stream``
    # on first call (so this stays sync/non-blocking). Kept out of ``PROVIDERS``
    # so it never appears in the BYOK credential routes.
    if provider == LOCAL_PROVIDER_ID:
        return LocalProvider(model=model)

    cred = own_credential(db, user_id, provider)
    served = None if uses_own(cred, provider) else server_provider(db, provider)

    api_key: str | None = None
    api_base: str | None = None
    resolved_model = model
    default_model: str | None = None
    curated: list[str] = []

    cls = PROVIDERS.get(provider)

    if served is not None:
        # the server's provider answers whole: its key, its address and its models
        cred = None
        api_key, api_base = served.api_key, served.api_base
        default_model, curated = served.default_model, served.models
    else:
        stored_base = cred.api_base if cred is not None else None
        if not stored_base and cls is not None and cls.default_api_base and sharing_enabled():
            caller = db.get(db_models.User, user_id)
            if caller is None or not caller.is_admin:
                raise ProviderNotConfiguredError(provider, _ADMIN_SETS_ADDRESS)

        if cred is not None:
            if cred.api_base and sharing_enabled():
                owner = db.get(db_models.User, cred.user_id)
                if owner is None or not owner.is_admin:
                    raise ProviderNotConfiguredError(
                        provider,
                        f"{_ADMIN_SETS_ADDRESS} Delete {provider} in AI settings and add it again without an address.",
                    )
            api_key = decrypt_api_key(db, cred)
            api_base = cred.api_base
            default_model = cred.default_model
            curated = decode_models(cred) or []

    if resolved_model is None and default_model is not None:
        resolved_model = default_model
    if resolved_model is None and curated:
        surface_route = cls.surface_models.get(surface) if (cls is not None and surface is not None) else None
        resolved_model = surface_route if surface_route is not None and surface_route in curated else curated[0]

    has_env_fallback = detect_env_fallback(provider)
    has_default_base = cls is not None and cls.default_api_base is not None
    if cred is None and served is None and not has_env_fallback and not has_default_base and provider != "ollama":
        raise ProviderNotConfiguredError(provider)

    # When ``resolved_model`` is set we pass it explicitly; otherwise let
    # ``provider_factory`` resolve via the surface map.
    surface_for_factory = surface if resolved_model is None else None

    return provider_factory(
        provider,
        model=resolved_model,
        surface=surface_for_factory,
        api_key=api_key,
        api_base=api_base,
    )


__all__ = [
    "ProviderNotConfiguredError",
    "ServerProvider",
    "detect_env_fallback",
    "from_extension",
    "get_configured_provider",
    "offered_by_server",
    "own_credential",
    "server_provider",
    "uses_own",
]
