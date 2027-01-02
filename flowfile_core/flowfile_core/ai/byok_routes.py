"""HTTP routes for BYOK provider credentials.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. All
endpoints require an authenticated user via
``Depends(get_current_active_user)``. The feature-flag dependency
sits on the parent ``ai_router``; it's intentionally not enforced
per-route here so each route module stays independently testable.

Saving and testing a key are held to who may use AI on a server
(``policy.require_ai_allowed``); listing the caller's providers and deleting
their own key are not, so a person the policy leaves out can still remove it.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from flowfile_core.ai import policy
from flowfile_core.ai.byok import (
    detect_env_fallback,
    from_extension,
    get_configured_provider,
    offered_by_server,
    own_credential,
    server_provider,
    uses_own,
)
from flowfile_core.ai.call import within_policy
from flowfile_core.ai.credentials import (
    ProviderCredentialInput,
    ProviderCredentialPublic,
    ProviderListItem,
    ProviderTestResult,
    delete_provider_credential,
    list_provider_credentials,
    to_public,
    update_test_status,
    upsert_provider_credential,
)
from flowfile_core.ai.policy import require_ai_allowed
from flowfile_core.ai.providers import PROVIDERS, Message, UnknownProviderError, list_supported_providers
from flowfile_core.ai.providers.endpoints import api_base_refusal
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.sharing import require_admin_when_shared, sharing_enabled
from flowfile_core.database.connection import get_db

router = APIRouter()

TEST_PING_MAX_TOKENS = 64


def _ensure_known_provider(name: str) -> None:
    if name not in PROVIDERS:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown provider {name!r}; supported: {list_supported_providers()}",
        )


@router.get("/providers", response_model=list[ProviderListItem], tags=["ai"])
def get_providers(
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> list[ProviderListItem]:
    """List all supported providers, enriched with the caller's BYOK state.

    Each entry carries class-level metadata (default model, surface map,
    capability flags) plus a ``status`` of ``configured`` (row + key, or
    Ollama row), ``server`` (no key of the caller's own answers, and the
    server offers the provider to everyone), ``env_fallback`` (a recognised
    env var is set), or ``unconfigured`` (none of them). The credential
    snapshot is included when a row exists. ``allowed`` and
    ``allowed_models`` say what the server's AI policy lets the provider
    answer with (any model when the list is empty). For ``server`` the
    ``default_model`` and ``served_models`` are those of the provider the
    server offers, never its key or address. ``from_extension`` is true for
    a provider the server's extension provides.
    """
    user_creds = {c.provider: c for c in list_provider_credentials(db, current_user.id)}
    own_keys = policy.personal_keys(current_user, db)
    items: list[ProviderListItem] = []
    for name in list_supported_providers():
        cls = PROVIDERS[name]
        cred = user_creds.get(name)
        served = None
        if own_keys and uses_own(cred, name):
            status = "configured"
        elif (served := server_provider(db, name, with_key=False)) is not None:
            status = "server"
        elif detect_env_fallback(name):
            status = "env_fallback"
        else:
            status = "unconfigured"
        items.append(
            ProviderListItem(
                provider=name,
                supports_tools=cls.supports_tools,
                supports_streaming=cls.supports_streaming,
                default_model=(served.default_model if served else None) or cls.default_model,
                surfaces=dict(cls.surface_models),
                status=status,
                credential=to_public(cred) if cred is not None else None,
                allowed=policy.provider_allowed(name, db),
                allowed_models=policy.allowed_models(name, db),
                served_models=list(served.models) if served else [],
                from_extension=from_extension(name),
            )
        )
    return items


@router.post(
    "/providers/{name}",
    response_model=ProviderCredentialPublic,
    tags=["ai"],
    dependencies=[Depends(require_ai_allowed)],
)
def upsert_provider(
    name: str,
    payload: ProviderCredentialInput,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> ProviderCredentialPublic:
    """Create or update the caller's credential for ``name``.

    Idempotent on the natural key ``(user_id, provider)``. The Pydantic
    validator already rejects ``api_key`` + ``clear_api_key`` together;
    this handler doesn't need to re-check.

    Where sharing is on, only an administrator sets an ``api_base`` (422
    otherwise), and it must not resolve to a link-local or metadata address;
    only an administrator sets ``for_everyone`` (422 otherwise), which offers
    the row to every person on the server who has no key of their own; and a
    person whose own key the server's policy leaves unused is refused (403).
    Off a server ``for_everyone`` is ignored.
    """
    _ensure_known_provider(name)
    if not policy.personal_keys(current_user, db):
        raise HTTPException(status_code=403, detail=policy.PERSONAL_KEYS_OFF)
    if payload.for_everyone is not None:
        if not sharing_enabled():
            payload = payload.model_copy(update={"for_everyone": None})
        else:
            require_admin_when_shared(
                current_user,
                "On a shared server only an administrator can offer a provider to everyone.",
                status_code=422,
            )
    if payload.api_base and sharing_enabled():
        require_admin_when_shared(
            current_user, "On a shared server only an administrator can set a provider's address.", status_code=422
        )
        refusal = api_base_refusal(payload.api_base)
        if refusal is not None:
            raise HTTPException(status_code=422, detail=refusal)
    cred = upsert_provider_credential(db, current_user.id, name, payload)
    return to_public(cred)


@router.delete("/providers/{name}", status_code=204, tags=["ai"])
def remove_provider(
    name: str,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Delete the caller's credential and any owned secret atomically.

    Returns 404 if no row exists. Does not affect env-var fallback —
    deleting a credential whose key was unset just removes the row.
    """
    _ensure_known_provider(name)
    delete_provider_credential(db, current_user.id, name)


@router.post(
    "/providers/{name}/test",
    response_model=ProviderTestResult,
    tags=["ai"],
    dependencies=[Depends(require_ai_allowed)],
)
async def test_provider(
    name: str,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> ProviderTestResult:
    """Live-test the caller's credential by issuing a short chat ping.

    On success persists ``last_tested_at + last_test_status="ok"``; on
    failure persists ``last_test_status="error"`` with the exception message
    (truncated). Non-2xx HTTP statuses are still returned as ``200`` with
    ``ok=false`` so the UI can render the error inline rather than handling
    fetch errors specially.
    """
    _ensure_known_provider(name)
    not_allowed = policy.refusal(name, None, db)
    if not_allowed is not None:
        return ProviderTestResult(ok=False, error=not_allowed)
    try:
        provider = get_configured_provider(db, current_user.id, name)
        provider = within_policy(db, current_user.id, name, provider, model=None, surface=None)
    except UnknownProviderError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001 — surface any setup failure to the UI
        result = ProviderTestResult(ok=False, error=str(exc))
        _note_own_test(db, current_user.id, name, ok=False, error=result.error)
        return result

    try:
        await provider.chat(
            messages=[Message(role="user", content="Reply with the single word: ok")],
            max_tokens=TEST_PING_MAX_TOKENS,
        )
        ok, error = True, None
    except Exception as exc:  # noqa: BLE001 — provider-side errors surfaced to UI
        ok, error = False, str(exc)[:512]

    _note_own_test(db, current_user.id, name, ok=ok, error=error)
    return ProviderTestResult(ok=ok, error=error)


def _note_own_test(db: Session, user_id: int, name: str, *, ok: bool, error: str | None) -> None:
    """Keep a test's outcome on the caller's own row, unless the provider the server offers answered in its place."""
    cred = own_credential(db, user_id, name)
    if cred is not None and (uses_own(cred, name) or not offered_by_server(db, name)):
        update_test_status(db, cred.id, ok=ok, error=error)


__all__ = ["router"]
