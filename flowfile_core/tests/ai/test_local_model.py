"""Tests for the on-demand local LLM runtime (manager + LocalProvider + routes).

Pure-unit: no network, no real ``llama-server``. Download / extract / model
write are monkeypatched so the install orchestration (skip logic, progress
events, GGUF verify) is exercised without touching the network or spawning a
subprocess.
"""

from __future__ import annotations

import signal

import pytest
from fastapi.routing import iter_route_contexts

from flowfile_core.ai.local_model import manager
from flowfile_core.ai.providers.base import Provider
from flowfile_core.ai.providers.local import LocalProvider


@pytest.fixture
def _tmp_storage(tmp_path, monkeypatch):  # type: ignore[no-untyped-def]
    """Point ``storage.base_directory`` at tmp_path and ensure no server lingers."""
    from shared.storage_config import storage

    original = storage._base_dir
    storage._base_dir = tmp_path
    manager.stop()
    manager._install_progress = None
    try:
        yield tmp_path
    finally:
        manager.stop()
        manager._install_progress = None
        storage._base_dir = original


# Platform / asset mapping                                                    #


@pytest.mark.parametrize(
    ("plat", "machine", "suffix"),
    [
        ("darwin", "arm64", "bin-macos-arm64.tar.gz"),
        ("darwin", "x86_64", "bin-macos-x64.tar.gz"),
        ("linux", "x86_64", "bin-ubuntu-x64.tar.gz"),
        ("linux", "aarch64", "bin-ubuntu-arm64.tar.gz"),
        ("win32", "AMD64", "bin-win-cpu-x64.zip"),
        ("win32", "ARM64", "bin-win-cpu-arm64.zip"),
    ],
)
def test_asset_for_maps_platform(monkeypatch, plat, machine, suffix):  # type: ignore[no-untyped-def]
    monkeypatch.setattr(manager.sys, "platform", plat)
    monkeypatch.setattr(manager.platform, "machine", lambda: machine)
    asset = manager.asset_for()
    assert asset is not None
    assert asset.endswith(suffix)
    assert manager.LLAMACPP_BUILD in asset


def test_asset_for_unsupported_platform(monkeypatch):  # type: ignore[no-untyped-def]
    monkeypatch.setattr(manager.sys, "platform", "sunos")
    monkeypatch.setattr(manager.platform, "machine", lambda: "sparc")
    assert manager.asset_for() is None
    assert manager.is_available() is False


def test_status_not_installed(_tmp_storage):  # type: ignore[no-untyped-def]
    st = manager.status()
    assert st["selected_model_id"] == manager.DEFAULT_MODEL_ID
    assert st["installed"] is False
    assert st["running"] is False
    assert st["any_model_installed"] is False
    assert st["install_dir"].endswith("local_model")
    # The catalog is surfaced for the UI picker; nothing installed yet, so
    # the legacy (Qwen2.5) entries are hidden from the install list.
    ids = {m["id"] for m in st["models"]}
    assert ids == {mid for mid, spec in manager.MODELS.items() if not spec.legacy}
    assert all(m["installed"] is False for m in st["models"])
    assert all(m["legacy"] is False for m in st["models"])
    assert st["ctx_size_max"] == manager.MODELS[manager.DEFAULT_MODEL_ID].max_ctx


def test_extract_archive_preserves_symlinks(tmp_path):  # type: ignore[no-untyped-def]
    """Regression: llama.cpp tarballs ship version-alias symlinks the binary
    dlopens via @rpath. The extractor must recreate them (flattened to basename
    targets), not drop them — dropping caused 'llama-server exited during
    startup' (dyld: Library not loaded)."""
    import io
    import tarfile

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        real = b"\x00" * 32
        info = tarfile.TarInfo(name="build/bin/libllama.0.0.9305.dylib")
        info.size = len(real)
        tf.addfile(info, io.BytesIO(real))
        # Version-alias symlink (target is a sibling, possibly path-qualified).
        link = tarfile.TarInfo(name="build/bin/libllama.0.dylib")
        link.type = tarfile.SYMTYPE
        link.linkname = "libllama.0.0.9305.dylib"
        tf.addfile(link)

    manager._extract_archive("llama-bxxxx-bin-macos-arm64.tar.gz", buf.getvalue(), tmp_path)

    alias = tmp_path / "libllama.0.dylib"
    assert alias.is_symlink(), "version-alias symlink was not recreated"
    assert (tmp_path / "libllama.0.0.9305.dylib").exists()
    # Flattened to basename so it resolves as a sibling.
    import os

    assert os.readlink(alias) == "libllama.0.0.9305.dylib"
    assert alias.resolve().exists()


# Install orchestration (monkeypatched I/O)                                   #


def _fake_install_io(monkeypatch) -> dict[str, int]:  # type: ignore[no-untyped-def]
    """Replace the three network/IO seams; track how often each ran."""
    calls = {"download_bytes": 0, "extract": 0, "download_model": 0}

    def fake_download_bytes(url, on_progress, phase):  # type: ignore[no-untyped-def]
        calls["download_bytes"] += 1
        on_progress({"phase": phase, "received": 10, "total": 10})
        return b"fake-archive"

    def fake_extract(asset, data, dest_dir):  # type: ignore[no-untyped-def]
        calls["extract"] += 1
        manager._binary_path().write_bytes(b"#!/bin/sh\n")

    def fake_download_model(url, dest, on_progress, phase):  # type: ignore[no-untyped-def]
        calls["download_model"] += 1
        on_progress({"phase": phase, "received": 1, "total": 1})
        dest.write_bytes(b"GGUF" + b"\x00" * 1_200_000)

    monkeypatch.setattr(manager, "_download_bytes", fake_download_bytes)
    monkeypatch.setattr(manager, "_extract_archive", fake_extract)
    monkeypatch.setattr(manager, "_download_to_file", fake_download_model)
    monkeypatch.setattr(manager, "asset_for", lambda: f"llama-{manager.LLAMACPP_BUILD}-bin-macos-arm64.tar.gz")
    return calls


def test_install_downloads_and_verifies(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    calls = _fake_install_io(monkeypatch)
    events: list[dict] = []
    path = manager.install(on_progress=events.append)
    assert path == str(manager._binary_path())
    assert manager.is_installed() is True
    assert manager.status()["installed"] is True
    phases = [e["phase"] for e in events]
    assert "downloading_binary" in phases
    assert "downloading_model" in phases
    assert phases[-1] == "done"
    assert calls == {"download_bytes": 1, "extract": 1, "download_model": 1}


def test_install_is_idempotent(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    calls = _fake_install_io(monkeypatch)
    manager.install()
    manager.install()  # both components present → no re-download
    assert calls == {"download_bytes": 1, "extract": 1, "download_model": 1}


def test_install_unsupported_platform_raises(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    monkeypatch.setattr(manager, "asset_for", lambda: None)
    with pytest.raises(manager.UnsupportedPlatform):
        manager.install()


def test_install_rejects_bad_gguf_header(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    _fake_install_io(monkeypatch)

    def bad_model(url, dest, on_progress, phase):  # type: ignore[no-untyped-def]
        dest.write_bytes(b"NOTG" + b"\x00" * 1_200_000)

    monkeypatch.setattr(manager, "_download_to_file", bad_model)
    with pytest.raises(manager.LocalModelError, match="GGUF"):
        manager.install()
    assert manager._model_path(manager.DEFAULT_MODEL_ID).exists() is False


# Provider                                                                    #


def test_local_provider_config():
    p = LocalProvider(api_base="http://127.0.0.1:1234/v1", api_key="sk-local")
    assert p.name == "local"
    assert p.model == f"openai/{manager.DEFAULT_MODEL_ID}"
    assert p.model == "openai/qwen3.5-4b"
    assert p.api_base == "http://127.0.0.1:1234/v1"
    assert p.supports_tools is False
    assert isinstance(p, Provider)


# Catalog                                                                      #


def test_catalog_default_is_qwen35_4b_and_no_llama():
    # Llama-3.2-3B was dropped (poor flow generation); Qwen3.5 4B is the
    # recommended default the one-click setup installs. The Qwen2.5 entries
    # stay as legacy so an existing download is still served and deletable.
    assert manager.DEFAULT_MODEL_ID == "qwen3.5-4b"
    assert manager.DEFAULT_MODEL_ID in manager.MODELS
    assert manager.MODELS[manager.DEFAULT_MODEL_ID].legacy is False
    assert "llama-3.2-3b" not in manager.MODELS
    assert all("llama" not in mid for mid in manager.MODELS)
    current = [mid for mid, spec in manager.MODELS.items() if not spec.legacy]
    assert current == ["qwen3.5-2b", "qwen3.5-4b", "qwen3.5-9b"]
    legacy = [mid for mid, spec in manager.MODELS.items() if spec.legacy]
    assert legacy == ["qwen2.5-coder-1.5b", "qwen2.5-coder-3b", "qwen2.5-7b"]
    # Current entries first, so the UI lists the new models before the old.
    assert list(manager.MODELS) == current + legacy
    for spec in manager.MODELS.values():
        assert spec.file.lower().endswith("q4_k_m.gguf"), spec.id


# Context-window sidecar                                                       #


def test_ctx_size_clamps_and_persists(_tmp_storage):  # type: ignore[no-untyped-def]
    # Below the floor → clamped up; above the ceiling (the selected model's
    # ``max_ctx``) → clamped down; both round-trip through the sidecar.
    max_ctx = manager.max_ctx_size()
    assert max_ctx == manager.MODELS[manager.DEFAULT_MODEL_ID].max_ctx
    assert manager.set_ctx_size(10) == manager._MIN_CTX_SIZE
    assert manager.get_ctx_size() == manager._MIN_CTX_SIZE
    assert manager.set_ctx_size(10_000_000) == max_ctx
    assert manager.get_ctx_size() == max_ctx
    mid = (manager._MIN_CTX_SIZE + max_ctx) // 2
    assert manager.set_ctx_size(mid) == mid
    assert manager.get_ctx_size() == mid


def test_ctx_size_garbage_sidecar_falls_back(_tmp_storage):  # type: ignore[no-untyped-def]
    manager._engine_dir().mkdir(parents=True, exist_ok=True)
    manager._ctx_path().write_text("not-a-number", encoding="utf-8")
    assert manager.get_ctx_size() == manager._DEFAULT_CTX_SIZE


# Boot-lock: status() must stay responsive during a (blocking) cold boot       #


def test_status_responsive_during_boot(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    """``ensure_running`` runs the blocking ``_spawn`` OUTSIDE ``_lock`` so a
    concurrent ``status()`` / ``is_running()`` poll returns immediately instead
    of hanging for the whole health-check window."""
    import threading
    import time

    # Pretend the runtime is installed so ensure_running reaches _spawn.
    monkeypatch.setattr(manager, "is_installed", lambda *a, **k: True)

    release = threading.Event()
    spawned: list[bool] = []

    class _FakeProc:
        def poll(self):  # type: ignore[no-untyped-def]
            return None  # still alive

    def fake_spawn(binary, model, model_id):  # type: ignore[no-untyped-def]
        spawned.append(True)
        release.wait(timeout=5)  # block like a slow health poll would
        return manager._RunningServer(proc=_FakeProc(), port=12345, model_id=model_id)  # type: ignore[arg-type]

    monkeypatch.setattr(manager, "_spawn", fake_spawn)

    boot = threading.Thread(target=manager.ensure_running)
    boot.start()
    try:
        # Wait until the boot thread is parked inside _spawn (holding _boot_lock,
        # NOT _lock).
        for _ in range(500):
            if spawned:
                break
            time.sleep(0.005)
        assert spawned, "boot did not reach _spawn"

        # These take _lock; with the fix they must not block on the boot.
        start = time.monotonic()
        assert manager.is_running() is False  # _server not assigned until spawn returns
        manager.status()
        assert time.monotonic() - start < 1.0, "status() blocked on the cold boot"
    finally:
        release.set()
        boot.join(timeout=5)
    # After spawn returns the server is recorded.
    assert manager.running_model_id() == manager.DEFAULT_MODEL_ID


def test_set_active_model_recycles_running_server(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    """Switching the active model stops a server running a different one."""
    killed: list[object] = []
    monkeypatch.setattr(manager, "_model_installed", lambda mid: True)
    monkeypatch.setattr(manager, "_kill_proc", lambda proc: killed.append(proc))

    other = manager._RunningServer(proc=object(), port=1, model_id="qwen2.5-coder-1.5b")  # type: ignore[arg-type]
    manager._server = other
    try:
        manager.set_active_model("qwen2.5-coder-3b")
        assert manager.get_selected_model_id() == "qwen2.5-coder-3b"
        assert killed == [other.proc]
        assert manager._server is None
    finally:
        manager._server = None


# _spawn failure diagnostics                                                  #


@pytest.mark.skipif(
    not hasattr(signal, "SIGKILL"),
    reason="POSIX signal decoding; Windows has no SIGKILL and returncode is never negative",
)
def test_describe_exit_decodes_posix_signals():
    assert "SIGKILL" in manager._describe_exit(-int(signal.SIGKILL))
    assert "out of memory" in manager._describe_exit(-int(signal.SIGKILL))
    assert "SIGILL" in manager._describe_exit(-int(signal.SIGILL))


def test_describe_exit_decodes_127_and_plain_codes():
    assert "libgomp" in manager._describe_exit(127)
    assert manager._describe_exit(1) == "exit code 1"


def test_describe_exit_falls_back_for_unknown_signal_numbers():
    assert manager._describe_exit(-999) == "killed by signal 999"


def test_spawn_reports_exit_code_with_empty_stderr(monkeypatch):  # type: ignore[no-untyped-def]
    """A clean non-zero exit with no captured stderr still names the code, instead
    of the old opaque '(no error output captured)'."""

    class _DeadProc:
        def poll(self):  # type: ignore[no-untyped-def]
            return 1  # exited 1, wrote nothing to stderr

    monkeypatch.setattr(manager, "_free_port", lambda: 12345)
    monkeypatch.setattr(manager.subprocess, "Popen", lambda *a, **k: _DeadProc())

    with pytest.raises(manager.LocalModelError, match="exit code 1"):
        manager._spawn(manager.Path("llama-server"), manager.Path("m.gguf"), "qwen2.5-coder-3b")


def test_spawn_names_unavailable_stderr_capture(monkeypatch):  # type: ignore[no-untyped-def]
    """A read-only temp dir disables capture; the failure says so rather than
    silently hiding the real error."""

    class _DeadProc:
        def poll(self):  # type: ignore[no-untyped-def]
            return 1

    def no_tmp(*a, **k):  # type: ignore[no-untyped-def]
        raise OSError("read-only file system")

    monkeypatch.setattr(manager, "_free_port", lambda: 12345)
    monkeypatch.setattr(manager.tempfile, "TemporaryFile", no_tmp)
    monkeypatch.setattr(manager.subprocess, "Popen", lambda *a, **k: _DeadProc())

    with pytest.raises(manager.LocalModelError, match="stderr capture unavailable"):
        manager._spawn(manager.Path("llama-server"), manager.Path("m.gguf"), "qwen2.5-coder-3b")


# Provider unification — local resolvable on read-only surfaces               #


def test_is_resolvable_provider():
    from flowfile_core.ai.providers import is_resolvable_provider

    assert is_resolvable_provider("local") is True
    assert is_resolvable_provider("anthropic") is True
    assert is_resolvable_provider("nope") is False
    assert is_resolvable_provider(None) is False


def test_local_not_in_byok_providers():
    # Local must stay OUT of the BYOK registry so it never pollutes the
    # credential list / upsert / test routes.
    from flowfile_core.ai.providers import PROVIDERS

    assert "local" not in PROVIDERS


def test_get_configured_provider_returns_local_without_db():
    # The local branch returns before any DB / credential access, so a None db
    # is fine — proving local needs no BYOK row, key, or env var.
    from flowfile_core.ai.byok import get_configured_provider

    p = get_configured_provider(None, 0, "local", surface="explain")  # type: ignore[arg-type]
    assert isinstance(p, LocalProvider)
    assert p.supports_tools is False


# Route registration                                                          #


def test_local_model_routes_registered():
    import flowfile_core.ai.routes as ai_routes

    paths = {getattr(r, "path", "") for r in iter_route_contexts(ai_routes.router.routes)}
    for expected in (
        "/local-model/status",
        "/local-model/install",
        "/local-model/select",
        "/local-model/start",
        "/local-model/stop",
        "/local-model",
        # Flow generation is now a provider-agnostic surface, not local-only.
        "/generate",
    ):
        assert expected in paths, f"{expected} not registered ({sorted(paths)})"
    # Local chat + local-only generate are gone — local rides /ai/chat/stream
    # and /ai/generate like any other provider.
    assert "/local-model/chat" not in paths
    assert "/local-model/generate" not in paths


def test_start_route_maps_boot_failure_to_503(monkeypatch):  # type: ignore[no-untyped-def]
    """A failed boot (``LocalModelError``) surfaces as 503, matching the
    mapping in ``generate_routes`` for the same failure (was 500)."""
    import asyncio

    from fastapi import HTTPException

    from flowfile_core.ai import local_model_routes

    def boom() -> str:
        raise manager.LocalModelError("boot failed")

    monkeypatch.setattr(manager, "ensure_running", boom)
    with pytest.raises(HTTPException) as ei:
        asyncio.run(local_model_routes.local_model_start(current_user=object()))
    assert ei.value.status_code == 503


def test_start_and_install_are_refused_where_the_policy_rules_the_model_out(monkeypatch):  # type: ignore[no-untyped-def]
    """A server whose policy leaves out ``local`` neither downloads nor boots it, for an administrator too; stopping
    and deleting one that is there stay open."""
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from flowfile_core.ai import local_model_routes
    from flowfile_core.auth.jwt import get_current_active_user
    from shared.tests import toy_server_extension

    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    providers = ["openai"]
    toy_server_extension.use(monkeypatch, SimpleNamespace(ai_policy=lambda: {"providers": providers}))
    done: list[str] = []
    monkeypatch.setattr(manager, "is_available", lambda: True)
    monkeypatch.setattr(manager, "ensure_running", lambda: done.append("start"))
    monkeypatch.setattr(manager, "install", lambda **_: done.append("install"))
    monkeypatch.setattr(manager, "stop", lambda: done.append("stop"))
    monkeypatch.setattr(manager, "status", dict)
    app = FastAPI()
    app.include_router(local_model_routes.router)
    app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=1, is_admin=True)
    client = TestClient(app)

    for path in ("/local-model/start", "/local-model/install"):
        refused = client.post(path)
        assert (refused.status_code, refused.json()["detail"]) == (
            403,
            "This server does not allow the on-device model. It allows: openai.",
        )
    assert client.post("/local-model/stop").status_code == 200
    assert done == ["stop"]

    providers.append("local")
    assert client.post("/local-model/start").status_code == 200
    assert client.post("/local-model/install").status_code == 200
    assert done == ["stop", "start", "install"]


# Per-model context + legacy entries                                          #


def test_ctx_size_clamps_to_the_selected_models_window(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    """A Qwen3.5 pick allows a larger window than the legacy Qwen2.5 pick; the
    persisted value is re-clamped on read, so switching to a smaller-window
    model never boots the server past what it supports."""
    monkeypatch.setattr(manager, "_model_installed", lambda mid: True)
    manager.set_selected_model_id("qwen3.5-4b")
    assert manager.max_ctx_size() == 131072
    assert manager.set_ctx_size(65536) == 65536
    assert manager.get_ctx_size() == 65536

    manager.set_selected_model_id("qwen2.5-coder-3b")
    assert manager.max_ctx_size() == 32768
    assert manager.get_ctx_size() == 32768  # same sidecar, re-clamped
    assert manager.status()["ctx_size_max"] == 32768
    assert manager.set_ctx_size(40000) == 32768


class _Unlinkable:
    def __init__(self, mid: str, sink: list[str]) -> None:
        self.mid, self.sink = mid, sink

    def unlink(self, missing_ok: bool = False) -> None:
        self.sink.append(self.mid)


def test_legacy_model_hidden_unless_installed(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    """A superseded entry is not offered for install, but an existing download
    stays visible, selectable and deletable (``installed_model_ids`` still
    walks it; per-model delete still resolves it)."""
    legacy = "qwen2.5-coder-3b"
    assert manager.MODELS[legacy].legacy is True
    assert legacy not in {m["id"] for m in manager.status()["models"]}

    installed = {legacy}
    monkeypatch.setattr(manager, "_model_installed", lambda mid: mid in installed)
    models = {m["id"]: m for m in manager.status()["models"]}
    assert legacy in models
    assert models[legacy]["legacy"] is True
    assert models[legacy]["installed"] is True
    assert "qwen2.5-7b" not in models  # the other legacy entries stay hidden
    assert manager.installed_model_ids() == [legacy]
    # Existing users keep their model: nothing else installed, so the legacy
    # download is what the server runs until they switch.
    assert manager.get_selected_model_id() == legacy

    manager.set_active_model(legacy)
    assert manager.get_selected_model_id() == legacy

    unlinked: list[str] = []
    monkeypatch.setattr(manager, "_model_path", lambda mid: _Unlinkable(mid, unlinked))
    manager.uninstall(legacy)
    assert unlinked == [legacy]


# _spawn arguments                                                             #


def _capture_spawn_cmd(monkeypatch, model_id: str) -> list[str]:  # type: ignore[no-untyped-def]
    captured: dict[str, list[str]] = {}

    class _Proc:
        def poll(self):  # type: ignore[no-untyped-def]
            return None

    def fake_popen(cmd, **_kwargs):  # type: ignore[no-untyped-def]
        captured["cmd"] = list(cmd)
        return _Proc()

    monkeypatch.setattr(manager, "_free_port", lambda: 12345)
    monkeypatch.setattr(manager.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(manager, "_health_ok", lambda port: True)
    server = manager._spawn(manager.Path("llama-server"), manager.Path("m.gguf"), model_id)
    assert server.model_id == model_id
    return captured["cmd"]


def test_spawn_turns_thinking_off_and_applies_model_sampling(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    """Thinking is disabled in one place for every surface (chat, Simple
    build, JSON) and the Qwen3.5 entries get Qwen's non-thinking sampling."""
    cmd = _capture_spawn_cmd(monkeypatch, "qwen3.5-4b")
    joined = " ".join(cmd)
    assert "--jinja" in cmd
    assert "--reasoning off" in joined
    assert "--reasoning-budget" not in cmd  # left Qwen3.5 reasoning on; see _spawn
    assert "--temp 0.7 --top-p 0.8 --top-k 20" in joined
    assert cmd.index("--ctx-size") < cmd.index("--jinja")


def test_spawn_legacy_model_gets_no_sampling_overrides(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    cmd = _capture_spawn_cmd(monkeypatch, "qwen2.5-coder-3b")
    assert "--jinja" in cmd  # harmless on a model without a thinking mode
    assert "--reasoning off" in " ".join(cmd)
    assert "--temp" not in cmd


# Install progress survives a page reload                                      #


def test_install_progress_observable_during_and_after(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    """``install_progress()`` (and ``status()["install"]``) shows the running
    install's latest event while it runs and its terminal event afterwards, so
    a reloaded page can re-attach instead of seeing "not installed"."""
    assert manager.install_progress() is None
    assert manager.status()["install"] is None

    _fake_install_io(monkeypatch)
    seen: list[dict] = []

    def observing_download(url, dest, on_progress, phase):  # type: ignore[no-untyped-def]
        on_progress({"phase": phase, "received": 5, "total": 10})
        seen.append(manager.status()["install"])
        dest.write_bytes(b"GGUF" + b"\x00" * 1_200_000)

    monkeypatch.setattr(manager, "_download_to_file", observing_download)
    manager.install()

    assert seen == [
        {
            "phase": "downloading_model",
            "received": 5,
            "total": 10,
            "model_id": manager.DEFAULT_MODEL_ID,
            "active": True,
        }
    ]
    final = manager.install_progress()
    assert final["phase"] == "done"
    assert final["active"] is False
    assert final["model_id"] == manager.DEFAULT_MODEL_ID


def test_install_progress_records_failure(_tmp_storage, monkeypatch):  # type: ignore[no-untyped-def]
    _fake_install_io(monkeypatch)

    def bad_model(url, dest, on_progress, phase):  # type: ignore[no-untyped-def]
        dest.write_bytes(b"NOTG" + b"\x00" * 1_200_000)

    monkeypatch.setattr(manager, "_download_to_file", bad_model)
    with pytest.raises(manager.LocalModelError):
        manager.install("qwen3.5-2b")
    final = manager.status()["install"]
    assert final["active"] is False
    assert final["phase"] == "error"
    assert final["model_id"] == "qwen3.5-2b"
    assert "GGUF" in final["error"]
