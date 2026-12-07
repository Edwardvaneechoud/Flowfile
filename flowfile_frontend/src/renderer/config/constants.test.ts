// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from "vitest";

const setTag = (content: string | null) => {
  document.head.querySelector('meta[name="flowfile-base-path"]')?.remove();
  if (content === null) return;
  const meta = document.createElement("meta");
  meta.name = "flowfile-base-path";
  meta.content = content;
  document.head.appendChild(meta);
};

const load = async () => {
  vi.resetModules();
  return await import("./constants");
};

afterEach(() => {
  setTag(null);
  delete (window as { __TAURI_INTERNALS__?: unknown }).__TAURI_INTERNALS__;
});

describe("the addresses built from the origin", () => {
  it("are <origin>/api/ without a base path", async () => {
    const { flowfileCorebaseURL, gaOAuthCallbackUrl } = await load();

    expect(flowfileCorebaseURL).toBe(`${window.location.origin}/api/`);
    expect(gaOAuthCallbackUrl).toBe(`${window.location.origin}/api/ga_connections/oauth/callback`);
  });

  it("carry the base path behind a reverse proxy under a sub-path", async () => {
    setTag("/proxy/flowfile");

    const { flowfileCorebaseURL, gaOAuthCallbackUrl } = await load();

    expect(flowfileCorebaseURL).toBe(`${window.location.origin}/proxy/flowfile/api/`);
    expect(gaOAuthCallbackUrl).toBe(
      `${window.location.origin}/proxy/flowfile/api/ga_connections/oauth/callback`,
    );
  });

  it("leave the desktop's local core alone", async () => {
    setTag("/proxy/flowfile");
    (window as { __TAURI_INTERNALS__?: unknown }).__TAURI_INTERNALS__ = {};

    const { flowfileCorebaseURL, gaOAuthCallbackUrl } = await load();

    expect(flowfileCorebaseURL).toBe("http://127.0.0.1:63578/");
    expect(gaOAuthCallbackUrl).toBe("http://localhost:63578/ga_connections/oauth/callback");
  });
});
