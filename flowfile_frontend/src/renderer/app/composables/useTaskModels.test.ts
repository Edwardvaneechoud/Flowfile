import { afterEach, describe, expect, it, vi } from "vitest";

const settings = vi.hoisted(() => ({
  providers: [
    { provider: "anthropic", status: "configured", surfaces: {}, defaultModel: "claude-x" },
    { provider: "local", status: "configured", surfaces: {}, defaultModel: "qwen-4b" },
  ],
  surfaceModels: {} as Record<string, { provider: string; model: string | null }>,
  selectedProvider: "anthropic",
  selectedModel: "claude-x",
  localModelStatus: { installed: true, selectedModelId: "qwen-4b" },
  ownPick: (surface: string) => settings.surfaceModels[surface] ?? null,
  modelsForProvider: () => [],
}));

vi.mock("../stores/ai-settings-store", () => ({ useAiSettingsStore: () => settings }));
vi.mock("../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  LOCAL_PROVIDER_LABEL: "On-device AI",
}));

import { SEMANTIC_ASK_SURFACE, SEMANTIC_SUGGEST_SURFACE, useTaskModels } from "./useTaskModels";

describe("useTaskModels - what a task row offers and says", () => {
  it("offers the Agent no on-device model, and every other task all providers", () => {
    const { providerOptionsFor } = useTaskModels();
    expect(providerOptionsFor("agent").map((o) => o.value)).toEqual(["anthropic"]);
    expect(providerOptionsFor("chat").map((o) => o.value)).toEqual(["anthropic", "local"]);
  });

  it("names the on-device model for a semantic task on Same as main while it is installed", () => {
    const { sameAsMainText } = useTaskModels();
    expect(sameAsMainText(SEMANTIC_ASK_SURFACE)).toBe("Uses qwen-4b on this computer");
    expect(sameAsMainText("chat")).toBeNull();
    settings.localModelStatus.installed = false;
    expect(sameAsMainText(SEMANTIC_ASK_SURFACE)).toBeNull();
    settings.localModelStatus.installed = true;
  });
});

describe("useTaskModels - under a server's policy", () => {
  const answers = { provider: "openai", model: null };
  const server = (more: object = {}) =>
    Object.assign(settings, {
      policy: { applies: true, setBy: null },
      localAllowed: false,
      isSetUp: (name: string) => name === "openai",
      resolveSurface: () => answers,
      ...more,
    });
  const KEPT = { providers: settings.providers, surfaceModels: {}, selectedProvider: "anthropic" };
  afterEach(() => Object.assign(settings, { ...KEPT, policy: undefined, localAllowed: undefined }));

  it("gives the two semantic tasks a provider that may answer, not the installed on-device model", () => {
    server();
    for (const surface of [SEMANTIC_ASK_SURFACE, SEMANTIC_SUGGEST_SURFACE]) {
      const plan = useTaskModels().plan(surface);
      expect(plan.send).toEqual({ provider: "openai" });
      expect(plan.follows).toBe(false);
    }
  });

  it("passes over a task's own pick that may not answer", () => {
    server({ surfaceModels: { [SEMANTIC_ASK_SURFACE]: { provider: "local", model: "qwen-4b" } } });
    expect(useTaskModels().plan(SEMANTIC_ASK_SURFACE).send).toEqual({ provider: "openai" });
  });

  it("still runs the on-device model where the policy allows it", () => {
    server({ localAllowed: true });
    expect(useTaskModels().plan(SEMANTIC_ASK_SURFACE)).toMatchObject({
      provider: "local",
      send: {},
    });
  });

  it("offers only what an extension's policy allows, by the product's name, and says whose key it is", () => {
    const openai = { provider: "openai", status: "server", surfaces: {}, defaultModel: "gpt" };
    server({
      policy: { applies: true, setBy: "the controller" },
      providers: [
        { ...openai, allowed: true, fromExtension: true },
        { ...openai, provider: "groq", allowed: false },
        { ...openai, provider: "google", status: "configured", credential: { forEveryone: true } },
      ],
      selectedProvider: "openai",
    });
    expect(useTaskModels().providerOptions.value.map((o) => o.label)).toEqual([
      "OpenAI (the controller's key)",
      "Google (this server's)",
    ]);
  });
});
