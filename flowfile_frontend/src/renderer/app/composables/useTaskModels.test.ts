import { describe, expect, it, vi } from "vitest";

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

import { SEMANTIC_ASK_SURFACE, useTaskModels } from "./useTaskModels";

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
