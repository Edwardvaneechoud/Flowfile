import { describe, expect, it, vi } from "vitest";

vi.mock("../../../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  LOCAL_PROVIDER_LABEL: "On-device AI",
}));

import { modelLine } from "./modelLine";

describe("modelLine", () => {
  it("drops a leading provider from the model name", () => {
    expect(modelLine({ provider: "openai", model: "openai/gpt-6-luna" })).toBe(
      "Answered by gpt-6-luna (OpenAI)",
    );
  });

  it("names a provider without a product name, or without a model, as it is", () => {
    expect(modelLine({ provider: "acme", model: "m-1" })).toBe("Answered by m-1 (acme)");
    expect(modelLine({ provider: "openai", model: null })).toBe("Answered by OpenAI");
  });

  it("keeps a name another provider's prefix does not match", () => {
    expect(modelLine({ provider: "openrouter", model: "meta/llama-4" })).toBe(
      "Answered by meta/llama-4 (OpenRouter)",
    );
  });
});
