import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => {
  class AiDisabledError extends Error {}
  return {
    AiDisabledError,
    fetchNextNodeSuggestions: vi.fn(),
    fetchJoinKeySuggestions: vi.fn(),
    fetchAiProviders: vi.fn(),
  };
});

vi.mock("../api/ai.api", () => ({
  AiDisabledError: mocks.AiDisabledError,
  AiStreamHttpError: class extends Error {},
  fetchNextNodeSuggestions: mocks.fetchNextNodeSuggestions,
  fetchJoinKeySuggestions: mocks.fetchJoinKeySuggestions,
  fetchAiProviders: mocks.fetchAiProviders,
  routeMessage: vi.fn(),
  streamChat: vi.fn(),
  streamGenerateDocumentation: vi.fn(),
  streamInlineAction: vi.fn(),
  streamLineageQuestion: vi.fn(),
  streamRunFailureExplanation: vi.fn(),
}));
vi.mock("../api/flow.api", () => ({ FlowApi: {} }));
vi.mock("axios", () => ({ default: { post: vi.fn() } }));
vi.mock("../views/AiSettingsView/api", () => ({ fetchAiDataPolicy: vi.fn(async () => true) }));
vi.mock("../views/AiSettingsView/localModelApi", () => ({
  LOCAL_PROVIDER_ID: "local",
  fetchLocalModelStatus: vi.fn(async () => null),
  selectLocalModel: vi.fn(),
  generateFlow: vi.fn(),
  isGenerateFlowFailure: () => false,
}));
vi.mock("../services/aiDiffClient", () => ({ acceptDiff: vi.fn() }));
vi.mock("./ai-store-persistence", () => ({
  highestPersistedMessageId: () => 0,
  loadPersistedAiState: () => ({ messages: [] }),
  persistAiState: vi.fn(),
  loadPersistedAiSettings: () => null,
  persistAiSettings: vi.fn(),
}));
vi.mock("./ai-agent-store", () => ({ useAiAgentStore: () => ({}) }));
vi.mock("./editor-store", () => ({ useEditorStore: () => ({ isAiOpen: false }) }));
vi.mock("./flow-store", () => ({ useFlowStore: () => ({ flowId: 1, vueFlowInstance: null }) }));
vi.mock("./node-store", () => ({ useNodeStore: () => ({}) }));

import { useAiAutocompleteStore } from "./ai-autocomplete-store";
import { useAiGhostNodeStore } from "./ai-ghost-node-store";
import { useAiStore } from "./ai-store";

const anchor = { upstreamNodeId: "3", screenX: 0, screenY: 0, nodeX: 0, nodeY: 0 };

describe("one AI-is-off flag", () => {
  beforeEach(() => {
    setActivePinia(createPinia());
  });

  it("a 503 on one surface shows on every surface, and the next answer clears it", async () => {
    const drawer = useAiStore();
    mocks.fetchNextNodeSuggestions.mockRejectedValue(new mocks.AiDisabledError());
    await useAiGhostNodeStore().requestSuggestions({ flowId: 1, upstreamNodeId: 3 }, anchor);
    expect(drawer.aiDisabled).toBe(true);

    mocks.fetchJoinKeySuggestions.mockResolvedValue({ suggestions: [] });
    await useAiAutocompleteStore().getJoinKeySuggestions({
      flowId: 1,
      leftNodeId: 1,
      rightNodeId: 2,
    });
    expect(drawer.aiDisabled).toBe(false);
  });
});
