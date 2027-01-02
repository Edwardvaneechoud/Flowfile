import { createPinia, setActivePinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { AiProvider } from "../views/AiSettingsView/aiProviderTypes";

const mocks = vi.hoisted(() => {
  class AiDisabledError extends Error {}
  return {
    AiDisabledError,
    fetchNextNodeSuggestions: vi.fn(),
    fetchJoinKeySuggestions: vi.fn(),
    fetchAiProviders: vi.fn(async (): Promise<AiProvider[]> => []),
    fetchMyAiPolicy: vi.fn(async (): Promise<unknown> => ({ applies: false, mayUse: true })),
    loadPersistedAiState: vi.fn((): Record<string, unknown> => ({ messages: [] })),
    loadPersistedAiSettings: vi.fn((): Record<string, unknown> | null => null),
    persistAiSettings: vi.fn(),
    persistAiState: vi.fn(),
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
vi.mock("../views/AiSettingsView/api", () => ({
  fetchAiDataPolicy: vi.fn(async () => true),
  fetchMyAiPolicy: mocks.fetchMyAiPolicy,
}));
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
  loadPersistedAiState: mocks.loadPersistedAiState,
  persistAiState: mocks.persistAiState,
  loadPersistedAiSettings: mocks.loadPersistedAiSettings,
  persistAiSettings: mocks.persistAiSettings,
}));
vi.mock("./ai-agent-store", () => ({ useAiAgentStore: () => ({}) }));
vi.mock("./editor-store", () => ({ useEditorStore: () => ({ isAiOpen: false }) }));
vi.mock("./flow-store", () => ({ useFlowStore: () => ({ flowId: 1, vueFlowInstance: null }) }));
vi.mock("./node-store", () => ({ useNodeStore: () => ({}) }));

import { useAiAutocompleteStore } from "./ai-autocomplete-store";
import { useAiGhostNodeStore } from "./ai-ghost-node-store";
import { useAiSettingsStore } from "./ai-settings-store";
import { fetchLocalModelStatus } from "../views/AiSettingsView/localModelApi";
import type { LocalModelStatus } from "../views/AiSettingsView/localModelApi";

const anchor = { upstreamNodeId: "3", screenX: 0, screenY: 0, nodeX: 0, nodeY: 0 };

beforeEach(() => {
  setActivePinia(createPinia());
  mocks.fetchAiProviders.mockReset();
  mocks.fetchAiProviders.mockImplementation(async () => []);
  mocks.loadPersistedAiState.mockReset();
  mocks.loadPersistedAiState.mockImplementation(() => ({ messages: [] }));
  mocks.loadPersistedAiSettings.mockReset();
  mocks.loadPersistedAiSettings.mockImplementation(() => null);
  mocks.persistAiSettings.mockReset();
});

describe("one AI-is-off flag", () => {
  it("a 503 on one surface shows on every surface, and the next answer clears it", async () => {
    const settings = useAiSettingsStore();
    mocks.fetchNextNodeSuggestions.mockRejectedValue(new mocks.AiDisabledError());
    await useAiGhostNodeStore().requestSuggestions({ flowId: 1, upstreamNodeId: 3 }, anchor);
    expect(settings.aiDisabled).toBe(true);

    mocks.fetchJoinKeySuggestions.mockResolvedValue({ suggestions: [] });
    await useAiAutocompleteStore().getJoinKeySuggestions({
      flowId: 1,
      leftNodeId: 1,
      rightNodeId: 2,
    });
    expect(settings.aiDisabled).toBe(false);
  });
});

describe("useAiSettingsStore - split model tiers (resolveSurface)", () => {
  const _seed = (): ReturnType<typeof useAiSettingsStore> => {
    const store = useAiSettingsStore();
    store.providers = [
      {
        provider: "openrouter",
        supportsTools: true,
        supportsStreaming: true,
        defaultModel: "qwen/qwen3-coder",
        surfaces: { cron: "anthropic/claude-haiku-4.5" },
        status: "configured",
        credential: null,
      },
      {
        provider: "local",
        supportsTools: false,
        supportsStreaming: true,
        defaultModel: "qwen2.5-coder-3b",
        surfaces: {},
        status: "configured",
        credential: null,
      },
    ];
    store.setSelectedProvider("openrouter");
    return store;
  };

  it("routes every surface to the main selection when no task has its own model", () => {
    const store = _seed();
    store.setSelectedModel("anthropic/claude-opus-4.5");
    expect(store.resolveSurface("ghost_node")).toEqual({
      provider: "openrouter",
      model: "anthropic/claude-opus-4.5",
    });
    expect(store.resolveSurface("cron")).toEqual({
      provider: "openrouter",
      model: "anthropic/claude-opus-4.5",
    });
  });

  it("a model picked for one task wins for that task only", () => {
    const store = _seed();
    store.setSurfaceModel("chart", { provider: "local", model: null });
    expect(store.resolveSurface("chart")).toEqual({ provider: "local", model: null });
    expect(store.resolveSurface("ghost_node").provider).toBe("openrouter");
    store.setSurfaceModel("chart", null);
    expect(store.resolveSurface("chart").provider).toBe("openrouter");
  });

  it("a task's pick of a provider that is not set up falls back to the main pick, then the first set up", () => {
    const store = _seed();
    store.setSurfaceModel("node_code", { provider: "anthropic", model: "claude-x" });
    expect(store.resolveSurface("node_code")).toEqual({
      provider: "openrouter",
      model: store.selectedModel,
    });

    store.setSelectedProvider("groq");
    expect(store.resolveSurface("node_code")).toEqual({ provider: "openrouter", model: null });
  });

  it("a pick of the on-device model never becomes another provider when no local model is listed", () => {
    const store = _seed();
    store.setSelectedProvider("local");
    store.setSurfaceModel("chart", { provider: "local", model: null });
    store.applyLocalModelStatus(null);
    expect(store.providers.map((p) => p.provider)).toEqual(["openrouter"]);
    expect(store.requestFor("chat").provider).toBe("local");
    expect(store.requestFor("chart").provider).toBe("local");

    store.setSelectedProvider("openrouter");
    expect(store.requestFor("chart").provider).toBe("local");
  });

  it("the Agent's own pick of the on-device model is ignored for the main pick", () => {
    const store = _seed();
    store.setSurfaceModel("agent", { provider: "local", model: null });
    expect(store.ownPick("agent")).toBeNull();
    expect(store.resolveSurface("agent").provider).toBe("openrouter");
    store.setSurfaceModel("chat", { provider: "local", model: null });
    expect(store.resolveSurface("chat").provider).toBe("local");
  });

  it("changing the main provider leaves a task's own pick intact", () => {
    const store = _seed();
    store.setSurfaceModel("cron", { provider: "local", model: null });
    store.setSelectedProvider("openrouter");
    expect(store.resolveSurface("cron").provider).toBe("local");
  });

  it("modelsForProvider unions the curated list with the default, deduped", () => {
    const store = useAiSettingsStore();
    store.providers = [
      {
        provider: "openrouter",
        supportsTools: true,
        supportsStreaming: true,
        defaultModel: "qwen/qwen3-coder",
        surfaces: {},
        status: "configured",
        credential: {
          provider: "openrouter",
          hasKey: true,
          apiBase: null,
          defaultModel: "anthropic/claude-sonnet-4.6",
          models: ["moonshotai/kimi-k2:free", "anthropic/claude-sonnet-4.6"],
          lastTestedAt: null,
          lastTestStatus: null,
          lastTestError: null,
          createdAt: null,
          updatedAt: null,
        },
      },
    ];
    expect(store.modelsForProvider("openrouter")).toEqual([
      "moonshotai/kimi-k2:free",
      "anthropic/claude-sonnet-4.6",
    ]);
    expect(store.modelsForProvider("missing")).toEqual([]);
    expect(store.modelsForProvider(null)).toEqual([]);
  });
});

describe("useAiSettingsStore - device-wide settings hydration", () => {
  // Provider/model, the simple tier and the agent toggles are preferences,
  // not conversation state: they hydrate from the settings bucket, fall
  // back to the legacy per-flow fields exactly once (migration), and are
  // written to the settings bucket — never the flow blob.
  it("prefers the settings bucket over legacy per-flow fields", () => {
    mocks.loadPersistedAiState.mockImplementation(() => ({
      messages: [],
      selectedProvider: "anthropic",
      selectedModel: "legacy-model",
      autoPromote: null,
      selectedAgentSurface: "agent_complex",
      verifyPlanCompletion: false,
    }));
    mocks.loadPersistedAiSettings.mockImplementation(() => ({
      selectedProvider: "openai",
      selectedModel: "gpt-5",
      splitModels: true,
      simpleProvider: "groq",
      simpleModel: null,
      selectedAgentSurface: "agent_staged",
      verifyPlanCompletion: true,
    }));
    const store = useAiSettingsStore();
    expect(store.selectedProvider).toBe("openai");
    expect(store.selectedModel).toBe("gpt-5");
    // The old simple tier is carried over as the two tasks' own picks.
    expect(store.resolveSurface("cron")).toEqual({ provider: "groq", model: null });
    expect(store.resolveSurface("settings_autocomplete").provider).toBe("groq");
    expect(store.selectedAgentSurface).toBe("agent_staged");
    expect(store.verifyPlanCompletion).toBe(true);
    // Saved once so the carry-over happens exactly once.
    expect(mocks.persistAiSettings).toHaveBeenCalledTimes(1);
  });

  it("migrates legacy per-flow settings into the bucket once when it is missing", () => {
    mocks.loadPersistedAiState.mockImplementation(() => ({
      messages: [],
      selectedProvider: "groq",
      selectedModel: "llama",
      autoPromote: null,
      selectedAgentSurface: "agent_complex",
      verifyPlanCompletion: true,
    }));
    const store = useAiSettingsStore();
    expect(store.selectedProvider).toBe("groq");
    expect(store.selectedModel).toBe("llama");
    expect(store.selectedAgentSurface).toBe("agent_complex");
    expect(store.verifyPlanCompletion).toBe(true);
    expect(mocks.persistAiSettings).toHaveBeenCalledTimes(1);
    expect(mocks.persistAiSettings).toHaveBeenCalledWith(
      expect.objectContaining({
        selectedProvider: "groq",
        selectedModel: "llama",
        selectedAgentSurface: "agent_complex",
        verifyPlanCompletion: true,
      }),
    );
  });

  it("uses the defaults without a migration write on a fresh install", () => {
    const store = useAiSettingsStore();
    expect(store.selectedProvider).toBeNull();
    expect(store.selectedAgentSurface).toBe("agent_staged");
    expect(store.verifyPlanCompletion).toBe(false);
    expect(mocks.persistAiSettings).not.toHaveBeenCalled();
  });

  it("drops a Live pick saved before staging became the default, once, with a notice", () => {
    const saved = { selectedProvider: null, selectedModel: null, verifyPlanCompletion: null };
    mocks.loadPersistedAiSettings.mockImplementation(() => ({
      ...saved,
      selectedAgentSurface: "agent_live",
      simpleBuildOutput: null,
    }));
    const store = useAiSettingsStore();
    expect(store.selectedAgentSurface).toBe("agent_staged");
    expect(store.liveResetNotice).toBe(true);
    expect(mocks.persistAiSettings).toHaveBeenCalledTimes(1);
    expect(mocks.persistAiSettings).toHaveBeenCalledWith(
      expect.objectContaining({ selectedAgentSurface: "agent_staged", liveChosen: false }),
    );

    setActivePinia(createPinia());
    mocks.persistAiSettings.mockClear();
    mocks.loadPersistedAiSettings.mockImplementation(() => ({
      ...saved,
      selectedAgentSurface: "agent_live",
      liveChosen: true,
      simpleBuildOutput: null,
    }));
    const chosen = useAiSettingsStore();
    expect(chosen.selectedAgentSurface).toBe("agent_live");
    expect(chosen.liveResetNotice).toBe(false);
    expect(mocks.persistAiSettings).not.toHaveBeenCalled();
  });
});

describe("useAiSettingsStore - aiDisabled", () => {
  it("flags aiDisabled when the providers endpoint answers the disabled contract", async () => {
    mocks.fetchAiProviders.mockRejectedValue(new mocks.AiDisabledError());
    const store = useAiSettingsStore();
    await store.loadProviders();
    expect(store.aiDisabled).toBe(true);
    expect(store.providers).toEqual([]);

    // An admin flips the flag back on → the next successful load clears it.
    mocks.fetchAiProviders.mockResolvedValue([]);
    await store.loadProviders();
    expect(store.aiDisabled).toBe(false);
  });

  it("leaves aiDisabled false on an ordinary network failure", async () => {
    mocks.fetchAiProviders.mockRejectedValue(new Error("boom"));
    const store = useAiSettingsStore();
    await store.loadProviders();
    expect(store.aiDisabled).toBe(false);
  });
});

describe("useAiSettingsStore - loadProviders resets a saved model the provider no longer offers", () => {
  const _openrouter = (models: string[] | null): AiProvider => ({
    provider: "openrouter",
    supportsTools: true,
    supportsStreaming: true,
    defaultModel: "qwen/qwen3.6-35b-a3b",
    surfaces: {},
    status: "configured" as const,
    credential:
      models === null
        ? null
        : {
            provider: "openrouter",
            hasKey: true,
            apiBase: null,
            defaultModel: null,
            models,
            lastTestedAt: null,
            lastTestStatus: null,
            lastTestError: null,
            createdAt: null,
            updatedAt: null,
          },
  });

  it("replaces a stale class default saved by an older build with the current default", async () => {
    mocks.loadPersistedAiSettings.mockImplementation(() => ({
      selectedProvider: "openrouter",
      selectedModel: "meta-llama/llama-3.3-70b-instruct",
      splitModels: true,
      simpleProvider: "openrouter",
      simpleModel: "qwen/qwen3-coder-30b-a3b-instruct",
    }));
    mocks.fetchAiProviders.mockResolvedValue([_openrouter(null)]);
    const store = useAiSettingsStore();
    expect(store.selectedModel).toBe("meta-llama/llama-3.3-70b-instruct");
    await store.loadProviders();
    expect(store.selectedProvider).toBe("openrouter");
    expect(store.selectedModel).toBe("qwen/qwen3.6-35b-a3b");
    expect(store.resolveSurface("cron").model).toBe("qwen/qwen3.6-35b-a3b");
  });

  it("keeps a model the user picked from their curated list", async () => {
    mocks.loadPersistedAiSettings.mockImplementation(() => ({
      selectedProvider: "openrouter",
      selectedModel: "custom/model-x:free",
      splitModels: false,
      simpleProvider: null,
      simpleModel: null,
    }));
    mocks.fetchAiProviders.mockResolvedValue([_openrouter(["custom/model-x:free"])]);
    const store = useAiSettingsStore();
    await store.loadProviders();
    expect(store.selectedModel).toBe("custom/model-x:free");
  });

  it("leaves the pick alone when the provider list cannot be loaded", async () => {
    mocks.loadPersistedAiSettings.mockImplementation(() => ({
      selectedProvider: "openrouter",
      selectedModel: "meta-llama/llama-3.3-70b-instruct",
    }));
    mocks.fetchAiProviders.mockRejectedValue(new Error("boom"));
    const store = useAiSettingsStore();
    await store.loadProviders();
    expect(store.selectedModel).toBe("meta-llama/llama-3.3-70b-instruct");
  });
});

describe("useAiSettingsStore - a server's provider and policy", () => {
  const _provider = (over: Partial<AiProvider>): AiProvider => ({
    provider: "openai",
    supportsTools: true,
    supportsStreaming: true,
    defaultModel: "gpt-default",
    surfaces: {},
    status: "unconfigured",
    credential: null,
    ...over,
  });

  it("counts a provider the server offers as configured and offers only the models its policy lists", async () => {
    mocks.loadPersistedAiSettings.mockImplementation(() => null);
    mocks.fetchMyAiPolicy.mockResolvedValue({ applies: true, mayUse: true, personalKeys: false });
    mocks.fetchAiProviders.mockResolvedValue([
      _provider({ provider: "anthropic", status: "configured", allowed: false }),
      _provider({ status: "server", allowedModels: ["gpt-a", "gpt-b"] }),
    ]);
    const store = useAiSettingsStore();
    await store.loadProviders();

    expect(store.hasConfiguredProvider).toBe(true);
    expect([store.selectedProvider, store.selectedModel]).toEqual(["openai", "gpt-a"]);
    expect(store.modelsForProvider("openai")).toEqual(["gpt-a", "gpt-b"]);
    expect(store.policy?.personalKeys).toBe(false);
    expect(store.notAllowed).toBe(false);
  });

  it("offers the server provider's own default and models, never those of a row of the person's that is not used", async () => {
    mocks.loadPersistedAiSettings.mockImplementation(() => null);
    mocks.fetchMyAiPolicy.mockResolvedValue({ applies: true, mayUse: true, personalKeys: true });
    const own = {
      defaultModel: "my-old-model",
      models: ["my-old-model"],
    } as AiProvider["credential"];
    mocks.fetchAiProviders.mockResolvedValue([
      _provider({
        status: "server",
        defaultModel: "served",
        servedModels: ["served-mini"],
        credential: own,
      }),
    ]);
    const store = useAiSettingsStore();
    await store.loadProviders();

    expect(store.selectedModel).toBe("served");
    expect(store.modelsForProvider("openai")).toEqual(["served-mini", "served"]);
  });

  it("does not offer the on-device model when the policy leaves it out", async () => {
    mocks.loadPersistedAiSettings.mockImplementation(() => ({
      selectedProvider: "local",
      selectedModel: "small",
    }));
    mocks.fetchMyAiPolicy.mockResolvedValue({
      applies: true,
      mayUse: true,
      personalKeys: true,
      providers: ["openai"],
      models: {},
    });
    mocks.fetchAiProviders.mockResolvedValue([_provider({ status: "server" })]);
    vi.mocked(fetchLocalModelStatus).mockResolvedValueOnce({
      available: true,
      installed: true,
      anyModelInstalled: true,
      selectedModelId: "small",
      models: [{ id: "small", installed: true }],
    } as unknown as LocalModelStatus);
    const store = useAiSettingsStore();
    await store.loadProviders();

    expect(store.providers.find((p) => p.provider === "local")?.allowed).toBe(false);
    expect(store.configuredProviders.map((p) => p.provider)).toEqual(["openai"]);
    expect(store.resolveSurface("chat").provider).toBe("openai");
    expect(store.canSetupLocal).toBe(false);
  });

  it("says when the policy leaves the person out", async () => {
    mocks.fetchMyAiPolicy.mockResolvedValue({ applies: true, mayUse: false });
    mocks.fetchAiProviders.mockRejectedValue(new Error("403"));
    const store = useAiSettingsStore();
    await store.loadProviders();

    expect(store.notAllowed).toBe(true);
    expect(store.providers).toEqual([]);
  });
});

describe("reading the providers again under an open page", () => {
  const openai = { provider: "openai", status: "configured", allowed: true } as AiProvider;

  it("shows nothing as loading and keeps what is there when the read fails", async () => {
    const store = useAiSettingsStore();
    mocks.fetchAiProviders.mockResolvedValueOnce([openai]);
    await store.loadProviders();

    mocks.fetchAiProviders.mockRejectedValueOnce(new Error("away"));
    const again = store.loadProviders({ quiet: true });
    expect(store.providersLoading).toBe(false);
    await again;
    expect(store.providers.map((p) => p.provider)).toEqual(["openai"]);

    mocks.fetchMyAiPolicy.mockRejectedValueOnce(new Error("away"));
    await store.loadProviders({ quiet: true });
    expect(store.policy).not.toBeNull();
    expect(store.providers).toHaveLength(1);
  });

  it("drops a quiet read that a later one overtook", async () => {
    const store = useAiSettingsStore();
    let answer: (list: AiProvider[]) => void = vi.fn();
    mocks.fetchAiProviders.mockReturnValueOnce(new Promise((resolve) => (answer = resolve)));
    const quiet = store.loadProviders({ quiet: true });
    await vi.waitFor(() => expect(mocks.fetchAiProviders).toHaveBeenCalledTimes(1));
    mocks.fetchAiProviders.mockResolvedValueOnce([openai]);
    await store.loadProviders();
    answer([]);
    await quiet;
    expect(store.providers.map((p) => p.provider)).toEqual(["openai"]);
  });
});
