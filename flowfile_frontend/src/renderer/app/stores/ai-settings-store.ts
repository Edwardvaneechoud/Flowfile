// AI settings store — the device-wide AI preferences and the providers they pick from.
//
// Split out of `ai-store.ts`, which keeps the conversation. Holds the provider
// list, the model picks (main and per task), the data-sharing choice, the local
// model's status, the agent variant, and the one `aiDisabled` flag every AI
// surface reads. Persisted under `flowfile.ai.settings.v1`; never per flow.

import { defineStore } from "pinia";
import { computed, ref, watch } from "vue";

import { AiDisabledError, fetchAiProviders } from "../api/ai.api";
import { fetchAiDataPolicy } from "../views/AiSettingsView/api";
import type { AiProvider } from "../views/AiSettingsView/aiProviderTypes";
import {
  LOCAL_PROVIDER_ID,
  fetchLocalModelStatus,
  selectLocalModel,
  type LocalModelStatus,
} from "../views/AiSettingsView/localModelApi";
import {
  loadPersistedAiSettings,
  loadPersistedAiState,
  persistAiSettings,
  type PersistedAgentSurface,
  type PersistedSimpleBuildOutput,
  type SurfaceModel,
} from "./ai-store-persistence";
import { useFlowStore } from "./flow-store";

export const useAiSettingsStore = defineStore("ai-settings", () => {
  // ----- providers -----
  const providers = ref<AiProvider[]>([]);
  const providersLoading = ref(false);
  const providersError = ref<string | null>(null);
  // True once an AI route answers the router's 503 "AI features are disabled"
  // contract. The single flag every AI surface reads for its disabled state;
  // cleared by the next successful answer (an admin turned AI back on).
  const aiDisabled = ref(false);

  const selectedProvider = ref<string | null>(null);
  const selectedModel = ref<string | null>(null);

  // Simple build output (see PersistedSimpleBuildOutput); Settings → AI → Assistant flips it.
  const simpleBuildOutput = ref<PersistedSimpleBuildOutput>("code");

  // A model picked for one task, keyed by surface (``chart``, ``cron``, …); absent → the main pick.
  const surfaceModels = ref<Record<string, SurfaceModel>>({});

  // Sending data values: the user's choice within the server's rule, which core enforces.
  const shareData = ref<boolean>(true);
  const sendDataAllowed = ref<boolean>(true);
  const sendsData = computed(() => shareData.value && sendDataAllowed.value);

  // Local model (offline llama.cpp) status. Surfaced as a synthetic
  // ``"local"`` entry in ``providers`` so the chat drawer's picker lists it
  // without it being a BYOK provider — chat + generate special-case the id
  // to route through the /ai/local-model/* endpoints. Only injected when the
  // runtime is installed (no point offering a model the user hasn't fetched).
  const localModelStatus = ref<LocalModelStatus | null>(null);

  const isLocalSelected = computed(() => selectedProvider.value === LOCAL_PROVIDER_ID);

  // True when the platform supports a local model but none is installed yet —
  // the chat empty state uses it to point a key-less user at Settings → AI →
  // On-device AI as the no-account way to get going.
  const canSetupLocal = computed(
    () => localModelStatus.value?.available === true && !localModelStatus.value?.anyModelInstalled,
  );

  // User-selectable agent surface. Defaults to ``agent_staged`` (changes wait in a diff for
  // Accept); ``agent_live`` and ``agent_complex`` are picked under Settings → AI → Assistant.
  const selectedAgentSurface = ref<PersistedAgentSurface>("agent_staged");
  // Set once when a Live pick saved before staging became the default was dropped.
  const liveResetNotice = ref<boolean>(false);

  // Opt-in verify-completion gate. When true, after classify picks
  // ``op_kind="other"`` the agent runs one extra LLM round at
  // ``stage="verify_completion"`` to walk the plan as a checklist
  // before the loop terminates. Default off (extra round per run); the
  // user opts in under Settings → AI → Assistant.
  const verifyPlanCompletion = ref<boolean>(false);

  // ----- Hydrate the device-wide AI settings -----
  // The settings bucket wins. When it has never been written (first run
  // after the settings moved out of the per-flow blob) seed it from the
  // legacy fields of the open flow's chat bucket, then persist so the
  // migration happens exactly once.
  const _settings = loadPersistedAiSettings();
  const _flowId = useFlowStore().flowId;
  const _legacy =
    _settings === null ? loadPersistedAiState(undefined, _flowId === -1 ? null : _flowId) : null;
  const _seedSettings = _settings ?? {
    selectedProvider: _legacy?.selectedProvider ?? null,
    selectedModel: _legacy?.selectedModel ?? null,
    splitModels: _legacy?.splitModels ?? null,
    simpleProvider: _legacy?.simpleProvider ?? null,
    simpleModel: _legacy?.simpleModel ?? null,
    selectedAgentSurface: _legacy?.selectedAgentSurface ?? null,
    verifyPlanCompletion: _legacy?.verifyPlanCompletion ?? null,
    simpleBuildOutput: _legacy?.simpleBuildOutput ?? null,
  };
  if (_seedSettings.selectedProvider !== null) {
    selectedProvider.value = _seedSettings.selectedProvider;
  }
  if (_seedSettings.selectedModel !== null) {
    selectedModel.value = _seedSettings.selectedModel;
  }
  // A Live pick saved before staging became the default is dropped once, with a notice.
  const _staleLive =
    _seedSettings.selectedAgentSurface === "agent_live" && _settings?.liveChosen !== true;
  if (_seedSettings.selectedAgentSurface !== null && !_staleLive) {
    selectedAgentSurface.value = _seedSettings.selectedAgentSurface;
  }
  liveResetNotice.value = _staleLive;
  if (_seedSettings.verifyPlanCompletion !== null) {
    verifyPlanCompletion.value = _seedSettings.verifyPlanCompletion;
  }
  if (_seedSettings.simpleBuildOutput !== null) {
    simpleBuildOutput.value = _seedSettings.simpleBuildOutput;
  }
  if (_settings?.surfaceModels) surfaceModels.value = _settings.surfaceModels;
  // Older saves had one "simple tier" for these two tasks; carry it over as their own picks.
  const _legacyProvider = _seedSettings.simpleProvider ?? _seedSettings.selectedProvider;
  const _migrated = _seedSettings.splitModels === true && Boolean(_legacyProvider);
  if (_migrated && _legacyProvider) {
    const pick = { provider: _legacyProvider, model: _seedSettings.simpleModel ?? null };
    surfaceModels.value = { cron: pick, settings_autocomplete: pick, ...surfaceModels.value };
  }
  if (typeof _settings?.shareData === "boolean") shareData.value = _settings.shareData;
  const _snapshotSettings = () => ({
    selectedProvider: selectedProvider.value,
    selectedModel: selectedModel.value,
    selectedAgentSurface: selectedAgentSurface.value,
    liveChosen: selectedAgentSurface.value === "agent_live",
    verifyPlanCompletion: verifyPlanCompletion.value,
    simpleBuildOutput: simpleBuildOutput.value,
    surfaceModels: surfaceModels.value,
    shareData: shareData.value,
  });
  if (
    _migrated ||
    _staleLive ||
    (_settings === null && Object.values(_seedSettings).some((v) => v !== null))
  ) {
    persistAiSettings(_snapshotSettings());
  }

  // Device-wide settings get their own writer: never throttled (a user
  // click, not a token stream) and never keyed by flow.
  let settingsSaveTimer: ReturnType<typeof setTimeout> | null = null;
  const queuePersistSettings = (): void => {
    if (settingsSaveTimer !== null) clearTimeout(settingsSaveTimer);
    settingsSaveTimer = setTimeout(() => {
      settingsSaveTimer = null;
      persistAiSettings(_snapshotSettings());
    }, 0);
  };

  watch(
    [
      selectedProvider,
      selectedModel,
      selectedAgentSurface,
      verifyPlanCompletion,
      simpleBuildOutput,
      surfaceModels,
      shareData,
    ],
    queuePersistSettings,
    { flush: "sync" },
  );

  // ----- derived -----
  const configuredProviders = computed(() =>
    providers.value.filter((p) => p.status === "configured" || p.status === "env_fallback"),
  );

  const hasConfiguredProvider = computed(() => configuredProviders.value.length > 0);

  // ----- actions -----

  // Build the synthetic "local" provider entry surfaced in the chat picker.
  // Shaped like an AiProvider so the existing picker template renders it
  // unchanged. The chat MODEL dropdown reads ``credential.models`` first, so we
  // list every INSTALLED catalog model there (not just the selected one);
  // ``defaultModel`` is the currently-selected id so the dropdown opens on it.
  const _localProviderEntry = (status: LocalModelStatus): AiProvider => {
    const installedIds = status.models.filter((m) => m.installed).map((m) => m.id);
    return {
      provider: LOCAL_PROVIDER_ID,
      supportsTools: false,
      supportsStreaming: true,
      defaultModel: status.selectedModelId,
      surfaces: {},
      status: "configured",
      credential: {
        provider: LOCAL_PROVIDER_ID,
        hasKey: false,
        apiBase: null,
        defaultModel: status.selectedModelId,
        models: installedIds,
        lastTestedAt: null,
        lastTestStatus: null,
        lastTestError: null,
        createdAt: null,
        updatedAt: null,
      },
    };
  };

  // Single writer for local-model status. Keeps three things in lockstep so the
  // Models card and the On-device card can never disagree about which local
  // model is active: (1) ``localModelStatus``, (2) the synthetic ``local`` entry
  // in ``providers`` (added when something is installed, dropped otherwise),
  // (3) the selected/simple model id WHEN that tier is local — the local model
  // is a single global runtime fact ("whatever's loaded on-device"), so any tier
  // pointed at ``local`` mirrors it rather than carrying its own pick. Call this
  // from every place that mutates local status (load, select, start/stop,
  // install, delete, ctx-size) so both cards reflect the change instantly.
  const applyLocalModelStatus = (status: LocalModelStatus | null): void => {
    localModelStatus.value = status;
    const withoutLocal = providers.value.filter((p) => p.provider !== LOCAL_PROVIDER_ID);
    providers.value =
      status && status.anyModelInstalled
        ? [...withoutLocal, _localProviderEntry(status)]
        : withoutLocal;
    if (status && status.anyModelInstalled) {
      // A tier set to ``local`` always uses the single loaded model, so keep
      // its stored model id honest (the UI shows it read-only, but the
      // persisted selection + chat picker read this).
      if (selectedProvider.value === LOCAL_PROVIDER_ID) {
        selectedModel.value = status.selectedModelId;
      }
      _updateTaskModels((pick) =>
        pick.provider === LOCAL_PROVIDER_ID ? status.selectedModelId : pick.model,
      );
    }
  };

  const loadProviders = async (): Promise<void> => {
    providersLoading.value = true;
    providersError.value = null;
    try {
      // Fetch BYOK providers and the local-model status concurrently. The
      // local status is best-effort: a failure (or AI disabled) just omits
      // the synthetic entry rather than failing the whole picker.
      const [list, localStatus, dataAllowed] = await Promise.all([
        fetchAiProviders(),
        fetchLocalModelStatus().catch(() => null),
        fetchAiDataPolicy().catch(() => null),
      ]);
      if (dataAllowed !== null) sendDataAllowed.value = dataAllowed;
      providers.value = list;
      aiDisabled.value = false;
      // Inject/refresh the synthetic ``local`` entry through the single writer
      // so the Models card and On-device card stay one source of truth.
      applyLocalModelStatus(localStatus);
      // A saved pick the provider no longer offers (a class default that
      // moved with a release, saved to localStorage by an older build) resets
      // to the provider's current default, so a better default reaches users
      // who never picked a model. A pick from the user's curated list stays.
      selectedModel.value = _offeredOrDefault(selectedProvider.value, selectedModel.value);
      _updateTaskModels((pick) =>
        pick.model === null ? null : _offeredOrDefault(pick.provider, pick.model),
      );
      if (selectedProvider.value === null) {
        const first = providers.value.find(
          (p) => p.status === "configured" || p.status === "env_fallback",
        );
        if (first) {
          selectedProvider.value = first.provider;
          selectedModel.value = first.credential?.defaultModel ?? first.defaultModel ?? null;
        }
      }
    } catch (err) {
      aiDisabled.value = err instanceof AiDisabledError;
      providersError.value = err instanceof Error ? err.message : String(err);
      providers.value = [];
    } finally {
      providersLoading.value = false;
    }
  };

  // Models a provider offers: its curated list (e.g. several models behind
  // one OpenRouter key) plus its default, deduped. The one rule every model
  // picker (Settings → AI, the chat drawer, ⌘K) renders from, resolved
  // against ``providers`` so the synthetic ``local`` entry and its installed
  // models are included.
  const modelsForProvider = (name: string | null): string[] => {
    if (!name) return [];
    const meta = providers.value.find((p) => p.provider === name);
    if (!meta) return [];
    const set = new Set<string>();
    meta.credential?.models?.forEach((m) => set.add(m));
    const def = meta.credential?.defaultModel ?? meta.defaultModel;
    if (def) set.add(def);
    return Array.from(set);
  };

  // ``model`` when provider ``name`` offers it (``modelsForProvider``), else
  // the provider's current default. Unknown provider → unchanged.
  const _offeredOrDefault = (name: string | null, model: string | null): string | null => {
    if (!name) return model;
    const meta = providers.value.find((p) => p.provider === name);
    if (!meta) return model;
    if (model !== null && modelsForProvider(name).includes(model)) return model;
    return meta.credential?.defaultModel ?? meta.defaultModel ?? null;
  };

  const setSelectedProvider = (name: string): void => {
    selectedProvider.value = name;
    const meta = providers.value.find((p) => p.provider === name);
    if (meta) {
      selectedModel.value = meta.credential?.defaultModel ?? meta.defaultModel ?? null;
    }
  };

  const setSelectedModel = (model: string | null): void => {
    selectedModel.value = model;
    // For the local provider, picking a model in the dropdown must flip the
    // server-side selection (sidecar), so the next chat/generate boots THAT
    // model. ``manager.ensure_running`` recycles onto the selected id, so a
    // not-yet-running pick starts on first use — no separate Start needed.
    // Fire-and-forget; refresh status so the settings card reflects the switch.
    if (selectedProvider.value === LOCAL_PROVIDER_ID && model) {
      void selectLocalModel(model)
        .then((status) => {
          applyLocalModelStatus(status);
        })
        .catch((err) => {
          console.warn("ai-settings-store: selectLocalModel failed", err);
        });
    }
  };

  // Resolve the (provider, model) pair that actually runs for a given AI
  // surface — the source of truth call sites send to the backend: the task's
  // own pick when it has one, else the main selection. ``null`` model → let the
  // backend resolve the provider's per-surface preset.
  const resolveSurface = (surface: string): { provider: string | null; model: string | null } => {
    const own = surfaceModels.value[surface];
    if (own) return { provider: own.provider, model: own.model };
    return { provider: selectedProvider.value, model: selectedModel.value };
  };

  // Resolve the concrete model id that runs for a surface (for display, e.g.
  // a badge). Falls through to the provider's per-surface preset / default
  // when no tier model is pinned. ``null`` → no provider / AI disabled.
  const modelForSurface = (surface: string): string | null => {
    const { provider, model } = resolveSurface(surface);
    if (model) return model;
    if (provider === null) return null;
    const meta = providers.value.find((p) => p.provider === provider);
    if (!meta) return null;
    return meta.surfaces?.[surface] ?? meta.credential?.defaultModel ?? meta.defaultModel ?? null;
  };

  /** Rewrite each task pick's model; the map is replaced only when one changed. */
  const _updateTaskModels = (model: (pick: SurfaceModel) => string | null): void => {
    const entries = Object.entries(surfaceModels.value);
    const next = entries.map(([surface, pick]) => [surface, { ...pick, model: model(pick) }]);
    if (next.some(([, pick], i) => (pick as SurfaceModel).model !== entries[i][1].model)) {
      surfaceModels.value = Object.fromEntries(next);
    }
  };

  /** Pick a provider and model for one task; ``null`` goes back to the main pick. */
  const setSurfaceModel = (surface: string, pick: SurfaceModel | null): void => {
    const next = { ...surfaceModels.value };
    if (pick) next[surface] = pick;
    else delete next[surface];
    surfaceModels.value = next;
  };

  const setShareData = (on: boolean): void => {
    shareData.value = on;
  };

  const setSelectedAgentSurface = (surface: PersistedAgentSurface): void => {
    selectedAgentSurface.value = surface;
  };

  const dismissLiveResetNotice = (): void => {
    liveResetNotice.value = false;
  };

  const setVerifyPlanCompletion = (value: boolean): void => {
    verifyPlanCompletion.value = value;
  };

  const setSimpleBuildOutput = (value: PersistedSimpleBuildOutput): void => {
    simpleBuildOutput.value = value;
  };

  return {
    providers,
    providersLoading,
    providersError,
    aiDisabled,
    selectedProvider,
    selectedModel,
    simpleBuildOutput,
    surfaceModels,
    shareData,
    sendDataAllowed,
    sendsData,
    localModelStatus,
    isLocalSelected,
    canSetupLocal,
    selectedAgentSurface,
    liveResetNotice,
    verifyPlanCompletion,
    configuredProviders,
    hasConfiguredProvider,
    applyLocalModelStatus,
    loadProviders,
    modelsForProvider,
    setSelectedProvider,
    setSelectedModel,
    resolveSurface,
    modelForSurface,
    setSurfaceModel,
    setShareData,
    setSelectedAgentSurface,
    dismissLiveResetNotice,
    setVerifyPlanCompletion,
    setSimpleBuildOutput,
  };
});
