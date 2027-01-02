// The device-wide AI settings (`flowfile.ai.settings.v1`) and the providers they pick from.

import { defineStore } from "pinia";
import { computed, ref, watch } from "vue";

import { AiDisabledError, fetchAiProviders } from "../api/ai.api";
import { fetchAiDataPolicy, fetchMyAiPolicy } from "../views/AiSettingsView/api";
import { answering } from "../views/AiSettingsView/aiProviderTypes";
import type { AiProvider, MyAiPolicy } from "../views/AiSettingsView/aiProviderTypes";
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
  type PersistedAiSettings,
  type PersistedSimpleBuildOutput,
  type SurfaceModel,
} from "./ai-store-persistence";

export const useAiSettingsStore = defineStore("ai-settings", () => {
  // ----- providers -----
  const providers = ref<AiProvider[]>([]);
  const providersLoading = ref(false);
  // The one flag every AI surface reads: set by the router's 503, cleared by the next good answer.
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

  // The server's AI policy as this person is held to it; null until read, and `applies: false` on a desktop.
  const policy = ref<MyAiPolicy | null>(null);
  /** The policy leaves this person out of AI on this server. */
  const notAllowed = computed(() => policy.value?.applies === true && !policy.value.mayUse);
  /** Whether the server's policy lets the on-device model answer; always where no policy applies. */
  const localAllowed = computed(() => {
    const held = policy.value;
    return !held?.applies || held.providers === null || held.providers.includes(LOCAL_PROVIDER_ID);
  });

  // The on-device model, listed as a synthetic "local" provider once a model is installed.
  const localModelStatus = ref<LocalModelStatus | null>(null);

  const isLocalSelected = computed(() => selectedProvider.value === LOCAL_PROVIDER_ID);

  // The platform can run a local model but none is installed: the no-account way to get going.
  const canSetupLocal = computed(
    () =>
      localAllowed.value &&
      localModelStatus.value?.available === true &&
      !localModelStatus.value?.anyModelInstalled,
  );

  // The agent's variant: staged by default; Settings → AI → Assistant picks Live or complex.
  const selectedAgentSurface = ref<PersistedAgentSurface>("agent_staged");
  // Set once when a Live pick saved before staging became the default was dropped.
  const liveResetNotice = ref<boolean>(false);

  // Opt-in: one extra model round that walks the agent's plan as a checklist before it stops.
  const verifyPlanCompletion = ref<boolean>(false);

  // The settings bucket wins; never written, it is seeded once from the legacy chat bucket.
  const _settings = loadPersistedAiSettings();
  const _legacy = _settings === null ? loadPersistedAiState() : null;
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
  const simpleBuildPreferred = ref(false);
  /** Applies a bucket or legacy seed; reports a dropped stale Live pick or carried simple tier. */
  const _applySettings = (seed: PersistedAiSettings, liveChosen: boolean) => {
    selectedProvider.value = seed.selectedProvider ?? null;
    selectedModel.value = seed.selectedModel ?? null;
    // A Live pick saved before staging became the default is dropped once, with a notice.
    const staleLive = seed.selectedAgentSurface === "agent_live" && !liveChosen;
    selectedAgentSurface.value =
      seed.selectedAgentSurface !== null && !staleLive ? seed.selectedAgentSurface : "agent_staged";
    verifyPlanCompletion.value = seed.verifyPlanCompletion ?? false;
    simpleBuildOutput.value = seed.simpleBuildOutput ?? "code";
    simpleBuildPreferred.value = seed.simpleBuildPreferred === true;
    surfaceModels.value = seed.surfaceModels ?? {};
    // Older saves had one "simple tier" for these two tasks; carry it over as their own picks.
    const legacyProvider = seed.simpleProvider ?? seed.selectedProvider;
    const migrated = seed.splitModels === true && Boolean(legacyProvider);
    if (migrated && legacyProvider) {
      const pick = { provider: legacyProvider, model: seed.simpleModel ?? null };
      surfaceModels.value = { cron: pick, settings_autocomplete: pick, ...surfaceModels.value };
    }
    shareData.value = typeof seed.shareData === "boolean" ? seed.shareData : true;
    return { staleLive, migrated };
  };
  const { staleLive: _staleLive, migrated: _migrated } = _applySettings(
    _seedSettings,
    _settings?.liveChosen === true,
  );
  liveResetNotice.value = _staleLive;
  const _snapshotSettings = () => ({
    selectedProvider: selectedProvider.value,
    selectedModel: selectedModel.value,
    selectedAgentSurface: selectedAgentSurface.value,
    liveChosen: selectedAgentSurface.value === "agent_live",
    verifyPlanCompletion: verifyPlanCompletion.value,
    simpleBuildOutput: simpleBuildOutput.value,
    simpleBuildPreferred: simpleBuildPreferred.value,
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

  // A user's click, not a token stream: saved on the next tick, never throttled, never per flow.
  let settingsSaveTimer: ReturnType<typeof setTimeout> | null = null;
  const savedListeners = new Set<() => void>();
  const queuePersistSettings = (): void => {
    if (settingsSaveTimer !== null) clearTimeout(settingsSaveTimer);
    settingsSaveTimer = setTimeout(() => {
      settingsSaveTimer = null;
      persistAiSettings(_snapshotSettings());
      for (const listener of savedListeners) listener();
    }, 0);
  };
  /** Calls `listener` after each save of a change made here, never after a `rehydrate`; returns its removal. */
  const onSaved = (listener: () => void): (() => void) => {
    savedListeners.add(listener);
    return () => savedListeners.delete(listener);
  };

  watch(
    [
      selectedProvider,
      selectedModel,
      selectedAgentSurface,
      verifyPlanCompletion,
      simpleBuildOutput,
      simpleBuildPreferred,
      surfaceModels,
      shareData,
    ],
    queuePersistSettings,
    { flush: "sync" },
  );

  /** Rereads the bucket another window may have changed; a bucket never written changes nothing. */
  const rehydrate = (): void => {
    const stored = loadPersistedAiSettings();
    if (stored === null) return;
    _applySettings(stored, stored.liveChosen === true);
    if (settingsSaveTimer !== null) clearTimeout(settingsSaveTimer);
    settingsSaveTimer = null;
  };

  // ----- derived -----
  const configuredProviders = computed(() =>
    notAllowed.value
      ? []
      : providers.value.filter((p) => p.status !== "unconfigured" && p.allowed !== false),
  );

  const hasConfiguredProvider = computed(() => configuredProviders.value.length > 0);

  const aiUsable = computed(() => !aiDisabled.value && hasConfiguredProvider.value);

  // ----- actions -----

  /** The synthetic "local" provider: the installed models, the selected one as its default. */
  const _localProviderEntry = (status: LocalModelStatus): AiProvider => {
    const installedIds = status.models.filter((m) => m.installed).map((m) => m.id);
    return {
      provider: LOCAL_PROVIDER_ID,
      supportsTools: false,
      supportsStreaming: true,
      defaultModel: status.selectedModelId,
      surfaces: {},
      status: "configured",
      allowed: localAllowed.value,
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

  /**
   * The one writer of the local model's status. It keeps `localModelStatus`, the synthetic "local"
   * entry in `providers` and every pick pointed at "local" in step, since the loaded model is one
   * fact for the whole device. Call it wherever that status changes (load, select, start, stop,
   * install, delete, context size).
   */
  const applyLocalModelStatus = (status: LocalModelStatus | null): void => {
    localModelStatus.value = status;
    const withoutLocal = providers.value.filter((p) => p.provider !== LOCAL_PROVIDER_ID);
    providers.value =
      status && status.anyModelInstalled
        ? [...withoutLocal, _localProviderEntry(status)]
        : withoutLocal;
    if (status && status.anyModelInstalled) {
      // A pick set to "local" always uses the loaded model.
      if (selectedProvider.value === LOCAL_PROVIDER_ID) {
        selectedModel.value = status.selectedModelId;
      }
      _updateTaskModels((pick) =>
        pick.provider === LOCAL_PROVIDER_ID ? status.selectedModelId : pick.model,
      );
    }
  };

  let reads = 0;
  /** Reads the policy and the providers. `quiet` reads them again under an open page: nothing shows as loading, a
   * failed read keeps what is there, and a read overtaken by a later one is dropped. */
  const loadProviders = async ({ quiet = false } = {}): Promise<void> => {
    if (quiet && providersLoading.value) return;
    const turn = ++reads;
    if (!quiet) providersLoading.value = true;
    try {
      // The local status is best-effort: a failure only leaves out the "local" entry.
      // Read first and by itself: it answers also for a person the policy leaves out, whose other reads are 403s.
      const held = await fetchMyAiPolicy().catch(() => null);
      if (!quiet) policy.value = held;
      const [list, localStatus, dataAllowed] = await Promise.all([
        fetchAiProviders(),
        fetchLocalModelStatus().catch(() => null),
        fetchAiDataPolicy().catch(() => null),
      ]);
      if (quiet) {
        if (held === null || turn !== reads) return;
        policy.value = held;
      }
      if (dataAllowed !== null) sendDataAllowed.value = dataAllowed;
      providers.value = list;
      aiDisabled.value = false;
      applyLocalModelStatus(localStatus ?? (quiet ? localModelStatus.value : null));
      // A saved pick the provider no longer offers (an old default) resets to its current default.
      selectedModel.value = _offeredOrDefault(selectedProvider.value, selectedModel.value);
      _updateTaskModels((pick) =>
        pick.model === null ? null : _offeredOrDefault(pick.provider, pick.model),
      );
      if (selectedProvider.value === null) {
        const first = providers.value.find(
          (p) => p.status !== "unconfigured" && p.allowed !== false,
        );
        if (first) {
          selectedProvider.value = first.provider;
          selectedModel.value = _offeredOrDefault(first.provider, null);
        }
      }
    } catch (err) {
      if (quiet && !(err instanceof AiDisabledError)) return;
      aiDisabled.value = err instanceof AiDisabledError;
      providers.value = [];
    } finally {
      if (!quiet) providersLoading.value = false;
    }
  };

  /** The models a provider offers: its curated list plus its default. Every picker reads it. */
  const modelsForProvider = (name: string | null): string[] => {
    if (!name) return [];
    const meta = providers.value.find((p) => p.provider === name);
    if (!meta) return [];
    // A server's policy that lists the provider's models is the whole offer.
    if (meta.allowedModels?.length) return [...meta.allowedModels];
    const { defaultModel, models } = answering(meta);
    const set = new Set<string>(models);
    if (defaultModel) set.add(defaultModel);
    return Array.from(set);
  };

  /** `model` when provider `name` offers it, else its default; an unknown provider leaves it. */
  const _offeredOrDefault = (name: string | null, model: string | null): string | null => {
    if (!name) return model;
    const meta = providers.value.find((p) => p.provider === name);
    if (!meta) return model;
    if (model !== null && modelsForProvider(name).includes(model)) return model;
    if (meta.allowedModels?.length) return meta.allowedModels[0];
    return answering(meta).defaultModel;
  };

  const setSelectedProvider = (name: string): void => {
    selectedProvider.value = name;
    const meta = providers.value.find((p) => p.provider === name);
    if (meta) {
      selectedModel.value = _offeredOrDefault(name, null);
    }
  };

  const setSelectedModel = (model: string | null): void => {
    selectedModel.value = model;
    // A local pick also moves core's selection, so the next call starts that model.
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

  /** Whether a provider can answer here; every provider counts until the list has loaded. A pick of
   * the on-device model always does: it never falls to another provider, core refuses it instead. */
  const isSetUp = (provider: string | null): boolean =>
    provider !== null &&
    ((provider === LOCAL_PROVIDER_ID && localAllowed.value) ||
      providers.value.length === 0 ||
      configuredProviders.value.some((p) => p.provider === provider));

  /** A task's own pick; the Agent's pick of the on-device model, which cannot call tools, is none. */
  const ownPick = (surface: string): SurfaceModel | null => {
    const own = surfaceModels.value[surface] ?? null;
    return own && surface === "agent" && own.provider === LOCAL_PROVIDER_ID ? null : own;
  };

  /**
   * What a task's request names: its own pick while that provider is set up, else the main pick while
   * that one is, else the first provider set up with its default model. Core refuses a named provider
   * that is not set up, so a stale pick never reaches it.
   */
  const resolveSurface = (surface: string): { provider: string | null; model: string | null } => {
    const own = ownPick(surface);
    if (own && isSetUp(own.provider)) return { provider: own.provider, model: own.model };
    if (selectedProvider.value === null || isSetUp(selectedProvider.value)) {
      return { provider: selectedProvider.value, model: selectedModel.value };
    }
    const first = configuredProviders.value[0];
    return first
      ? { provider: first.provider, model: null }
      : { provider: selectedProvider.value, model: selectedModel.value };
  };

  /** What a request for one task carries: its provider and model, and the person's data switch. */
  const requestFor = (
    surface: string,
  ): { provider: string | null; model: string | null; send_values: boolean } => ({
    ...resolveSurface(surface),
    send_values: sendsData.value,
  });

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
    simpleBuildPreferred.value = false;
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

  /** Load the providers unless they are loaded or loading. */
  const ensureLoaded = async (): Promise<void> => {
    if (providers.value.length > 0 || providersLoading.value) return;
    await loadProviders();
  };

  return {
    providers,
    providersLoading,
    aiDisabled,
    selectedProvider,
    selectedModel,
    simpleBuildPreferred,
    simpleBuildOutput,
    surfaceModels,
    shareData,
    sendDataAllowed,
    sendsData,
    policy,
    notAllowed,
    localAllowed,
    localModelStatus,
    isLocalSelected,
    canSetupLocal,
    selectedAgentSurface,
    liveResetNotice,
    verifyPlanCompletion,
    configuredProviders,
    hasConfiguredProvider,
    aiUsable,
    applyLocalModelStatus,
    loadProviders,
    ensureLoaded,
    rehydrate,
    onSaved,
    modelsForProvider,
    setSelectedProvider,
    setSelectedModel,
    isSetUp,
    ownPick,
    resolveSurface,
    requestFor,
    setSurfaceModel,
    setShareData,
    setSelectedAgentSurface,
    dismissLiveResetNotice,
    setVerifyPlanCompletion,
    setSimpleBuildOutput,
  };
});
