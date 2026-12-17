import { computed } from "vue";
import { useAiSettingsStore } from "../stores/ai-settings-store";
import type { SemanticModelPick } from "../types/semantic.types";
import { answering } from "../views/AiSettingsView/aiProviderTypes";
import { LOCAL_PROVIDER_ID, LOCAL_PROVIDER_LABEL } from "../views/AiSettingsView/localModelApi";

export const SEMANTIC_ASK_SURFACE = "semantic_ask";
export const SEMANTIC_SUGGEST_SURFACE = "semantic_suggest";

// The semantic routes run the local model when no provider is named, so these tasks fall back to it first.
const LOCAL_FIRST = new Set([SEMANTIC_ASK_SURFACE, SEMANTIC_SUGGEST_SURFACE]);
/** Which provider and model a task runs on, and what a semantic request sends for it. */
interface TaskModelPlan {
  provider: string | null;
  model: string | null;
  follows?: boolean;
  send: SemanticModelPick;
}

/** Keep the selected model as a valid option even when the provider's list does not offer it. */
export const withSelected = (list: string[], selected: string | null): string[] =>
  selected && !list.includes(selected) ? [...list, selected] : list;

/** The per-task model picks shared by Settings → AI → Assistant and the in-place pickers. */
export function useTaskModels() {
  const aiSettings = useAiSettingsStore();

  const providerLabel = (name: string): string =>
    name === LOCAL_PROVIDER_ID ? LOCAL_PROVIDER_LABEL : name;

  // Every provider is listed; unconfigured ones are greyed out, since they would fail at call time.
  const providerOptions = computed(() =>
    aiSettings.providers.map((p) => ({
      value: p.provider,
      label:
        p.allowed === false
          ? `${providerLabel(p.provider)} (not allowed on this server)`
          : p.status === "unconfigured"
            ? `${providerLabel(p.provider)} (not configured)`
            : p.status === "env_fallback"
              ? `${providerLabel(p.provider)} (env key)`
              : p.status === "server"
                ? `${providerLabel(p.provider)} (this server's)`
                : providerLabel(p.provider),
      disabled: p.status === "unconfigured" || p.allowed === false,
    })),
  );

  /** The providers a task may pick: the Agent is not offered the on-device model, which cannot call tools. */
  const providerOptionsFor = (surface: string) =>
    surface === "agent"
      ? providerOptions.value.filter((o) => o.value !== LOCAL_PROVIDER_ID)
      : providerOptions.value;

  const isUnconfigured = (name: string | null): boolean =>
    name !== null &&
    aiSettings.providers.some((p) => p.provider === name && p.status === "unconfigured");

  const ownPick = (surface: string) => aiSettings.ownPick(surface);

  const taskModels = (surface: string): string[] => {
    const pick = ownPick(surface);
    return withSelected(aiSettings.modelsForProvider(pick?.provider ?? null), pick?.model ?? null);
  };

  function setTaskProvider(surface: string, value: string): void {
    aiSettings.setSurfaceModel(surface, value ? { provider: value, model: null } : null);
  }

  function setTaskModel(surface: string, value: string): void {
    const pick = aiSettings.surfaceModels[surface];
    if (pick)
      aiSettings.setSurfaceModel(surface, { provider: pick.provider, model: value || null });
  }

  function modelName(provider: string, model: string | null, surface: string): string | null {
    if (provider === LOCAL_PROVIDER_ID)
      return aiSettings.localModelStatus?.selectedModelId ?? model;
    if (model) return model;
    const meta = aiSettings.providers.find((p) => p.provider === provider);
    // The backend keeps one model preset per provider for both semantic tasks.
    if (meta?.status === "server") return answering(meta).defaultModel;
    const preset = meta?.surfaces?.[LOCAL_FIRST.has(surface) ? "semantic" : surface];
    return preset ?? (meta ? answering(meta).defaultModel : null);
  }

  /** The task's own pick, else (semantic tasks) the installed local model, else the main provider and model. */
  function plan(surface: string): TaskModelPlan {
    const own = ownPick(surface);
    if (own) {
      return {
        provider: own.provider,
        model: modelName(own.provider, own.model, surface),
        send: { provider: own.provider, ...(own.model ? { model: own.model } : {}) },
      };
    }
    if (LOCAL_FIRST.has(surface) && aiSettings.localModelStatus?.installed) {
      return {
        provider: LOCAL_PROVIDER_ID,
        model: modelName(LOCAL_PROVIDER_ID, null, surface),
        send: {},
      };
    }
    const main = aiSettings.selectedProvider;
    if (!main) return { provider: null, model: null, send: {} };
    const model = aiSettings.selectedModel;
    return {
      provider: main,
      model: model ? modelName(main, model, surface) : null,
      follows: true,
      send: { provider: main, ...(model ? { model } : {}) },
    };
  }

  /** "Uses qwen3.5-2b on this computer", or null when no AI is set up for the task. */
  function describe(surface: string): string | null {
    const p = plan(surface);
    if (!p.provider) return null;
    if (p.provider === LOCAL_PROVIDER_ID) {
      return p.model ? `Uses ${p.model} on this computer` : "Uses the model on this computer";
    }
    if (!p.model) {
      return p.follows
        ? "Uses your main AI model"
        : `Uses the default model of ${providerLabel(p.provider)}`;
    }
    return `Uses ${p.model} (${providerLabel(p.provider)})`;
  }

  /** What a task with no pick of its own uses when that is not the main model (the on-device model of a
   * semantic task), else null. */
  function sameAsMainText(surface: string): string | null {
    if (ownPick(surface)) return null;
    return plan(surface).provider === LOCAL_PROVIDER_ID && LOCAL_FIRST.has(surface)
      ? describe(surface)
      : null;
  }

  return {
    aiSettings,
    providerLabel,
    providerOptions,
    providerOptionsFor,
    sameAsMainText,
    isUnconfigured,
    ownPick,
    taskModels,
    setTaskProvider,
    setTaskModel,
    plan,
    describe,
  };
}
