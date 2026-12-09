// Pinia store for the one-shot node code-generation surface (the "Generate
// with AI" button on the polars_code / sql_query / python_script editors).
//
// One in-flight request at a time (a fresh Generate cancels the prior call).
// Fire-and-forget: the calling component owns whatever it does with the
// returned code. Provider / model default to the user's chat selection when the
// caller doesn't pin one, matching ai-autocomplete-store's behaviour.

import { defineStore } from "pinia";
import { ref } from "vue";

import { AiDisabledError, generateNodeCode, NodeCodeGenerationResponse } from "../api/ai.api";
import { useAiSettingsStore } from "./ai-settings-store";

// Master switch for the in-editor "Generate with AI" button. Off until the
// feature is ready to ship; flip to true to surface it in all three editors.
export const AI_GENERATE_CODE_ENABLED = false;

const isAbortError = (err: unknown): boolean => {
  if (err instanceof DOMException && err.name === "AbortError") return true;
  if (err && typeof err === "object" && (err as { name?: string }).name === "CanceledError")
    return true;
  return false;
};

export interface GenerateNodeCodeArgs {
  flowId: number;
  nodeId: number | string;
  prompt: string;
  provider?: string;
  model?: string | null;
}

export const useAiCodeGeneratorStore = defineStore("aiCodeGenerator", () => {
  const loading = ref(false);
  // A 503 turns AI off for every surface; callers read the settings store's flag.
  const aiSettings = useAiSettingsStore();
  const inflight = ref<AbortController | null>(null);

  const cancel = (): void => {
    if (inflight.value !== null) {
      inflight.value.abort();
      inflight.value = null;
    }
  };

  // Returns the generated response, or null on cancellation / AI-disabled /
  // transport error. Soft failures (timeout, parse error, model declined) come
  // back as a normal response with `degraded=true` and a `reason`.
  const generateCode = async (
    args: GenerateNodeCodeArgs,
  ): Promise<NodeCodeGenerationResponse | null> => {
    cancel();
    const controller = new AbortController();
    inflight.value = controller;
    loading.value = true;

    // The code-from-words model (Settings, AI), else the main pick; and the person's data switch.
    const pick = aiSettings.requestFor("node_code");
    try {
      const result = await generateNodeCode(
        {
          flowId: args.flowId,
          nodeId: args.nodeId,
          prompt: args.prompt,
          provider: args.provider ?? pick.provider ?? undefined,
          model: args.model ?? pick.model ?? undefined,
          sendValues: pick.send_values,
        },
        controller.signal,
      );
      aiSettings.aiDisabled = false;
      return result;
    } catch (error) {
      if (isAbortError(error)) return null;
      if (error instanceof AiDisabledError) {
        aiSettings.aiDisabled = true;
        return null;
      }
      throw error;
    } finally {
      if (inflight.value === controller) inflight.value = null;
      loading.value = false;
    }
  };

  return { loading, cancel, generateCode };
});
