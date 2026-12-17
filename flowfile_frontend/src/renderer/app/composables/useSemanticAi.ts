import { computed } from "vue";
import { isSent, type Sent } from "../features/ai/frame/sentLine";
import type { SemanticAnswerRecord } from "../types/semantic.types";
import { useTaskModels } from "./useTaskModels";

/** A semantic AI answer as the frame shows it: its record, the model that wrote it, what was sent. */
export interface SemanticAnswer {
  recordId: string | null;
  model: { provider: string | null; model: string | null };
  sent: Sent | null;
}

export const answerOf = (
  out: SemanticAnswerRecord & { provider: string; model: string | null },
): SemanticAnswer => ({
  recordId: typeof out.record_id === "string" ? out.record_id : null,
  model: { provider: out.provider, model: out.model },
  sent: isSent(out.sent) ? out.sent : null,
});

/** Whether AI can answer for the semantic model, and what a request of one of its two tasks carries. */
export function useSemanticAi() {
  const { aiSettings, plan } = useTaskModels();

  const usable = computed(() => aiSettings.aiUsable);
  const canOfferLocal = computed(
    () => !aiSettings.aiDisabled && !aiSettings.hasConfiguredProvider && aiSettings.canSetupLocal,
  );

  /** The task's own pick, nothing when the local model serves it, else the main pick; and the data switch. */
  const pick = (surface: string) => ({ ...plan(surface).send, send_values: aiSettings.sendsData });

  return { aiSettings, usable, canOfferLocal, pick };
}
