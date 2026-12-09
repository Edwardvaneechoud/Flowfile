import { computed } from "vue";
import { useTaskModels } from "./useTaskModels";

/** Whether AI can answer for the semantic model, and what a request of one of its two tasks carries. */
export function useSemanticAi() {
  const { aiSettings, plan } = useTaskModels();

  const usable = computed(() => aiSettings.aiUsable);
  const canOfferLocal = computed(
    () => !aiSettings.aiDisabled && !aiSettings.hasConfiguredProvider && aiSettings.canSetupLocal,
  );

  /** The task's own pick, nothing when the local model serves it, else the main pick. */
  const pick = (surface: string) => plan(surface).send;

  return { aiSettings, usable, canOfferLocal, pick };
}
