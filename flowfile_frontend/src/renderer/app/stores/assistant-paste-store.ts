// "Paste SQL or Python": core rewrites the paste as a flow, stages it on the open flow or a new draft and keeps it
// as a task; the change goes into the diff preview, where the person accepts or rejects it. Right / Not right lands
// on the task.
import { defineStore } from "pinia";
import { ref } from "vue";
import { AssistantApi, type AssistantTask, type Verdict } from "../api/assistant.api";
import { useAiDiffStore } from "./ai-diff-store";
import { useAiSettingsStore } from "./ai-settings-store";
import { failureLine } from "./assistant-requests";

export type PastePhase = "idle" | "working" | "done" | "failed";

export const useAssistantPasteStore = defineStore("assistant-paste", () => {
  const text = ref("");
  const phase = ref<PastePhase>("idle");
  const task = ref<AssistantTask | null>(null);
  const notTranslated = ref<string[]>([]);
  const staged = ref(false);
  const error = ref<string | null>(null);

  /** Stage the paste on `flowId`, or on a new draft when it is null; answers the flow it is staged on. */
  const paste = async (flowId: number | null): Promise<number | null> => {
    const { provider, model, send_values } = useAiSettingsStore().requestFor("assistant_paste");
    if (!provider) return null;
    task.value = null;
    notTranslated.value = [];
    staged.value = false;
    error.value = null;
    phase.value = "working";
    try {
      const result = await AssistantApi.pasteFlow({
        text: text.value,
        flow_id: flowId,
        provider,
        model,
        send_values,
      });
      task.value = result.task;
      notTranslated.value = result.not_translated;
      phase.value = "done";
      if (result.diff === null || result.flow_id === null) return null;
      useAiDiffStore().setCurrentDiff(result.diff);
      staged.value = true;
      return result.flow_id;
    } catch (err) {
      phase.value = "failed";
      error.value = failureLine(err, "The paste could not be turned into a flow.");
      return null;
    }
  };

  /** The verdict core kept on the paste's task, so the card keeps it. */
  const judged = (verdict: Verdict | null, note: string | null): void => {
    if (!task.value) return;
    const kept = verdict ? { verdict, note, at: new Date().toISOString() } : null;
    task.value = { ...task.value, verdict: kept };
  };

  return { text, phase, task, notTranslated, staged, error, paste, judged };
});
