// "Paste SQL or Python": core rewrites the paste as a flow, stages it on the open flow or a new draft and keeps it
// as a task; the change goes into the diff preview, where the person accepts or rejects it. Right / Not right lands
// on the task.
import { defineStore } from "pinia";
import { ref } from "vue";
import { AssistantApi, refusalText, type AssistantTask, type Verdict } from "../api/assistant.api";
import { AssistantPasteApi } from "../api/assistantPaste.api";
import { useAiDiffStore } from "./ai-diff-store";
import { useAiStore } from "./ai-store";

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
    const aiStore = useAiStore();
    task.value = null;
    notTranslated.value = [];
    staged.value = false;
    error.value = null;
    const provider = aiStore.selectedProvider;
    if (!provider) {
      phase.value = "failed";
      error.value = "Pick a provider in Settings → AI first.";
      return null;
    }
    phase.value = "working";
    try {
      const result = await AssistantPasteApi.pasteFlow({
        text: text.value,
        flow_id: flowId,
        provider,
        model: aiStore.selectedModel ?? null,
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
      error.value = refusalText(err, "The paste could not be turned into a flow.");
      return null;
    }
  };

  const judge = async (verdict: Verdict): Promise<void> => {
    if (!task.value) return;
    try {
      task.value = await AssistantApi.verdict(task.value.id, verdict, null);
      error.value = null;
    } catch (err) {
      error.value = refusalText(err, "Your verdict could not be kept.");
    }
  };

  return { text, phase, task, notTranslated, staged, error, paste, judge };
});
