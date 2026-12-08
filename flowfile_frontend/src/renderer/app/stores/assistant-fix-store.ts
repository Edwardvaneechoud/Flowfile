// "Explain and fix" per flow: core explains the failed run and keeps it as a task, the explanation goes into
// the Assistant's chat trail, then the staged agent starts on the failing node and its run ends in the diff
// preview, where the person accepts or rejects the fix. Right / Not right lands on the task.
import { defineStore } from "pinia";
import { ref } from "vue";
import { AssistantApi, refusalText, type AssistantTask, type Verdict } from "../api/assistant.api";
import { AssistantFixApi } from "../api/assistantFix.api";
import { useAiAgentStore } from "./ai-agent-store";
import { useAiDiffStore } from "./ai-diff-store";
import { useAiStore } from "./ai-store";

export type FixPhase = "explaining" | "fixing" | "done" | "failed";

export interface FixRun {
  /** The failed run this fix is for, by its start time. */
  runStart: string | null;
  phase: FixPhase;
  task: AssistantTask | null;
  explained: boolean;
  staged: boolean;
  error: string | null;
}

export const useAssistantFixStore = defineStore("assistant-fix", () => {
  const runs = ref<Record<number, FixRun>>({});

  const explainAndFix = async (
    flowId: number,
    nodeId: number,
    nodeLabel: string,
    runStart: string | null,
  ): Promise<void> => {
    const aiStore = useAiStore();
    runs.value[flowId] = {
      runStart,
      phase: "explaining",
      task: null,
      explained: false,
      staged: false,
      error: null,
    };
    const run = runs.value[flowId];
    const provider = aiStore.selectedProvider;
    if (!provider) {
      run.phase = "failed";
      run.error = "Pick a provider in Settings → AI first.";
      return;
    }
    let result;
    try {
      result = await AssistantFixApi.fixRun({
        flow_id: flowId,
        node_id: nodeId,
        provider,
        model: aiStore.selectedModel ?? null,
      });
    } catch (err) {
      run.phase = "failed";
      run.error = refusalText(err, "The failed run could not be explained.");
      return;
    }
    run.task = result.task;
    if (result.agent === null) {
      run.phase = "done";
      return;
    }
    run.explained = true;
    const now = Date.now();
    aiStore.messages.push({
      id: now,
      createdAt: now,
      role: "user",
      content: `Explain and fix the failed run of ${nodeLabel}.`,
    });
    const explanation = result.task.model_said?.text;
    if (explanation) {
      aiStore.messages.push({
        id: now + 1,
        createdAt: now + 1,
        role: "assistant",
        content: explanation,
      });
    }
    run.phase = "fixing";
    const agentStore = useAiAgentStore();
    await agentStore.start({
      ...result.agent,
      flow_id: flowId,
      provider,
      model: aiStore.selectedModel ?? null,
      verify_plan_completion: aiStore.verifyPlanCompletion,
    });
    run.staged = agentStore.status === "completed" && useAiDiffStore().currentDiff !== null;
    run.phase = "done";
  };

  const judge = async (flowId: number, verdict: Verdict): Promise<void> => {
    const run = runs.value[flowId];
    if (!run?.task) return;
    try {
      run.task = await AssistantApi.verdict(run.task.id, verdict, null);
      run.error = null;
    } catch (err) {
      run.error = refusalText(err, "Your verdict could not be kept.");
    }
  };

  return { runs, explainAndFix, judge };
});
