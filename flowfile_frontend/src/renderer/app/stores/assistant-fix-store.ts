// "Explain and fix" per flow: core explains the failed run and keeps it as a task, the explanation goes into
// the Assistant's chat trail, then the staged agent starts on the failing node and its run ends in the diff
// preview, where the person accepts or rejects the fix. Right / Not right lands on the task.
import { defineStore } from "pinia";
import { ref } from "vue";
import { AssistantApi, type AssistantTask, type Verdict } from "../api/assistant.api";
import { isSent } from "../features/ai/frame/sentLine";
import { useAiAgentStore } from "./ai-agent-store";
import { useAiDiffStore } from "./ai-diff-store";
import { useAiSettingsStore } from "./ai-settings-store";
import { useAiStore } from "./ai-store";
import { failureLine } from "./assistant-requests";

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
    const settings = useAiSettingsStore();
    const { provider, model, send_values } = settings.requestFor("assistant_fix");
    if (!provider) return;
    runs.value[flowId] = {
      runStart,
      phase: "explaining",
      task: null,
      explained: false,
      staged: false,
      error: null,
    };
    const run = runs.value[flowId];
    let result;
    try {
      result = await AssistantApi.fixRun({
        flow_id: flowId,
        node_id: nodeId,
        provider,
        model,
        send_values,
      });
    } catch (err) {
      run.phase = "failed";
      run.error = failureLine(err, "The failed run could not be explained.");
      return;
    }
    run.task = result.task;
    if (result.agent === null) {
      run.phase = "done";
      return;
    }
    run.explained = true;
    const asked = `Explain and fix the failed run of ${nodeLabel}.`;
    aiStore.appendMessages({ role: "user", content: asked });
    const explanation = result.task.model_said?.text;
    if (explanation) {
      aiStore.appendMessages({
        role: "assistant",
        content: explanation,
        answeredBy: { provider: result.task.provider, model: result.task.model },
        sent: isSent(result.task.sent) ? result.task.sent : null,
      });
    }
    run.phase = "fixing";
    const agentStore = useAiAgentStore();
    await agentStore.start({
      ...result.agent,
      asked,
      flow_id: flowId,
      provider,
      model,
      send_values,
      verify_plan_completion: settings.verifyPlanCompletion,
    });
    run.staged = agentStore.status === "completed" && useAiDiffStore().currentDiff !== null;
    run.phase = "done";
  };

  /** The verdict core kept on the fix's task, so the card keeps it. */
  const judged = (flowId: number, verdict: Verdict | null, note: string | null): void => {
    const run = runs.value[flowId];
    if (!run?.task) return;
    const kept = verdict ? { verdict, note, at: new Date().toISOString() } : null;
    run.task = { ...run.task, verdict: kept };
  };

  return { runs, explainAndFix, judged };
});
