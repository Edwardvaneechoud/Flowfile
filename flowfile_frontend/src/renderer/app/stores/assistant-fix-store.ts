// "Explain and fix" per flow: core explains the failed run, then the staged agent proposes the fix.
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
    const explanation = result.task.model_said?.text;
    aiStore.appendToFlowTrail(
      flowId,
      { role: "user", content: asked },
      ...(explanation
        ? [
            {
              role: "assistant" as const,
              content: explanation,
              answeredBy: { provider: result.task.provider, model: result.task.model },
              sent: isSent(result.task.sent) ? result.task.sent : null,
            },
          ]
        : []),
    );
    // The agent runs on the flow shown; one the person left meanwhile keeps the explanation only.
    if (aiStore.trailFlowId !== flowId) {
      run.phase = "done";
      return;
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
