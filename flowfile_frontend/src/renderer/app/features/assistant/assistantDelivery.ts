/**
 * `deliverToAssistant` is the one way a main-window page starts assistant work: here while docked,
 * else posted to the AI window, since this window's parked stores only mirror it.
 */
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { useAiNodeDesignerStore } from "../../stores/ai-node-designer-store";
import { useAiStore } from "../../stores/ai-store";
import type { AssistantEntry, AssistantEntryKind } from "./assistantEntries";
import { isAssistantParked } from "./assistantParking";
import { assistantHost } from "./host";
import { sendEntryToAiWindow, sendRekeyToAiWindow } from "./host/mainBridge";

export type { AssistantEntry } from "./assistantEntries";

/** The toast after Add description to all nodes. */
export const bulkDescriptionsText = (
  result: { succeeded: number; failed: number; aborted: boolean },
  total: number,
): { type: "success" | "warning"; message: string } => {
  const { succeeded, failed, aborted } = result;
  if (aborted) return { type: "warning", message: `Aborted. Updated ${succeeded} of ${total}.` };
  if (failed === 0) {
    return {
      type: "success",
      message: `Updated ${succeeded} description${succeeded === 1 ? "" : "s"}.`,
    };
  }
  return { type: "warning", message: `Updated ${succeeded} of ${total} (${failed} failed).` };
};

type Runner<K extends AssistantEntryKind> = (
  entry: Extract<AssistantEntry, { kind: K }>,
) => Promise<boolean>;

/** Each entry against this window's stores; true when the work went out (a card's question was asked). */
const RUNNERS: { [K in AssistantEntryKind]: Runner<K> } = {
  explainRunFailure: async ({ flowId, nodeId, error, nodeName }) => {
    await useAiStore().explainRunFailure(flowId, nodeId, error, nodeName ?? undefined);
    return true;
  },
  generateDocumentation: async ({ flowId, flowName }) => {
    await useAiStore().generateDocumentation(flowId, flowName ?? undefined);
    return true;
  },
  inlineAction: async ({ flowId, nodeId, action, nodeName }) => {
    await useAiStore().runInlineAction(flowId, nodeId, action, nodeName ?? undefined);
    return true;
  },
  lineageQuestion: async ({ flowId, question, focusNodeId }) => {
    await useAiStore().askLineageQuestion(flowId, question, focusNodeId ?? undefined);
    return true;
  },
  bulkDescriptions: async ({ flowId, nodeIds }) => {
    const result = await useAiStore().runBulkAddDescriptions(flowId, nodeIds);
    const { type, message } = bulkDescriptionsText(result, nodeIds.length);
    // The toast shows where the person is: the window showing the app.
    void assistantHost()
      .run({ type: "notify", level: type, message })
      .catch(() => undefined);
    return true;
  },
  stageDiff: async ({ diff }) => {
    useAiDiffStore().setCurrentDiff(diff);
    useAiStore().openAiDrawer();
    return true;
  },
  askFromCard: ({ body }) => useAiStore().askFromCard(body),
  showAnswer: async ({ taskId }) => {
    useAiStore().showAnswer(taskId);
    return true;
  },
  forgetAnswer: async ({ taskId }) => {
    useAiStore().forgetAsk(taskId);
    return true;
  },
  nodeChip: async () => {
    useAiNodeDesignerStore().showChip();
    return true;
  },
};

/** Whether the AI window comes forward for the entry, as the dock opens for it today. */
const REVEALS: Record<AssistantEntryKind, boolean> = {
  explainRunFailure: true,
  generateDocumentation: true,
  inlineAction: true,
  lineageQuestion: true,
  bulkDescriptions: false,
  stageDiff: true,
  askFromCard: true,
  showAnswer: true,
  forgetAnswer: false,
  nodeChip: true,
};

/** Carries out one entry in this window. */
export const runAssistantEntry = (entry: AssistantEntry): Promise<boolean> =>
  (RUNNERS[entry.kind] as Runner<AssistantEntryKind>)(entry);

/** Runs the entry here or in the AI window, which comes forward; false when it did not go out. */
export const deliverToAssistant = async (entry: AssistantEntry): Promise<boolean> => {
  if (!isAssistantParked()) return runAssistantEntry(entry);
  try {
    const sent = sendEntryToAiWindow(entry);
    if (!sent) throw new Error("No bridge to the AI window runs in this window.");
    await sent;
  } catch (error) {
    console.warn("[assistant] not delivered to the AI window:", error);
    return false;
  }
  if (REVEALS[entry.kind]) void assistantHost().run({ type: "revealAssistant" });
  return true;
};

/** After a Save As, moves the conversation's flow references here and in the AI window if out. */
export const rekeyAssistantFlow = (from: number, to: number): void => {
  useAiStore().rekeyFlow(from, to);
  if (isAssistantParked()) sendRekeyToAiWindow({ from, to });
};
