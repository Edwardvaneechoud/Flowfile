/**
 * The one way a page of the main window starts assistant work: `deliverToAssistant(entry)`. While the
 * assistant is docked the entry runs here, as before; while it has its own window this window's stores
 * only mirror that window (they are parked), so the entry is posted there and runs in it: through the
 * main bridge, which holds it until that window listens, so an entry made while it is still opening
 * arrives after its conversation. Either way `runAssistantEntry` is the one place each entry is
 * carried out.
 */
import { useAiDiffStore } from "../../stores/ai-diff-store";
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
};

/** Carries out one entry in this window. */
export const runAssistantEntry = (entry: AssistantEntry): Promise<boolean> =>
  (RUNNERS[entry.kind] as Runner<AssistantEntryKind>)(entry);

/**
 * Starts the entry where the conversation is: here while docked, else in the AI window, which comes
 * forward for it. False when it did not go out (the AI window could not be reached, or a card's
 * question was refused here).
 */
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

/**
 * A Save As made in this window gave a flow a new id: the conversation's references move here and,
 * while the assistant has its own window, there too, since this window's stores only mirror it.
 */
export const rekeyAssistantFlow = (from: number, to: number): void => {
  useAiStore().rekeyFlow(from, to);
  if (isAssistantParked()) sendRekeyToAiWindow({ from, to });
};
