// Undo and redo of the open flow, for the toolbar, the shortcuts and the assistant's Undo button.
import { ElMessage } from "element-plus";
import { FlowApi } from "../../api";
import { isAssistantParked } from "../../features/assistant/assistantParking";
import { whenMutationsIdle } from "../../services/axios.config";
import { flushPendingEdits } from "../../services/mutationChannel";
import { recoverFromFailedMutation } from "../../services/mutationFailure";
import { useAiDiffStore } from "../../stores/ai-diff-store";
import { useNodeStore } from "../../stores/column-store";
import { useDrawerStore } from "../../stores/drawer-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowStore } from "../../stores/flow-store";
import { useResultsStore } from "../../stores/results-store";
import type { UndoRedoResult } from "../../types";
import { prepareHistoryAction, type HistoryAction } from "./historyAction";
import { recordHistoryStep } from "./historyStep";

export interface PressOptions {
  /** Act only while this flow is the open one. */
  flowId?: number;
  /** Read the history from core first: nothing on screen may have shown the flow's last change yet. */
  fresh?: boolean;
}

/** `done`: the flow changed; `nothing`: there was no step to undo or redo; `failed`: it did not run. */
export type PressOutcome = "done" | "nothing" | "failed";

// Presses run one after another, so each sees the history its predecessor left.
let pressChain: Promise<unknown> = Promise.resolve();

/**
 * Close the drawer, saving only the user's edits there (they become the step undone); a
 * refused save reports itself and keeps the drawer open.
 */
const closeSettingsDrawer = async (): Promise<boolean> => {
  const editorStore = useEditorStore();
  if ((await editorStore.executeDrawCloseFunctionOnce({ userEditsOnly: true }, true)) === false) {
    return false;
  }
  useNodeStore().nodeId = -1;
  editorStore.activeDrawerComponent = null;
  return true;
};

const isNothingToDo = (result: UndoRedoResult) =>
  /^nothing to (undo|redo)/i.test(result.error_message ?? "");

const runHistoryAction = async (
  action: HistoryAction,
  { flowId: expected, fresh }: PressOptions,
): Promise<PressOutcome> => {
  const flowStore = useFlowStore();
  if (expected !== undefined && flowStore.flowId !== expected) return "failed";
  if (fresh) {
    flowStore.updateHistoryState(await FlowApi.getHistoryStatus(flowStore.flowId));
  }
  const canRun = (candidate: HistoryAction): boolean =>
    candidate === "undo" ? flowStore.canUndo : flowStore.canRedo;
  const drawerHasPendingEdits = (): boolean => useEditorStore().hasPendingDrawerEdits();
  const flowId = await prepareHistoryAction(action, {
    flowId: () => flowStore.flowId,
    canRun,
    drawerHasPendingEdits,
    closeDrawer: closeSettingsDrawer,
    flushPendingEdits,
    whenMutationsIdle,
  });
  if (flowId === null) {
    // With a step still there the press was stopped: a refused drawer save, or another flow opened.
    return canRun(action) || (action === "undo" && drawerHasPendingEdits()) ? "failed" : "nothing";
  }
  if (expected !== undefined && flowId !== expected) return "failed";
  let result: UndoRedoResult;
  try {
    result = action === "undo" ? await FlowApi.undo(flowId) : await FlowApi.redo(flowId);
  } catch (error) {
    recoverFromFailedMutation(error, `Could not ${action}`);
    return "failed";
  }
  if (!result.success) {
    if (isNothingToDo(result)) return "nothing";
    // A restore that failed part-way may still have changed the graph.
    ElMessage.error(result.error_message || `Could not ${action}`);
    flowStore.requestReload();
    return "failed";
  }
  // The assistant's own window keeps the conversation while it has it, and marks the step there.
  const description = result.action_description ?? null;
  recordHistoryStep({ flowId, action, description });
  if (!isAssistantParked()) useAiDiffStore().noteHistoryStep(flowId, action, description);
  // Restore rebuilds the nodes, so the flow's run results no longer describe them.
  if (flowStore.flowId !== flowId) return "done";
  useResultsStore().clearFlowResults(flowId);
  useDrawerStore().clearPreview();
  flowStore.requestReload();
  return "done";
};

/** One press of Undo or Redo on the open flow, and what came of it. */
export const pressHistory = (
  action: HistoryAction,
  options: PressOptions = {},
): Promise<PressOutcome> => {
  const press = pressChain
    .then(() => runHistoryAction(action, options))
    .catch((error): PressOutcome => {
      console.error(`Failed to ${action}:`, error);
      return "failed";
    });
  pressChain = press;
  return press;
};
