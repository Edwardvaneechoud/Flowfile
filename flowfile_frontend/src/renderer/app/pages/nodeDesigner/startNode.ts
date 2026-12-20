// Opens the Node Designer on a new node, for the chat (through the assistant host) and the Custom Nodes page.
import { ElMessageBox } from "element-plus";
import { isNavigationFailure, NavigationFailureType } from "vue-router";
import type { NewNodeOutcome } from "../../features/assistant/host/types";
import router from "../../router";
import { useEditorStore } from "../../stores/editor-store";
import { useNodeDesignerStore } from "../../stores/node-designer-store";

export const UNSAVED_NODE_TEXT =
  "The Node Designer holds a node with unsaved work. Starting a new node discards that work.";

/** Whether a navigation reached the page: a push to the page already on screen counts too. */
async function reached(name: string): Promise<boolean> {
  try {
    const failure = await router.push({ name });
    return !failure || isNavigationFailure(failure, NavigationFailureType.duplicated);
  } catch {
    return false;
  }
}

/**
 * Opens the Node Designer on a new node. Unsaved designer work is asked about first, since a new
 * node deletes its draft: the person may discard it (`new`), open that node as it is (`kept`), or
 * close the question, which changes nothing (`none`, as when the page could not be reached).
 */
export async function openNewNode(): Promise<NewNodeOutcome> {
  const designer = useNodeDesignerStore();
  designer.initialize();
  if (designer.isDirty || designer.restoreAvailable) {
    try {
      await ElMessageBox.confirm(UNSAVED_NODE_TEXT, "Unsaved node", {
        confirmButtonText: "Discard and start new",
        cancelButtonText: "Open the unsaved node",
        distinguishCancelAndClose: true,
        type: "warning",
      });
    } catch (action) {
      if (action !== "cancel") return "none";
      return (await reached("nodeDesigner")) ? "kept" : "none";
    }
  }
  if (!(await reached("nodeDesigner"))) return "none";
  designer.newNode();
  return "new";
}

/** The Custom Nodes page's New node and Build with AI; `ai` shows the assistant, wherever it is. */
export async function startNewNode(ai: boolean): Promise<boolean> {
  const outcome = await openNewNode();
  if (outcome !== "none" && ai) useEditorStore().openAiDrawer();
  return outcome === "new";
}
