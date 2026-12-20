// Opens the Node Designer on a new node, from the chat's offer or the Custom Nodes page.
import { ElMessageBox } from "element-plus";
import { isNavigationFailure, NavigationFailureType } from "vue-router";
import { FLOWLESS_FLOW_ID } from "../../../lib/popoutWindow";
import router from "../../router";
import { useAiNodeDesignerStore } from "../../stores/ai-node-designer-store";
import { useAiStore } from "../../stores/ai-store";
import { useEditorStore } from "../../stores/editor-store";
import { useNodeDesignerStore } from "../../stores/node-designer-store";

export const UNSAVED_NODE_TEXT =
  "The Node Designer holds a node with unsaved work. Starting a new node discards that work.";

export const DOCK_TO_BUILD_TEXT =
  "The assistant is in its own window, which cannot build nodes. Dock it back to build with AI.";

/** Whether the assistant is in its own window, whose chat builds no custom nodes. */
export const assistantInOwnWindow = (): boolean =>
  useEditorStore().isPoppedOut("ai", FLOWLESS_FLOW_ID);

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
 * Starts a new node in the Node Designer, the request (if any) carried over in memory and answered
 * there as the first node reply; `ai` opens the assistant. Unsaved designer work is asked about first,
 * since a new node deletes its draft: the person may discard it, open that node as it is (no request
 * goes along), or close the question, which changes nothing. Resolves whether a new node was started.
 */
export async function startNodeBuild(
  request: string | null,
  options: { ai: boolean; offerId?: number },
): Promise<boolean> {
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
      if (action !== "cancel") return false;
      if ((await reached("nodeDesigner")) && options.ai) useEditorStore().openAiDrawer();
      return false;
    }
  }
  if (!(await reached("nodeDesigner"))) return false;
  // Handed before the new draft, so the chat takes it when the node chip for that draft appears.
  if (request) useAiNodeDesignerStore().hand(request);
  designer.newNode();
  if (options.ai) useEditorStore().openAiDrawer();
  if (options.offerId !== undefined) useAiStore().noteNodeOffer(options.offerId);
  return true;
}
