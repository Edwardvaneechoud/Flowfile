/**
 * Drawer store: the small extra state the unified tabbed-drawer system needs — which tab is active
 * per drawer, which node the bottom dock previews, and what the dock and a flow's Data window hand
 * each other.
 */
import { defineStore } from "pinia";
import { useEditorStore } from "./editor-store";
import { useFlowStore } from "./flow-store";
import { useResultsStore } from "./results-store";
import { useItemStore } from "../components/common/DraggableItem/stateStore";
import type { SideView } from "../views/DesignerView/bottomDockState";

export type DockTab = "results" | "data" | "logs";

/**
 * Open the dock on this tab once the flow is loaded: a window's Return, or a run's toast clicked on
 * another page. `nodeId` is Data's node, or the failure to select on Results.
 */
export interface DockRequest {
  flowId: number;
  tab: DockTab;
  nodeId?: number;
  handle?: string;
  token: number;
}

/** The node a flow's Data window shows and how often the designer sent one (a repeat is a re-read). */
export interface WindowPreview {
  handle?: string;
  nodeId: number;
  token: number;
}

const LOGS_BESIDE_KEY = "flowfile.dock.logsBeside.v1";

function readLogsBeside(): boolean {
  try {
    return globalThis.localStorage?.getItem(LOGS_BESIDE_KEY) !== "false";
  } catch {
    return true;
  }
}

const nextPreview = (
  previous: WindowPreview | undefined,
  nodeId: number,
  handle?: string,
): WindowPreview => ({
  handle,
  nodeId,
  token: (previous?.token ?? 0) + 1,
});

export const useDrawerStore = defineStore("drawer", {
  state: () => ({
    activeTab: {} as Record<string, string>, // drawerId -> tabId
    previewNodeId: null as number | null, // node whose data the bottom dock shows (null = placeholder)
    previewFromFailure: undefined as number | undefined,
    previewHandle: undefined as string | undefined,
    // The pane beside Results is on, for Logs or Data (the user's choice).
    logsBeside: readLogsBeside(),
    // Written by TabbedDrawer: true while Logs is rendered beside Results.
    logsBesideActive: false,
    // What the pane beside Results prefers to show; Data once a node is previewed there.
    besideView: "logs" as SideView,
    // Written by TabbedDrawer: Results is active in a dock wide enough for a pane beside it.
    besideAvailable: false,
    // Written by TabbedDrawer: true while the failure Data was opened from sits beside it.
    failureBesideActive: false,
    logTarget: null as { flowId: number; nodeId: number } | null,
    previewRefreshToken: 0, // bump to force a re-fetch of the SAME node
    // Per flow: setPreviewNode writes here, not the dock, while that flow's Data is in its window.
    popoutPreview: {} as Record<number, WindowPreview>,
    // Canvas consumes it for the loaded flow only: the flow-switch watcher hides every panel first.
    dockRequest: null as DockRequest | null,
  }),
  getters: {
    /** Settings in full screen covers the whole canvas, the dock included. */
    dockCovered(): boolean {
      return useEditorStore().isDrawerOpen && !!useItemStore().items.rightDrawer?.fullScreen;
    },
  },
  actions: {
    /** Brings the dock in view, also from behind a full-screen Settings drawer. */
    frontDock() {
      const items = useItemStore();
      if (this.dockCovered) items.setFullScreen("rightDrawer", false);
      items.bringToFront("bottomDock");
    },
    setLogsBeside(value: boolean) {
      this.logsBeside = value;
      try {
        globalThis.localStorage?.setItem(LOGS_BESIDE_KEY, String(value));
      } catch {
        // Storage may be unavailable; the choice then lasts for this session.
      }
    },
    /** Opens the dock on Results. */
    showResults() {
      useEditorStore().showFlowResult = true;
      this.setActiveTab("bottomDock", "results");
      this.frontDock();
    },
    /** Opens the dock on Results with this failure selected. */
    showFailure(nodeId: number) {
      useResultsStore().revealFailure(useFlowStore().flowId, nodeId);
      this.showResults();
    },
    /** Opens the log, beside Results when it is shown there, else on the Logs tab. */
    showLogs(nodeId?: number) {
      const editor = useEditorStore();
      editor.showFlowResult = true;
      editor.isShowingLogViewer = true;
      if (nodeId != null) this.logTarget = { flowId: useFlowStore().flowId, nodeId };
      if (this.besideAvailable) {
        this.besideView = "logs";
        this.setLogsBeside(true);
        this.setActiveTab("bottomDock", "results");
      } else {
        this.setActiveTab("bottomDock", "logs");
      }
      this.frontDock();
    },
    /** Previews a node beside Results; false when the dock has no room for it (use the Data tab). */
    showDataBeside(nodeId: number, handle?: string): boolean {
      if (!this.besideAvailable) return false;
      this.setPreviewNode(nodeId, handle);
      this.besideView = "data";
      this.setLogsBeside(true);
      this.frontDock();
      return true;
    },
    setActiveTab(drawerId: string, tabId: string) {
      this.activeTab[drawerId] = tabId;
    },
    /**
     * Re-selecting the already-previewed node bumps the token (re-fetch) instead of being a no-op —
     * replaces Canvas's old `needsLoad`/`dataLength` check. While the flow's Data is in its own
     * window the node goes there and the dock stays as it is.
     */
    setPreviewNode(nodeId: number | null, handle?: string, fromFailure?: number) {
      this.previewFromFailure = fromFailure;
      const flowId = useFlowStore().flowId;
      if (nodeId !== null && useEditorStore().isPoppedOut("table", flowId)) {
        this.popoutPreview[flowId] = nextPreview(this.popoutPreview[flowId], nodeId, handle);
        return;
      }
      this.previewHandle = handle;
      if (nodeId !== null && nodeId === this.previewNodeId) {
        this.previewRefreshToken++;
      } else {
        this.previewNodeId = nodeId;
      }
    },
    // A canvas deselect leaves the window on its node; the pane beside Results is the log's again.
    clearPreview() {
      this.besideView = "logs";
      this.previewFromFailure = undefined;
      this.previewHandle = undefined;
      this.previewNodeId = null;
    },
    /** The Data tab moved to its window: the node it showed goes along; with none, nothing does. */
    divertPreviewToWindow(flowId: number) {
      if (this.previewNodeId !== null) {
        this.popoutPreview[flowId] = nextPreview(
          this.popoutPreview[flowId],
          this.previewNodeId,
          this.previewHandle,
        );
      } else {
        delete this.popoutPreview[flowId];
      }
      this.previewNodeId = null;
    },
    /** A Save As: the window's node follows the flow to its new id. */
    movePopoutPreview(from: number, to: number) {
      const preview = this.popoutPreview[from];
      if (!preview) return;
      delete this.popoutPreview[from];
      this.popoutPreview[to] = preview;
    },
    /** The flow's Data window is gone. */
    forgetPopoutPreview(flowId: number) {
      delete this.popoutPreview[flowId];
    },
    requestDock(request: Omit<DockRequest, "token">) {
      this.dockRequest = { ...request, token: (this.dockRequest?.token ?? 0) + 1 };
    },
    consumeDockRequest() {
      this.dockRequest = null;
    },
    /** Shows a node's data and the node: beside a wide Results tab, on Data, or in Data's window. */
    selectNodeForPreview(nodeId: number) {
      const inWindow = useEditorStore().isPoppedOut("table", useFlowStore().flowId);
      const beside = !inWindow && this.showDataBeside(nodeId);
      if (!beside) this.setPreviewNode(nodeId);
      useEditorStore().requestLocate(nodeId);
      // The dock has no Data tab while its window is open.
      if (inWindow) return;
      if (!beside) this.setActiveTab("bottomDock", "data");
      this.frontDock();
    },
  },
});
