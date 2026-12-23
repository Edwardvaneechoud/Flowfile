/**
 * The bottom dock's open and tab predicates, pure: a tab whose panel moved to its own window is
 * hidden, and its trigger (a previewed node, a run's log signal) no longer opens the dock.
 */
import type { DrawerCtx } from "../../types/drawer.types";

export interface BottomDockState {
  showFlowResult: boolean;
  previewNodeId: number | null;
  isShowingLogViewer: boolean;
  tableOut: boolean;
  logsOut: boolean;
}

export const readBottomDockState = ({ drawer, editor, flow }: DrawerCtx): BottomDockState => ({
  showFlowResult: editor.showFlowResult,
  previewNodeId: drawer.previewNodeId,
  isShowingLogViewer: editor.isShowingLogViewer,
  tableOut: editor.isPoppedOut("table", flow.flowId),
  logsOut: editor.isPoppedOut("logs", flow.flowId),
});

export const bottomDockOpen = (state: BottomDockState): boolean =>
  !!state.showFlowResult ||
  (state.previewNodeId !== null && !state.tableOut) ||
  (state.isShowingLogViewer && !state.logsOut);

export const dataTabVisible = (state: BottomDockState): boolean => !state.tableOut;

export const logsTabVisible = (state: BottomDockState): boolean => !state.logsOut;

/** Docks this wide (px of dock body) can show Logs or Data beside Results. */
export const SIDE_PANEL_MIN_WIDTH = 900;
/** Docks this wide (px of dock body) show a failure beside the Data it was opened from. */
export const FAILURE_BESIDE_MIN_WIDTH = 720;
/** Below this dock width the header's run summary hides. */
export const HEADER_STATUS_MIN_WIDTH = 520;

export type SideView = "logs" | "data";

/** Results is active in an open dock wide enough for a pane beside it. */
export const sidePanelAvailable = (args: {
  dockOpen: boolean;
  activeTab: string;
  bodyWidth: number;
}): boolean =>
  args.dockOpen && args.activeTab === "results" && args.bodyWidth >= SIDE_PANEL_MIN_WIDTH;

/** What the pane beside Results shows: the preferred view, else the other one, else nothing. */
export const sidePanelView = (args: {
  available: boolean;
  panelOn: boolean;
  preferred: SideView;
  logsVisible: boolean;
  dataVisible: boolean;
}): SideView | null => {
  if (!args.available || !args.panelOn) return null;
  const shown = { logs: args.logsVisible, data: args.dataVisible };
  if (shown[args.preferred]) return args.preferred;
  const other: SideView = args.preferred === "logs" ? "data" : "logs";
  return shown[other] ? other : null;
};

/**
 * Closes the dock: the minimize button and the header toggle both call this. A run in progress
 * leaves it closed; the next run may open it again.
 */
export function closeBottomDock({ drawer, editor }: Pick<DrawerCtx, "drawer" | "editor">) {
  drawer.clearPreview();
  drawer.logTarget = null;
  drawer.setActiveTab("bottomDock", "results");
  editor.showFlowResult = false;
  editor.hideLogViewerForThisRun = true;
  editor.hideLogViewer();
}
