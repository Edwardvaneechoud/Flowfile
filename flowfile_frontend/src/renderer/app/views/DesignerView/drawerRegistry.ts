// Single source of truth for the designer's tabbed drawers. Adding/moving a view
// is a one-entry edit here — TabbedDrawer renders each from this declarative data.
import { markRaw } from "vue";
import NodeSettingsDrawer from "./NodeSettingsDrawer.vue";
import LogViewer from "./LogViewer/LogViewer.vue";
import FlowResults from "../../features/designer/editor/results.vue";
import DataPreview from "../../features/designer/dataPreview.vue";
import type { DrawerDef } from "../../types/drawer.types";
import {
  bottomDockOpen,
  closeBottomDock,
  dataTabVisible,
  logsTabVisible,
  readBottomDockState,
} from "./bottomDockState";

export const drawers: DrawerDef[] = [
  {
    id: "rightDrawer",
    side: "right",
    initialWidth: 600,
    // Fixed width; height tracks the canvas (keeps its gap) instead of filling.
    // Flush to the canvas top; Canvas derives its default height so the bottom
    // edge meets the bottom dock.
    heightBehaviour: "scale",
    allowFullScreen: true,
    // Settings only; the code generator is DesignerView's split pane.
    visibleWhen: ({ editor }) => editor.isDrawerOpen,
    onMinimize: async ({ editor, node }) => {
      // Save first: closing unmounts the Settings tab before its nodeId watcher can.
      if (editor.isDrawerOpen && node.nodeId !== -1 && !(await editor.saveDrawerBeforeLeave())) {
        return false;
      }
      editor.isDrawerOpen = false;
      editor.activeDrawerComponent = null;
    },
    tabs: [
      {
        id: "settings",
        label: "Settings",
        component: markRaw(NodeSettingsDrawer),
        // Singleton (no remountKey): NodeSettingsDrawer's own watcher handles the
        // node switch + Apply/pushNodeData lifecycle while it stays mounted.
        visibleWhen: ({ editor }) => editor.isDrawerOpen,
      },
    ],
  },
  {
    id: "bottomDock",
    side: "bottom",
    // Width tracks the canvas (keeps its gap); height stays fixed px. The
    // left default comes from Canvas (the live width of the docked palette),
    // so the dock starts right next to Data actions.
    widthBehaviour: "scale",
    allowFullScreen: true,
    // Opens for a run, a preview or the header toggle; Results · Data · Logs, in that order.
    visibleWhen: (ctx) => bottomDockOpen(readBottomDockState(ctx)),
    onMinimize: (ctx) => closeBottomDock(ctx),
    tabs: [
      {
        id: "results",
        label: "Results",
        component: markRaw(FlowResults),
        visibleWhen: () => true,
      },
      {
        id: "data",
        label: "Data",
        component: markRaw(DataPreview),
        // The Data window owns this tab while it is popped out.
        visibleWhen: (ctx) => dataTabVisible(readBottomDockState(ctx)),
        popout: { kind: "table", enabled: ({ flow }) => flow.flowId > 0 },
        props: ({ drawer, editor }) => ({
          graphVersion: editor.graphVersion,
          nodeId: drawer.previewNodeId,
          requestedHandle: drawer.previewHandle,
          refreshToken: drawer.previewRefreshToken,
        }),
      },
      {
        id: "logs",
        label: "Logs",
        component: markRaw(LogViewer),
        // TabbedDrawer may also show it beside Results; one viewer, one stream.
        visibleWhen: (ctx) => logsTabVisible(readBottomDockState(ctx)),
        props: () => ({
          inDesigner: true,
        }),
        popout: { kind: "logs", enabled: ({ flow }) => flow.flowId > 0 },
      },
    ],
  },
];
