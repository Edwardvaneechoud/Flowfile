// @vitest-environment happy-dom
// The preview selection: locate uses the same reveal as the dock, and a flow whose Data
// is in its own window sends the node there instead of opening the dock.
import { setActivePinia, createPinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// flow-store reaches axios.config at import time; only its canvas handle and flow id matter here.
const mocks = vi.hoisted(() => ({ vueFlowInstance: null as Record<string, unknown> | null }));
vi.mock("./flow-store", () => ({
  useFlowStore: () => ({ flowId: 4, vueFlowInstance: mocks.vueFlowInstance }),
}));
vi.mock("element-plus", () => ({ ElMessage: { warning: vi.fn(), info: vi.fn() } }));

import { useDrawerStore } from "./drawer-store";
import { useEditorStore } from "./editor-store";
import { useResultsStore } from "./results-store";
import { useItemStore } from "../components/common/DraggableItem/stateStore";

const canvasAt = (zoom: number) => {
  const fitView = vi.fn();
  mocks.vueFlowInstance = { fitView, getViewport: () => ({ x: 0, y: 0, zoom }) };
  return fitView;
};

describe("selectNodeForPreview", () => {
  beforeEach(() => {
    setActivePinia(createPinia());
    mocks.vueFlowInstance = null;
  });

  it("locates the preview without reframing the entire canvas", () => {
    const fitView = canvasAt(0.5);
    useDrawerStore().selectNodeForPreview(3);
    expect(useEditorStore().locateRequest.nodeId).toBe(3);
    expect(fitView).not.toHaveBeenCalled();
  });

  it("still opens the data tab without a canvas", () => {
    const drawer = useDrawerStore();
    drawer.selectNodeForPreview(3);
    expect(drawer.previewNodeId).toBe(3);
    expect(drawer.activeTab.bottomDock).toBe("data");
  });
});

describe("opening the dock", () => {
  beforeEach(() => setActivePinia(createPinia()));

  it("sends a selected node to Data's window without blanking the dock", () => {
    useEditorStore().markPoppedOut("table", 4);
    const drawer = useDrawerStore();
    drawer.setActiveTab("bottomDock", "results");
    drawer.selectNodeForPreview(3);
    expect(drawer.activeTab.bottomDock).toBe("results");
    expect(drawer.popoutPreview[4].nodeId).toBe(3);
  });

  it("comes out from behind full-screen settings", () => {
    const items = useItemStore();
    items.items.rightDrawer = { fullScreen: true } as (typeof items.items)[string];
    const setFullScreen = vi.spyOn(items, "setFullScreen").mockImplementation(() => undefined);
    const drawer = useDrawerStore();
    drawer.showResults();
    expect(setFullScreen).not.toHaveBeenCalled(); // Settings is closed: nothing covers the dock
    useEditorStore().isDrawerOpen = true;
    expect(drawer.dockCovered).toBe(true);
    drawer.showFailure(2);
    expect(setFullScreen).toHaveBeenCalledWith("rightDrawer", false);
  });

  it("gives the pane beside Results back to the log once the preview is cleared", () => {
    const drawer = useDrawerStore();
    drawer.besideAvailable = true;
    drawer.showDataBeside(2);
    drawer.clearPreview();
    expect(drawer.besideView).toBe("logs");
  });
});

describe("setPreviewNode while the flow's Data window is out", () => {
  beforeEach(() => {
    setActivePinia(createPinia());
    mocks.vueFlowInstance = null;
  });

  it("sends the node to the window and leaves the dock as it is", () => {
    useEditorStore().markPoppedOut("table", 4);
    const drawer = useDrawerStore();
    drawer.setPreviewNode(3);
    expect(drawer.previewNodeId).toBeNull();
    expect(drawer.popoutPreview).toEqual({ 4: { nodeId: 3, token: 1 } });

    drawer.setPreviewNode(3);
    expect(drawer.popoutPreview[4]).toEqual({ nodeId: 3, token: 2 });
    expect(drawer.previewRefreshToken).toBe(0);
  });

  it("previews in the dock when the window is another flow's", () => {
    useEditorStore().markPoppedOut("table", 9);
    const drawer = useDrawerStore();
    drawer.setPreviewNode(3);
    expect(drawer.previewNodeId).toBe(3);
    expect(drawer.popoutPreview).toEqual({});
  });

  it("a canvas deselect never blanks the window", () => {
    useEditorStore().markPoppedOut("table", 4);
    const drawer = useDrawerStore();
    drawer.setPreviewNode(3);
    drawer.clearPreview();
    drawer.setPreviewNode(null);
    expect(drawer.popoutPreview[4]?.nodeId).toBe(3);
  });

  it("a results row click goes to the window too", () => {
    useEditorStore().markPoppedOut("table", 4);
    const drawer = useDrawerStore();
    drawer.selectNodeForPreview(3);
    expect(drawer.previewNodeId).toBeNull();
    expect(drawer.popoutPreview[4]?.nodeId).toBe(3);
  });
});

describe("the Data tab's move, a Save As and a window's Return", () => {
  beforeEach(() => {
    setActivePinia(createPinia());
  });

  it("takes the previewed node along when the tab pops out, and nothing when there is none", () => {
    const drawer = useDrawerStore();
    drawer.setPreviewNode(3);
    drawer.divertPreviewToWindow(4);
    expect(drawer.previewNodeId).toBeNull();
    expect(drawer.popoutPreview).toEqual({ 4: { nodeId: 3, token: 1 } });

    drawer.divertPreviewToWindow(4);
    expect(drawer.popoutPreview).toEqual({});
  });

  it("keeps each flow's window on its own node", () => {
    const drawer = useDrawerStore();
    drawer.setPreviewNode(3);
    drawer.divertPreviewToWindow(4);
    drawer.setPreviewNode(5);
    drawer.divertPreviewToWindow(9);
    expect(drawer.popoutPreview).toEqual({
      4: { nodeId: 3, token: 1 },
      9: { nodeId: 5, token: 1 },
    });
  });

  it("moves the window's node with a Save As and forgets it with the window", () => {
    const drawer = useDrawerStore();
    drawer.setPreviewNode(3);
    drawer.divertPreviewToWindow(4);
    drawer.movePopoutPreview(4, 9);
    expect(drawer.popoutPreview).toEqual({ 9: { nodeId: 3, token: 1 } });

    drawer.movePopoutPreview(4, 11);
    expect(drawer.popoutPreview).toEqual({ 9: { nodeId: 3, token: 1 } });

    drawer.forgetPopoutPreview(9);
    expect(drawer.popoutPreview).toEqual({});
  });

  it("numbers dock requests and forgets a consumed one", () => {
    const drawer = useDrawerStore();
    drawer.requestDock({ flowId: 4, tab: "data", nodeId: 3 });
    expect(drawer.dockRequest).toEqual({ flowId: 4, tab: "data", nodeId: 3, token: 1 });
    drawer.requestDock({ flowId: 4, tab: "logs" });
    expect(drawer.dockRequest).toEqual({ flowId: 4, tab: "logs", token: 2 });
    drawer.consumeDockRequest();
    expect(drawer.dockRequest).toBeNull();
  });
});

describe("showLogs, showFailure and the logs-beside choice", () => {
  beforeEach(() => {
    const stored = new Map<string, string>();
    vi.stubGlobal("localStorage", {
      getItem: (key: string) => stored.get(key) ?? null,
      setItem: (key: string, value: string) => stored.set(key, value),
    });
    setActivePinia(createPinia());
  });
  afterEach(() => vi.unstubAllGlobals());

  it("opens the Logs tab on a node's lines, or the log beside a wide Results tab", () => {
    const drawer = useDrawerStore();
    drawer.showLogs(3);
    expect(useEditorStore().showFlowResult).toBe(true);
    expect(useEditorStore().isShowingLogViewer).toBe(true);
    expect(drawer.logTarget).toEqual({ flowId: 4, nodeId: 3 });
    expect(drawer.activeTab.bottomDock).toBe("logs");

    drawer.besideAvailable = true;
    drawer.besideView = "data";
    drawer.setLogsBeside(false);
    drawer.showLogs();
    expect(drawer.activeTab.bottomDock).toBe("results");
    expect(drawer.besideView).toBe("logs");
    expect(drawer.logsBeside).toBe(true);
    expect(drawer.logTarget).toEqual({ flowId: 4, nodeId: 3 });
  });

  it("previews a node beside a wide Results tab, and refuses without room", () => {
    const drawer = useDrawerStore();
    expect(drawer.showDataBeside(2)).toBe(false);
    expect(drawer.previewNodeId).toBeNull();

    drawer.besideAvailable = true;
    drawer.setLogsBeside(false);
    expect(drawer.showDataBeside(2)).toBe(true);
    expect(drawer.previewNodeId).toBe(2);
    expect(drawer.besideView).toBe("data");
    expect(drawer.logsBeside).toBe(true);
  });

  it("opens Results with the failure selected", () => {
    const drawer = useDrawerStore();
    drawer.setActiveTab("bottomDock", "data");
    drawer.showFailure(7);
    expect(useResultsStore().diagnosticNode[4]).toBe(7);
    expect(drawer.activeTab.bottomDock).toBe("results");
    expect(useEditorStore().showFlowResult).toBe(true);
  });

  it("remembers whether logs sit beside Results, on by default", () => {
    expect(useDrawerStore().logsBeside).toBe(true);
    useDrawerStore().setLogsBeside(false);
    setActivePinia(createPinia());
    expect(useDrawerStore().logsBeside).toBe(false);
    expect(useDrawerStore().logsBesideActive).toBe(false);
  });
});
