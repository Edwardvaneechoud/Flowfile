// The dock opens for a run, a preview or its logs, never for a tab that lives in its own window.
import { describe, expect, it, vi } from "vitest";
import {
  SIDE_PANEL_MIN_WIDTH,
  bottomDockOpen,
  closeBottomDock,
  dataTabVisible,
  sidePanelAvailable,
  sidePanelView,
  logsTabVisible,
  type BottomDockState,
} from "./bottomDockState";
import type { DrawerCtx } from "../../types/drawer.types";

const state = (overrides: Partial<BottomDockState> = {}): BottomDockState => ({
  previewNodeId: null,
  isShowingLogViewer: false,
  showFlowResult: false,
  tableOut: false,
  logsOut: false,
  ...overrides,
});

describe("bottomDockOpen", () => {
  it("opens for a previewed node or the log signal", () => {
    expect(bottomDockOpen(state())).toBe(false);
    expect(bottomDockOpen(state({ previewNodeId: 3 }))).toBe(true);
    expect(bottomDockOpen(state({ isShowingLogViewer: true }))).toBe(true);
  });

  it("ignores the trigger of a tab that is in its own window", () => {
    expect(bottomDockOpen(state({ previewNodeId: 3, tableOut: true }))).toBe(false);
    expect(bottomDockOpen(state({ isShowingLogViewer: true, logsOut: true }))).toBe(false);
    expect(
      bottomDockOpen(state({ previewNodeId: 3, isShowingLogViewer: true, tableOut: true })),
    ).toBe(true);
    expect(
      bottomDockOpen(state({ previewNodeId: 3, isShowingLogViewer: true, logsOut: true })),
    ).toBe(true);
    expect(
      bottomDockOpen(
        state({ previewNodeId: 3, isShowingLogViewer: true, tableOut: true, logsOut: true }),
      ),
    ).toBe(false);
  });
});

describe("the tabs", () => {
  it("hide while popped out", () => {
    expect(dataTabVisible(state())).toBe(true);
    expect(dataTabVisible(state({ tableOut: true }))).toBe(false);
    expect(logsTabVisible(state())).toBe(true);
    expect(logsTabVisible(state({ logsOut: true }))).toBe(false);
  });

  it("keeps results accessible even with both other tabs popped out", () => {
    expect(bottomDockOpen(state({ showFlowResult: true, tableOut: true, logsOut: true }))).toBe(
      true,
    );
  });
});

describe("side panel", () => {
  const wide = { dockOpen: true, activeTab: "results", bodyWidth: SIDE_PANEL_MIN_WIDTH };

  it("is available only on an open, wide Results tab", () => {
    expect(sidePanelAvailable(wide)).toBe(true);
    expect(sidePanelAvailable({ ...wide, bodyWidth: SIDE_PANEL_MIN_WIDTH - 1 })).toBe(false);
    expect(sidePanelAvailable({ ...wide, activeTab: "data" })).toBe(false);
    expect(sidePanelAvailable({ ...wide, activeTab: "logs" })).toBe(false);
    expect(sidePanelAvailable({ ...wide, dockOpen: false })).toBe(false);
  });

  const on = {
    available: true,
    panelOn: true,
    preferred: "logs" as const,
    logsVisible: true,
    dataVisible: true,
  };

  it("shows the preferred view, falls back to the other, and nothing when off", () => {
    expect(sidePanelView(on)).toBe("logs");
    expect(sidePanelView({ ...on, preferred: "data" })).toBe("data");
    expect(sidePanelView({ ...on, preferred: "data", dataVisible: false })).toBe("logs");
    expect(sidePanelView({ ...on, logsVisible: false })).toBe("data");
    expect(sidePanelView({ ...on, logsVisible: false, dataVisible: false })).toBeNull();
    expect(sidePanelView({ ...on, panelOn: false })).toBeNull();
    expect(sidePanelView({ ...on, available: false })).toBeNull();
  });
});

describe("closeBottomDock", () => {
  it("resets every flag that keeps the dock open", () => {
    const drawer = {
      clearPreview: vi.fn(),
      setActiveTab: vi.fn(),
      logTarget: { flowId: 1, nodeId: 2 },
    };
    const editor = {
      showFlowResult: true,
      hideLogViewerForThisRun: false,
      hideLogViewer: vi.fn(),
    };
    closeBottomDock({ drawer, editor } as unknown as Pick<DrawerCtx, "drawer" | "editor">);
    expect(drawer.clearPreview).toHaveBeenCalledOnce();
    expect(drawer.logTarget).toBeNull();
    expect(drawer.setActiveTab).toHaveBeenCalledWith("bottomDock", "results");
    expect(editor.showFlowResult).toBe(false);
    expect(editor.hideLogViewerForThisRun).toBe(true);
    expect(editor.hideLogViewer).toHaveBeenCalledOnce();
  });
});
