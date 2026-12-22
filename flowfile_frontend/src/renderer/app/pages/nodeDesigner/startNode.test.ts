/**
 * `openNewNode`: unsaved designer work is asked about first and a navigation that fails starts
 * nothing; `startNewNode` is the Custom Nodes page's use of it.
 */

import { beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  calls: [] as string[],
  router: null as unknown as import("vue-router").Router,
  confirm: vi.fn(),
  designer: { isDirty: false, restoreAvailable: false, initialize: vi.fn(), newNode: vi.fn() },
  openAiDrawer: vi.fn(),
}));

vi.mock("element-plus", () => ({ ElMessageBox: { confirm: mocks.confirm } }));
vi.mock("../../router", async () => {
  const { createMemoryHistory, createRouter } = await import("vue-router");
  const router = createRouter({
    history: createMemoryHistory(),
    routes: [
      { path: "/", name: "home", component: {} },
      { path: "/nodeDesigner", name: "nodeDesigner", component: {} },
    ],
  });
  const push = router.push.bind(router);
  router.push = (to) => {
    mocks.calls.push("push");
    return push(to);
  };
  mocks.router = router;
  return { default: router };
});
vi.mock("../../stores/node-designer-store", () => ({ useNodeDesignerStore: () => mocks.designer }));
vi.mock("../../stores/editor-store", () => ({
  useEditorStore: () => ({ openAiDrawer: mocks.openAiDrawer }),
}));

import { openNewNode, startNewNode } from "./startNode";

let removeGuard: (() => void) | null = null;

beforeEach(async () => {
  vi.clearAllMocks();
  removeGuard?.();
  removeGuard = null;
  await mocks.router.push({ name: "home" });
  mocks.calls = [];
  mocks.designer.isDirty = false;
  mocks.designer.restoreAvailable = false;
  mocks.designer.newNode.mockImplementation(() => mocks.calls.push("newNode"));
  mocks.openAiDrawer.mockImplementation(() => mocks.calls.push("open"));
});

describe("openNewNode", () => {
  it("navigates, then starts the node", async () => {
    expect(await openNewNode()).toBe("new");

    expect(mocks.designer.initialize).toHaveBeenCalled();
    expect(mocks.confirm).not.toHaveBeenCalled();
    expect(mocks.router.currentRoute.value.name).toBe("nodeDesigner");
    expect(mocks.calls).toEqual(["push", "newNode"]);
  });

  it("counts a push to the page already on screen as reaching it", async () => {
    await mocks.router.push({ name: "nodeDesigner" });
    expect(await openNewNode()).toBe("new");
    expect(mocks.designer.newNode).toHaveBeenCalled();
  });

  it("starts nothing and resets nothing when the navigation fails", async () => {
    removeGuard = mocks.router.beforeEach(() => false);
    expect(await openNewNode()).toBe("none");
    removeGuard();
    removeGuard = mocks.router.beforeEach(() => {
      throw new Error("chunk failed");
    });
    expect(await openNewNode()).toBe("none");

    expect(mocks.designer.newNode).not.toHaveBeenCalled();
  });

  describe("with unsaved designer work", () => {
    beforeEach(() => {
      mocks.designer.isDirty = true;
    });

    it("discards it and starts the new node when the person confirms", async () => {
      mocks.confirm.mockResolvedValue("confirm");
      expect(await openNewNode()).toBe("new");

      const [text, , options] = mocks.confirm.mock.calls[0];
      expect(text).toMatch(/unsaved work/);
      expect(options).toMatchObject({
        confirmButtonText: "Discard and start new",
        cancelButtonText: "Open the unsaved node",
        distinguishCancelAndClose: true,
      });
      expect(mocks.calls).toEqual(["push", "newNode"]);
    });

    it("opens that node as it is on Open the unsaved node", async () => {
      mocks.confirm.mockRejectedValue("cancel");
      expect(await openNewNode()).toBe("kept");

      expect(mocks.calls).toEqual(["push"]);
      expect(mocks.designer.newNode).not.toHaveBeenCalled();
    });

    it("does nothing when the question is closed", async () => {
      mocks.designer.isDirty = false;
      mocks.designer.restoreAvailable = true;
      mocks.confirm.mockRejectedValue("close");
      expect(await openNewNode()).toBe("none");

      expect(mocks.calls).toEqual([]);
      expect(mocks.router.currentRoute.value.name).toBe("home");
    });
  });
});

describe("startNewNode", () => {
  it("starts a plain new node without the assistant", async () => {
    expect(await startNewNode(false)).toBe(true);
    expect(mocks.calls).toEqual(["push", "newNode"]);
  });

  it("shows the assistant for Build with AI, also on the unsaved node kept open", async () => {
    expect(await startNewNode(true)).toBe(true);
    expect(mocks.calls).toEqual(["push", "newNode", "open"]);

    mocks.calls = [];
    mocks.designer.isDirty = true;
    mocks.confirm.mockRejectedValue("cancel");
    expect(await startNewNode(true)).toBe(false);
    expect(mocks.calls).toEqual(["push", "open"]);
  });

  it("shows no assistant when nothing opened", async () => {
    mocks.designer.restoreAvailable = true;
    mocks.confirm.mockRejectedValue("close");
    expect(await startNewNode(true)).toBe(false);
    expect(mocks.openAiDrawer).not.toHaveBeenCalled();
  });
});
