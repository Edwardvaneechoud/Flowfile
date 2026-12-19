/**
 * `startNodeBuild`: unsaved designer work is asked about first, the request is handed before the new
 * draft starts, and a navigation that fails starts nothing.
 */

import { beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  calls: [] as string[],
  router: null as unknown as import("vue-router").Router,
  confirm: vi.fn(),
  designer: { isDirty: false, restoreAvailable: false, initialize: vi.fn(), newNode: vi.fn() },
  hand: vi.fn(),
  openAiDrawer: vi.fn(),
  noteNodeOffer: vi.fn(),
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
vi.mock("../../stores/ai-node-designer-store", () => ({
  useAiNodeDesignerStore: () => ({ hand: mocks.hand }),
}));
vi.mock("../../stores/editor-store", () => ({
  useEditorStore: () => ({ openAiDrawer: mocks.openAiDrawer }),
}));
vi.mock("../../stores/ai-store", () => ({
  useAiStore: () => ({ noteNodeOffer: mocks.noteNodeOffer }),
}));

import { startNodeBuild } from "./startNode";

let removeGuard: (() => void) | null = null;

beforeEach(async () => {
  vi.clearAllMocks();
  removeGuard?.();
  removeGuard = null;
  await mocks.router.push({ name: "home" });
  mocks.calls = [];
  mocks.designer.isDirty = false;
  mocks.designer.restoreAvailable = false;
  mocks.hand.mockImplementation(() => mocks.calls.push("hand"));
  mocks.designer.newNode.mockImplementation(() => mocks.calls.push("newNode"));
  mocks.openAiDrawer.mockImplementation(() => mocks.calls.push("open"));
});

describe("startNodeBuild", () => {
  it("navigates, hands the request, then starts the node, and marks the offer answered", async () => {
    expect(await startNodeBuild("a node that trims text", { ai: true, offerId: 9 })).toBe(true);

    expect(mocks.designer.initialize).toHaveBeenCalled();
    expect(mocks.confirm).not.toHaveBeenCalled();
    expect(mocks.router.currentRoute.value.name).toBe("nodeDesigner");
    expect(mocks.calls).toEqual(["push", "hand", "newNode", "open"]);
    expect(mocks.hand).toHaveBeenCalledWith("a node that trims text");
    expect(mocks.noteNodeOffer).toHaveBeenCalledWith(9);
  });

  it("starts a plain new node without the assistant or a request", async () => {
    expect(await startNodeBuild(null, { ai: false })).toBe(true);
    expect(mocks.calls).toEqual(["push", "newNode"]);
  });

  it("counts a push to the page already on screen as reaching it", async () => {
    await mocks.router.push({ name: "nodeDesigner" });
    expect(await startNodeBuild(null, { ai: true })).toBe(true);
    expect(mocks.designer.newNode).toHaveBeenCalled();
  });

  it("starts nothing and resets nothing when the navigation fails", async () => {
    removeGuard = mocks.router.beforeEach(() => false);
    expect(await startNodeBuild("x", { ai: true, offerId: 1 })).toBe(false);
    removeGuard();
    removeGuard = mocks.router.beforeEach(() => {
      throw new Error("chunk failed");
    });
    expect(await startNodeBuild("x", { ai: true, offerId: 1 })).toBe(false);

    expect(mocks.hand).not.toHaveBeenCalled();
    expect(mocks.designer.newNode).not.toHaveBeenCalled();
    expect(mocks.noteNodeOffer).not.toHaveBeenCalled();
  });

  describe("with unsaved designer work", () => {
    beforeEach(() => {
      mocks.designer.isDirty = true;
    });

    it("discards it and starts the new node when the person confirms", async () => {
      mocks.confirm.mockResolvedValue("confirm");
      expect(await startNodeBuild("x", { ai: true })).toBe(true);

      const [text, , options] = mocks.confirm.mock.calls[0];
      expect(text).toMatch(/unsaved work/);
      expect(options).toMatchObject({
        confirmButtonText: "Discard and start new",
        cancelButtonText: "Open the unsaved node",
        distinguishCancelAndClose: true,
      });
      expect(mocks.calls).toEqual(["push", "hand", "newNode", "open"]);
    });

    it("opens that node as it is on Open the unsaved node, with no request", async () => {
      mocks.confirm.mockRejectedValue("cancel");
      expect(await startNodeBuild("x", { ai: true, offerId: 3 })).toBe(false);

      expect(mocks.calls).toEqual(["push", "open"]);
      expect(mocks.hand).not.toHaveBeenCalled();
      expect(mocks.designer.newNode).not.toHaveBeenCalled();
      expect(mocks.noteNodeOffer).not.toHaveBeenCalled();
    });

    it("does nothing when the question is closed", async () => {
      mocks.designer.isDirty = false;
      mocks.designer.restoreAvailable = true;
      mocks.confirm.mockRejectedValue("close");
      expect(await startNodeBuild("x", { ai: true })).toBe(false);

      expect(mocks.calls).toEqual([]);
      expect(mocks.router.currentRoute.value.name).toBe("home");
    });
  });
});
