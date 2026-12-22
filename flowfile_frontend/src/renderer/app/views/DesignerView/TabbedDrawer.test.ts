// @vitest-environment happy-dom
/* eslint-disable vue/one-component-per-file */
// The bottom dock: Results · Data · Logs, the log beside Results on a wide dock, one log viewer.
import { createPinia, setActivePinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const { marker, storage } = vi.hoisted(() => {
  // The stores read localStorage when they are imported.
  const map = new Map<string, string>();
  const storage = {
    getItem: (key: string) => map.get(key) ?? null,
    setItem: (key: string, value: string) => void map.set(key, value),
    removeItem: (key: string) => void map.delete(key),
    clear: () => map.clear(),
  };
  Object.defineProperty(globalThis, "localStorage", { value: storage, configurable: true });
  const marker = (name: string) => async () => {
    const { defineComponent, h } = await import("vue");
    return {
      default: defineComponent({
        inheritAttrs: false,
        setup:
          (_, { attrs }) =>
          () =>
            h("div", { class: name, "data-active": String(attrs.active ?? "") }),
      }),
    };
  };
  return { marker, storage };
});
vi.mock("../../composables/useNodes", () => ({ fetchNodeTemplates: async () => [] }));
vi.mock("./NodeSettingsDrawer.vue", marker("settings-view"));
vi.mock("./LogViewer/LogViewer.vue", marker("logs-view"));
vi.mock("../../features/designer/editor/results.vue", marker("results-view"));
vi.mock("../../features/designer/dataPreview.vue", marker("data-view"));
vi.mock("../../features/designer/editor/RunSummary.vue", marker("run-summary-stub"));
vi.mock("../../composables/usePopout", () => ({
  usePopout: () => ({ popOut: vi.fn(), focus: vi.fn() }),
}));
vi.mock("../../components/common/DraggableItem/DraggableItem.vue", async () => {
  const { defineComponent, h } = await import("vue");
  return {
    default: defineComponent({
      props: { tabs: { type: Array, default: () => [] }, activeTab: { type: String, default: "" } },
      emits: ["update:activeTab"],
      setup:
        (props, { slots, emit }) =>
        () =>
          h("div", [
            h(
              "nav",
              (props.tabs as { id: string; label: string }[]).map((t) =>
                h(
                  "button",
                  { class: "tab", "data-id": t.id, onClick: () => emit("update:activeTab", t.id) },
                  t.label,
                ),
              ),
            ),
            h("div", { class: "status" }, slots["header-status"]?.()),
            h("div", { class: "actions" }, slots["header-actions"]?.()),
            slots.default?.(),
          ]),
    }),
  };
});

import { useItemStore } from "../../components/common/DraggableItem/stateStore";
import { defaultIntent } from "../../components/common/DraggableItem/layoutGeometry";
import { mountIn, settle, text } from "../../__fixtures__/mount";
import { useDrawerStore } from "../../stores/drawer-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowStore } from "../../stores/flow-store";
import TabbedDrawer from "./TabbedDrawer.vue";
import { closeBottomDock } from "./bottomDockState";
import { drawers } from "./drawerRegistry";

let resize: (width: number) => void = () => undefined;
class FakeResizeObserver {
  constructor(private readonly cb: ResizeObserverCallback) {}
  observe() {
    resize = (width) =>
      this.cb(
        [{ contentRect: { width } } as ResizeObserverEntry],
        this as unknown as ResizeObserver,
      );
  }
  disconnect = vi.fn();
}

const bottomDock = drawers.find((d) => d.id === "bottomDock")!;
const axis = { behaviour: "fixed" as const, defaultSize: null, defaultOffset: 0 };
const INTENT = defaultIntent({ defaultDock: "bottom", h: axis, v: axis });
const pane = (el: HTMLElement, cls: string) =>
  el.querySelector(`.${cls}`)!.parentElement as HTMLElement;
const shown = (el: HTMLElement, cls: string) => pane(el, cls).style.display !== "none";

async function mountDock(width: number) {
  const pinia = createPinia();
  setActivePinia(pinia);
  useFlowStore().flowId = 1;
  useEditorStore().showFlowResult = true;
  const el = await mountIn(TabbedDrawer, { props: { def: bottomDock }, pinia });
  resize(width);
  await settle();
  return el;
}

describe("the bottom dock", () => {
  beforeEach(() => {
    vi.stubGlobal("ResizeObserver", FakeResizeObserver);
    storage.clear();
  });
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("offers Results · Data · Logs with Results first", async () => {
    const el = await mountDock(700);
    expect(Array.from(el.querySelectorAll(".tab")).map((b) => text(b))).toEqual([
      "Results",
      "Data",
      "Logs",
    ]);
    expect(shown(el, "results-view")).toBe(true);
    expect(shown(el, "logs-view")).toBe(false);
    expect(useDrawerStore().logsBesideActive).toBe(false);
  });

  it("shows the log beside Results on a wide dock, with one viewer", async () => {
    const el = await mountDock(1200);
    expect(el.querySelectorAll(".logs-view")).toHaveLength(1);
    expect(shown(el, "results-view")).toBe(true);
    expect(shown(el, "logs-view")).toBe(true);
    expect(el.querySelector(".logs-view")!.getAttribute("data-active")).toBe("true");
    expect(pane(el, "results-view").classList).toContain("side-pane");
    expect(useDrawerStore().logsBesideActive).toBe(true);
    const logs = el.querySelector<HTMLButtonElement>('[data-testid="dock-beside-logs"]')!;
    expect(logs.getAttribute("aria-pressed")).toBe("true");
    expect(el.querySelector('[data-testid="dock-beside-data"]')).not.toBeNull();
  });

  it("remembers when the pane beside Results is switched off", async () => {
    const el = await mountDock(1200);
    el.querySelector<HTMLButtonElement>('[data-testid="dock-beside-logs"]')!.click();
    await settle();
    expect(shown(el, "logs-view")).toBe(false);
    expect(useDrawerStore().logsBesideActive).toBe(false);
    expect(localStorage.getItem("flowfile.dock.logsBeside.v1")).toBe("false");
    expect(el.querySelector('[data-testid="dock-beside-logs"]')!.getAttribute("aria-pressed")).toBe(
      "false",
    );
  });

  it("shows a node's data beside Results, with one data viewer", async () => {
    const el = await mountDock(1200);
    const drawer = useDrawerStore();
    expect(drawer.besideAvailable).toBe(true);
    expect(drawer.showDataBeside(2)).toBe(true);
    await settle();
    expect(drawer.activeTab.bottomDock ?? "results").toBe("results");
    expect(drawer.previewNodeId).toBe(2);
    expect(el.querySelectorAll(".data-view")).toHaveLength(1);
    expect(shown(el, "data-view")).toBe(true);
    expect(el.querySelector(".data-view")!.getAttribute("data-active")).toBe("true");
    expect(shown(el, "logs-view")).toBe(false);
    expect(el.querySelector('[data-testid="dock-beside-data"]')!.getAttribute("aria-pressed")).toBe(
      "true",
    );
    el.querySelector<HTMLButtonElement>('[data-testid="dock-beside-logs"]')!.click();
    await settle();
    expect(shown(el, "logs-view")).toBe(true);
    expect(shown(el, "data-view")).toBe(false);
  });

  it("has no pane beside Results on a narrow dock, so data opens on the Data tab", async () => {
    await mountDock(700);
    expect(useDrawerStore().besideAvailable).toBe(false);
    expect(useDrawerStore().showDataBeside(2)).toBe(false);
  });

  describe("the full table", () => {
    const button = (el: HTMLElement) =>
      el.querySelector<HTMLButtonElement>('[data-testid="dock-full-table"]');
    const full = () => useItemStore().items.bottomDock.fullScreen;

    async function openFromResults() {
      const el = await mountDock(1200);
      // The stubbed DraggableItem registers no panel.
      useItemStore().items.bottomDock = { ...INTENT };
      useDrawerStore().showDataBeside(2);
      await settle();
      button(el)!.click();
      await settle();
      return el;
    }

    it("is offered only where a node's data shows", async () => {
      const el = await mountDock(1200);
      expect(button(el)).toBeNull();
      useDrawerStore().showDataBeside(2);
      await settle();
      expect(text(button(el)!)).toContain("Full table");
      el.querySelector<HTMLButtonElement>('[data-testid="dock-beside-logs"]')!.click();
      await settle();
      expect(button(el)).toBeNull();
    });

    it("fills the canvas with the table and goes back to Results with the data beside", async () => {
      const el = await openFromResults();
      expect(full()).toBe(true);
      expect(shown(el, "data-view")).toBe(true);
      expect(shown(el, "results-view")).toBe(false);
      expect(text(button(el)!)).toContain("Exit full table");
      button(el)!.click();
      await settle();
      expect(full()).toBe(false);
      expect(shown(el, "results-view")).toBe(true);
      expect(shown(el, "data-view")).toBe(true);
      expect(useDrawerStore().previewNodeId).toBe(2);
    });

    it("goes back the same way from the header's own Exit Full Screen", async () => {
      const el = await openFromResults();
      useItemStore().setFullScreen("bottomDock", false);
      await settle();
      expect(shown(el, "results-view")).toBe(true);
      expect(shown(el, "data-view")).toBe(true);
    });

    it("ends when another tab is opened", async () => {
      const el = await openFromResults();
      (el.querySelector('.tab[data-id="logs"]') as HTMLButtonElement).click();
      await settle();
      expect(full()).toBe(false);
      expect(useDrawerStore().activeTab.bottomDock).toBe("logs");
      expect(button(el)).toBeNull();
    });

    it("leaves a dock that was already full screen in full screen", async () => {
      const el = await mountDock(1200);
      useItemStore().items.bottomDock = { ...INTENT, fullScreen: true };
      useDrawerStore().showDataBeside(2);
      await settle();
      button(el)!.click();
      await settle();
      button(el)!.click();
      await settle();
      expect(full()).toBe(true);
      expect(shown(el, "results-view")).toBe(true);
    });

    it("does not reopen in full screen after the dock was closed from it", async () => {
      await openFromResults();
      closeBottomDock({ drawer: useDrawerStore(), editor: useEditorStore() });
      await settle();
      expect(full()).toBe(false);
    });
  });

  it("opens the plain log from the Logs tab", async () => {
    const el = await mountDock(1200);
    const drawer = useDrawerStore();
    drawer.logTarget = { flowId: 1, nodeId: 3 };
    (el.querySelector('.tab[data-id="logs"]') as HTMLButtonElement).click();
    await settle();
    expect(drawer.activeTab.bottomDock).toBe("logs");
    expect(drawer.logTarget).toBeNull();
    expect(shown(el, "logs-view")).toBe(true);
    expect(shown(el, "results-view")).toBe(false);
  });

  it("shows the run summary in the header unless the dock is narrow", async () => {
    const el = await mountDock(700);
    expect(el.querySelector(".status .run-summary-stub")).not.toBeNull();
    resize(400);
    await settle();
    expect(el.querySelector(".status .run-summary-stub")).toBeNull();
  });
});
