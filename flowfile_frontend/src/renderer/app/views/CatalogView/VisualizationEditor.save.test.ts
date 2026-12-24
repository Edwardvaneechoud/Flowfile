// @vitest-environment happy-dom
// When Save can be clicked, and that one chart is saved however often it is.
import { reactive, ref } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { element, fakeStorage, mountIn, settle, text } from "../../__fixtures__/mount";

const mocks = vi.hoisted(() => ({
  create: vi.fn(),
  capture: vi.fn(),
  state: null as unknown as { value: string },
}));

vi.mock("../../stores/catalog-store", () => ({
  useCatalogStore: () => ({
    tree: [],
    visualizationsByTable: {},
    findTableInTree: () => null,
    loadVisualizationFields: async () => [],
    createVisualization: mocks.create,
  }),
}));
vi.mock("../../api/catalog.api", () => ({ CatalogApi: {} }));
vi.mock("../../stores/auth-store", () => ({ useAuthStore: () => ({ currentUser: { id: 1 } }) }));
vi.mock("../../composables/useResourceSharing", () => ({
  useResourceSharing: () => ({ canManage: () => true }),
}));
vi.mock("../../composables/useChartThumbnail", () => ({ captureThumbnail: mocks.capture }));
vi.mock("./ChartPromptBar.vue", () => ({ default: { render: () => null } }));
vi.mock(
  "../../components/nodes/node-types/elements/exploreData/vueGraphicWalker/VueGraphicWalker.vue",
  () => ({
    default: {
      setup(_: unknown, { expose }: { expose: (exposed: object) => void }) {
        expose({ state: mocks.state, exportCode: async () => [{ visId: "v", name: "Chart 1" }] });
        return () => null;
      },
    },
  }),
);

import VisualizationEditor from "./VisualizationEditor.vue";

const stubs = Object.fromEntries(
  ["el-alert", "el-input", "el-tooltip", "el-skeleton", "el-button"].map((tag) => [
    tag,
    element(tag === "el-button" ? "button" : "div"),
  ]),
);

const openEditor = async () => {
  const host = await mountIn(VisualizationEditor, {
    props: reactive({
      source: { source_type: "table", table_id: 7 },
      ownerDashboardId: async () => 3,
    }),
    stubs,
  });
  const save = host.querySelector('[data-testid="viz-save-button"]') as HTMLButtonElement;
  return { host, save, hint: () => text(host.querySelector(".viz-disabled-hint")) };
};

describe("VisualizationEditor, saving a new chart", () => {
  beforeEach(() => {
    vi.stubGlobal("localStorage", fakeStorage());
    mocks.state = ref("ready");
    mocks.create.mockReset().mockImplementation(async (payload) => ({ id: 5, ...payload }));
    mocks.capture.mockReset().mockResolvedValue(null);
  });

  it("offers Save once the chart builder is there, and says what it waits for", async () => {
    mocks.state.value = "loading";
    const { save, hint } = await openEditor();
    expect(save.disabled).toBe(true);
    expect(hint()).toBe("Loading chart builder...");

    mocks.state.value = "ready";
    await settle();
    expect(save.disabled).toBe(false);
    expect(hint()).toBe("");
  });

  it("says so when the chart builder did not load", async () => {
    mocks.state.value = "failed";
    const { save, hint } = await openEditor();
    expect(save.disabled).toBe(true);
    expect(hint()).toBe("The chart builder did not load");
  });

  it("saves one chart when Save is clicked again while its picture is taken", async () => {
    let taken!: (picture: null) => void;
    mocks.capture.mockImplementation(() => new Promise((resolve) => (taken = resolve)));
    const { save } = await openEditor();
    save.click();
    await settle();
    expect(save.getAttribute("loading")).toBe("true");
    save.click();
    await settle();
    taken(null);
    await settle();

    expect(mocks.capture).toHaveBeenCalledOnce();
    expect(mocks.create).toHaveBeenCalledOnce();
    expect(save.getAttribute("loading")).toBe("false");
  });
});
