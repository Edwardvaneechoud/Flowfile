// @vitest-environment happy-dom
import { createPinia, setActivePinia } from "pinia";
import { defineComponent, h, ref, type Component } from "vue";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ElMessage } from "element-plus";

vi.mock("@/services/axios.config", () => ({ default: {} }));
vi.mock("../../../baseNode/genericNodeSettings.vue", () => ({
  default: defineComponent(
    (_, { slots }) =>
      () =>
        h("div", slots.default?.()),
  ),
}));

import { element, mountIn, settle, text } from "@/__fixtures__/mount";
import { useNodeStore } from "@/stores/node-store";
import GeoBuffer from "../geoBuffer/GeoBuffer.vue";
import GeoCreatePoints from "../geoCreatePoints/GeoCreatePoints.vue";
import GeoDistance from "../geoDistance/GeoDistance.vue";
import GeoFindNearest from "../geoFindNearest/GeoFindNearest.vue";
import GeoSpatialInfo from "../geoSpatialInfo/GeoSpatialInfo.vue";
import GeoSpatialMatch from "../geoSpatialMatch/GeoSpatialMatch.vue";
import { NO_GEOMETRY_HINT } from "./geo";

interface Panel {
  loadNodeData: (id: number) => Promise<void>;
  pushNodeData: () => Promise<boolean>;
  saveSettings: () => Promise<boolean>;
}

const input = (node_id: number, ...geometries: string[]) => ({
  node_id,
  columns: ["city", ...geometries],
  table_schema: [
    { name: "city", data_type: "String", semantic_type: null },
    ...geometries.map((name) => ({
      name,
      data_type: "Extension('geoarrow.point', Struct)",
      semantic_type: "geometry",
    })),
  ],
});

const stubs = Object.fromEntries(
  ["el-select", "el-option", "el-input", "el-input-number", "el-checkbox", "el-checkbox-group"].map(
    (tag) => [tag, element("div")],
  ),
);

let pinia: ReturnType<typeof createPinia>;
let update: ReturnType<typeof vi.fn>;
const warning = vi.spyOn(ElMessage, "warning").mockReturnValue({ close: vi.fn() });

const open = async (component: Component, nodeData: Record<string, unknown>) => {
  const store = useNodeStore();
  store.getNodeData = vi.fn().mockResolvedValue(nodeData) as never;
  store.updateSettings = update as never;
  const panel = ref<Panel>();
  const host = await mountIn(
    defineComponent(() => {
      return () => h(component, { ref: panel });
    }),
    { pinia, stubs },
  );
  await panel.value!.loadNodeData(7);
  await settle();
  return { host, panel: panel.value! };
};

const saved = () => update.mock.calls[0][0].value;

beforeEach(() => {
  pinia = createPinia();
  setActivePinia(pinia);
  update = vi.fn().mockResolvedValue(undefined);
  warning.mockClear();
});

describe("the spatial panels", () => {
  it.each([
    [GeoBuffer, "geo_buffer_input", { geometry_column: "shop" }],
    [GeoSpatialInfo, "geo_spatial_info_input", { geometry_column: "shop" }],
    [
      GeoSpatialMatch,
      "geo_spatial_match_input",
      { target_column: "shop", universe_column: "zone" },
    ],
    [GeoFindNearest, "geo_find_nearest_input", { target_column: "shop", universe_column: "zone" }],
  ])("starts a fresh node on its only geometry column and saves it", async (panel, key, chosen) => {
    const { panel: opened } = await open(panel as Component, {
      main_input: input(1, "shop"),
      right_input: input(2, "zone"),
    });
    expect(update).not.toHaveBeenCalled();
    expect(await opened.saveSettings()).toBe(true);
    expect(saved()).toMatchObject({ is_setup: true, [key]: chosen });
  });

  it.each([GeoBuffer, GeoSpatialInfo, GeoDistance, GeoSpatialMatch, GeoFindNearest])(
    "says how to get a geometry column when the input has none, and refuses the save",
    async (panel) => {
      const { host, panel: opened } = await open(panel as Component, {
        main_input: input(1),
        right_input: input(2),
      });
      expect(text(host)).toContain(NO_GEOMETRY_HINT);
      expect(await opened.saveSettings()).toBe(false);
      expect(await opened.pushNodeData()).toBe(true);
      expect(warning).toHaveBeenCalled();
      expect(update).not.toHaveBeenCalled();
    },
  );

  it("saves a cleared coordinate system as none", async () => {
    const geo_create_points_input = {
      x_column: "lon",
      y_column: "lat",
      crs: undefined,
      output_column_name: "point",
    };
    const { panel } = await open(GeoCreatePoints, {
      setting_input: { is_setup: true, node_id: 7, flow_id: 1, geo_create_points_input },
    });
    expect(await panel.saveSettings()).toBe(true);
    expect(saved().geo_create_points_input.crs).toBeNull();
  });

  it("lists the columns Spatial info adds", async () => {
    const { host } = await open(GeoSpatialInfo, { main_input: input(1, "zone") });
    const names = Array.from(host.querySelectorAll(".output-column code")).map(text);
    expect(names).toEqual(["zone_area", "zone_length", "zone_centroid"]);
  });
});
