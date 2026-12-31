// @vitest-environment happy-dom
import { createPinia, setActivePinia } from "pinia";
import { defineComponent, h, ref, type Component, type FunctionalComponent } from "vue";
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
import GeoBuildShapes from "../geoBuildShapes/GeoBuildShapes.vue";
import GeoCreatePoints from "../geoCreatePoints/GeoCreatePoints.vue";
import GeoDistance from "../geoDistance/GeoDistance.vue";
import GeoFindNearest from "../geoFindNearest/GeoFindNearest.vue";
import GeoGeneralize from "../geoGeneralize/GeoGeneralize.vue";
import GeoMakeGrid from "../geoMakeGrid/GeoMakeGrid.vue";
import GeoSpatialInfo from "../geoSpatialInfo/GeoSpatialInfo.vue";
import GeoSpatialMatch from "../geoSpatialMatch/GeoSpatialMatch.vue";
import GeoSpatialProcess from "../geoSpatialProcess/GeoSpatialProcess.vue";
import { ACTION_OPTIONS, NO_GEOMETRY_HINT, UNIT_OPTIONS } from "./geo";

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

/** A control that shows its value as `data-value` and takes the detail of a `pick` event as a new one. */
const control: FunctionalComponent = (_, { attrs, slots }) =>
  h(
    "div",
    {
      id: attrs.id,
      "data-value": JSON.stringify(attrs.modelValue),
      onPick: (event: CustomEvent) =>
        (attrs["onUpdate:modelValue"] as (value: unknown) => void)(event.detail),
    },
    slots.default?.(),
  );
control.inheritAttrs = false;

const stubs = {
  "el-option": element("div"),
  ...Object.fromEntries(
    ["el-select", "el-input", "el-input-number", "el-checkbox", "el-checkbox-group"].map((tag) => [
      tag,
      control,
    ]),
  ),
};

const shown = (host: HTMLElement, id: string) =>
  JSON.parse(host.querySelector(`div#${id}`)!.getAttribute("data-value")!);

const pick = async (host: HTMLElement, id: string, value: unknown) => {
  host.querySelector(`div#${id}`)!.dispatchEvent(new CustomEvent("pick", { detail: value }));
  await settle();
};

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

  it.each([
    GeoBuffer,
    GeoSpatialInfo,
    GeoDistance,
    GeoSpatialMatch,
    GeoFindNearest,
    GeoGeneralize,
    GeoSpatialProcess,
    GeoBuildShapes,
    GeoMakeGrid,
  ])(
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

  it("says what each output of Find nearest holds", async () => {
    const { host } = await open(GeoFindNearest, {
      main_input: input(1, "shop"),
      right_input: input(2, "zone"),
    });
    expect(text(host)).toContain("The first output holds the matches");
    expect(text(host)).toContain("The second output holds the target rows without a match.");
  });
});

describe("the unit of a spatial panel", () => {
  const PANELS: [string, Component, string, string][] = [
    ["Buffer", GeoBuffer, "geo_buffer_input", "geo-buffer-unit"],
    ["Spatial info", GeoSpatialInfo, "geo_spatial_info_input", "geo-spatial-info-unit"],
    ["Distance", GeoDistance, "geo_distance_input", "geo-distance-unit"],
    ["Find nearest", GeoFindNearest, "geo_find_nearest_input", "geo-find-nearest-unit"],
  ];
  const inputs = { main_input: input(1, "shop", "zone"), right_input: input(2, "zone") };

  it.each(PANELS)("starts %s on metres and changes with the select", async (_, panel, _key, id) => {
    const { host } = await open(panel, inputs);
    expect(shown(host, id)).toBe("meters");
    const labels = Array.from(host.querySelectorAll(`#${id} > div`)).map((o) =>
      o.getAttribute("label"),
    );
    expect(labels).toEqual(["Metres", "Kilometres", "Miles", "Feet", "Coordinate system units"]);
    expect(labels).toEqual(UNIT_OPTIONS.map((option) => option.label));
    expect(text(host)).toContain("Measured over the ground.");
    expect(text(host)).not.toContain("degrees");
    await pick(host, id, "crs");
    expect(shown(host, id)).toBe("crs");
    expect(text(host)).toContain("Measured flat, in the units of the");
  });

  const SAVED: Record<string, Record<string, unknown>> = {
    geo_buffer_input: {
      geometry_column: "shop",
      distance: 2.5,
      unit: "crs",
      calculation_crs: "EPSG:28992",
      output_column_name: "area",
    },
    geo_spatial_info_input: { geometry_column: "shop", measures: ["length"], unit: "feet" },
    geo_distance_input: {
      from_column: "shop",
      to_column: "zone",
      unit: "miles",
      output_column_name: "far",
    },
    geo_find_nearest_input: {
      target_column: "shop",
      universe_column: "zone",
      number_of_matches: 3,
      max_distance: 12,
      unit: "kilometers",
      distance_column_name: "km",
      rank_column_name: "place",
    },
  };

  it.each(PANELS)("shows the saved settings of %s and changes none", async (_, panel, key, id) => {
    const settings = structuredClone(SAVED[key]);
    const setting_input = { is_setup: true, node_id: 7, flow_id: 1, [key]: settings };
    const { host, panel: opened } = await open(panel, { ...inputs, setting_input });
    expect(shown(host, id)).toBe(SAVED[key].unit);
    expect(settings).toEqual(SAVED[key]);
    expect(update).not.toHaveBeenCalled();
    expect(await opened.pushNodeData()).toBe(true);
    expect(saved()[key]).toEqual(SAVED[key]);
  });

  it("asks Buffer what to measure in for coordinate system units only", async () => {
    const { host, panel } = await open(GeoBuffer, inputs);
    await pick(host, "geo-buffer-geometry", "shop");
    expect(host.querySelector("#geo-buffer-crs")).toBeNull();
    await pick(host, "geo-buffer-unit", "crs");
    await pick(host, "geo-buffer-crs", "EPSG:28992");
    expect(shown(host, "geo-buffer-crs")).toBe("EPSG:28992");
    await pick(host, "geo-buffer-unit", "kilometers");
    expect(host.querySelector("#geo-buffer-crs")).toBeNull();
    expect(await panel.saveSettings()).toBe(true);
    expect(saved().geo_buffer_input).toMatchObject({ unit: "kilometers", calculation_crs: null });
  });
});

describe("the panels that make new shapes", () => {
  const inputs = { main_input: input(1, "shop", "zone") };

  const PANELS: [string, Component, string, string, Record<string, unknown>][] = [
    [
      "Generalize",
      GeoGeneralize,
      "geo_generalize_input",
      "geo-generalize",
      {
        geometry_column: "shop",
        distance: 100,
        unit: "meters",
        keep_small_parts: false,
        output_column_name: "generalized",
      },
    ],
    [
      "Build shapes",
      GeoBuildShapes,
      "geo_build_shapes_input",
      "geo-build-shapes",
      {
        point_column: "shop",
        shape: "convex_hull",
        group_columns: [],
        order_column: null,
        output_column_name: "shape",
      },
    ],
    [
      "Make grid",
      GeoMakeGrid,
      "geo_make_grid_input",
      "geo-make-grid",
      {
        geometry_column: "shop",
        cell_size: 1,
        unit: "kilometers",
        per_shape: false,
        clip: false,
        name_column_name: "grid_name",
        output_column_name: "grid",
      },
    ],
  ];

  it.each(PANELS)("saves a fresh %s with the defaults of core", async (_, panel, key, id, all) => {
    const { panel: opened } = await open(panel, { main_input: input(1, "shop") });
    expect(await opened.saveSettings()).toBe(true);
    expect(saved()).toMatchObject({ is_setup: true, depending_on_id: 1 });
    expect(saved()[key]).toEqual(all);
  });

  const SAVED: [string, Component, string, Record<string, unknown>, Record<string, unknown>][] = [
    [
      "Generalize",
      GeoGeneralize,
      "geo_generalize_input",
      {
        geometry_column: "zone",
        distance: 0.01,
        unit: "crs",
        keep_small_parts: true,
        output_column_name: "simple",
      },
      { "geo-generalize-distance": 0.01, "geo-generalize-keep": true },
    ],
    [
      "Spatial process",
      GeoSpatialProcess,
      "geo_spatial_process_input",
      {
        first_column: "zone",
        second_column: "shop",
        action: "second_minus_first",
        output_column_name: "rest",
      },
      { "geo-spatial-process-first": "zone", "geo-spatial-process-action": "second_minus_first" },
    ],
    [
      "Build shapes",
      GeoBuildShapes,
      "geo_build_shapes_input",
      {
        point_column: "shop",
        shape: "line",
        group_columns: ["city", "route"],
        order_column: "stop",
        output_column_name: "road",
      },
      { "geo-build-shapes-groups": ["city", "route"], "geo-build-shapes-order": "stop" },
    ],
    [
      "Make grid",
      GeoMakeGrid,
      "geo_make_grid_input",
      {
        geometry_column: "zone",
        cell_size: 2.5,
        unit: "miles",
        per_shape: true,
        clip: true,
        name_column_name: "cell",
        output_column_name: "square",
      },
      { "geo-make-grid-coverage": "each", "geo-make-grid-clip": true },
    ],
  ];

  it.each(SAVED)("shows the saved %s and changes none", async (_, panel, key, all, controls) => {
    const settings = structuredClone(all);
    const setting_input = { is_setup: true, node_id: 7, flow_id: 1, [key]: settings };
    const { host, panel: opened } = await open(panel, { ...inputs, setting_input });
    for (const [id, value] of Object.entries(controls)) expect(shown(host, id)).toEqual(value);
    expect(settings).toEqual(all);
    expect(await opened.pushNodeData()).toBe(true);
    expect(saved()[key]).toEqual(all);
  });

  const refuses = async (panel: Panel, message: string) => {
    warning.mockClear();
    expect(await panel.saveSettings()).toBe(false);
    expect(warning.mock.calls[0][0]).toMatchObject({ message });
    expect(update).not.toHaveBeenCalled();
  };

  it.each([
    ["Generalize", GeoGeneralize, "geo-generalize-distance", "a distance"],
    ["Make grid", GeoMakeGrid, "geo-make-grid-size", "a cell size"],
  ])("refuses %s without a size above 0", async (name, component, id, size) => {
    const { host, panel } = await open(component, { main_input: input(1, "shop") });
    await pick(host, id, 0);
    await refuses(panel, `${name} needs ${size} above 0.`);
    await pick(host, id, null);
    await refuses(panel, `${name} still needs ${size}.`);
  });

  it.each([
    [GeoGeneralize, "geo-generalize-unit"],
    [GeoMakeGrid, "geo-make-grid-unit"],
  ])("says that coordinate system units can be degrees", async (component, id) => {
    const { host } = await open(component, inputs);
    await pick(host, id, "crs");
    expect(text(host)).toContain("degrees for longitude and latitude");
  });

  it("explains each of the five actions of Spatial process and needs both columns", async () => {
    const { host, panel } = await open(GeoSpatialProcess, { main_input: input(1, "shop") });
    expect(shown(host, "geo-spatial-process-action")).toBe("intersection");
    await refuses(panel, "Spatial process still needs a second geometry column.");
    await pick(host, "geo-spatial-process-second", "zone");
    expect(ACTION_OPTIONS).toHaveLength(5);
    for (const { value, description } of ACTION_OPTIONS) {
      await pick(host, "geo-spatial-process-action", value);
      expect(text(host)).toContain(`${description}.`);
    }
    expect(await panel.saveSettings()).toBe(true);
    expect(saved().geo_spatial_process_input).toEqual({
      first_column: "shop",
      second_column: "zone",
      action: "second_minus_first",
      output_column_name: "processed",
    });
  });

  it.each(["polygon", "line"])("asks for an order column to build a %s", async (shape) => {
    const { host, panel } = await open(GeoBuildShapes, { main_input: input(1, "shop") });
    expect(host.querySelector("#geo-build-shapes-order")).toBeNull();
    await pick(host, "geo-build-shapes-shape", shape);
    await refuses(panel, "Build shapes still needs an order column.");
    await pick(host, "geo-build-shapes-order", "city");
    expect(await panel.saveSettings()).toBe(true);
    expect(saved().geo_build_shapes_input).toMatchObject({ shape, order_column: "city" });
    await pick(host, "geo-build-shapes-shape", "convex_hull");
    expect(host.querySelector("#geo-build-shapes-order")).toBeNull();
    expect(await panel.saveSettings()).toBe(true);
    expect(saved().geo_build_shapes_input.order_column).toBeNull();
  });

  it("offers plain columns to group by and refuses a group column's name for the shape", async () => {
    const { host, panel } = await open(GeoBuildShapes, { main_input: input(1, "shop") });
    const groups = Array.from(host.querySelectorAll("#geo-build-shapes-groups > div"));
    expect(groups.map((o) => o.getAttribute("value"))).toEqual(["city"]);
    await pick(host, "geo-build-shapes-groups", ["city"]);
    await pick(host, "geo-build-shapes-output", "city");
    await refuses(panel, 'The output column needs another name: "city" is a group column.');
  });

  it("offers Make grid to clip only with a grid per shape, and saves no clip otherwise", async () => {
    const { host, panel } = await open(GeoMakeGrid, { main_input: input(1, "shop") });
    expect(host.querySelector("#geo-make-grid-clip")).toBeNull();
    await pick(host, "geo-make-grid-coverage", "each");
    await pick(host, "geo-make-grid-clip", true);
    expect(await panel.saveSettings()).toBe(true);
    expect(saved().geo_make_grid_input).toMatchObject({ per_shape: true, clip: true });
    await pick(host, "geo-make-grid-coverage", "all");
    expect(host.querySelector("#geo-make-grid-clip")).toBeNull();
    expect(await panel.saveSettings()).toBe(true);
    expect(saved().geo_make_grid_input).toMatchObject({ per_shape: false, clip: false });
  });

  it("refuses one name for both new columns of Make grid", async () => {
    const { host, panel } = await open(GeoMakeGrid, { main_input: input(1, "shop") });
    await pick(host, "geo-make-grid-name", "grid");
    await refuses(panel, "The cell name and cell columns need different names.");
  });
});
