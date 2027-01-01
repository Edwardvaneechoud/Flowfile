// @vitest-environment happy-dom
import { defineComponent, h, ref } from "vue";
import { describe, expect, it, vi } from "vitest";

const getMapRows = vi.hoisted(() => vi.fn());
vi.mock("../../../api/node.api", () => ({ NodeApi: { getMapRows } }));
vi.mock("leaflet/dist/leaflet.css", () => ({}));
vi.mock("leaflet", () => {
  const layer = () => {
    const self = { addTo: () => self, clearLayers: () => undefined };
    return self;
  };
  const map = () => {
    const self = {
      setView: () => self,
      invalidateSize: () => undefined,
      fitBounds: () => undefined,
      remove: () => undefined,
    };
    return self;
  };
  return { default: { map, tileLayer: layer, layerGroup: layer } };
});

import { mountIn, settle } from "../../../__fixtures__/mount";
import PreviewMap from "./PreviewMap.vue";

describe("PreviewMap", () => {
  it("reads the rows once per load of the host, not when the node changes before it", async () => {
    vi.stubGlobal(
      "ResizeObserver",
      class {
        observe = vi.fn();
        disconnect = vi.fn();
      },
    );
    getMapRows.mockResolvedValue({
      geometry_columns: [{ name: "point", crs: "EPSG:4326", boxed: 0 }],
      skipped: {},
      columns: [],
      rows: [],
      limit: 1000,
      has_more: false,
    });
    const nodeId = ref(1);
    const refreshKey = ref(0);
    await mountIn(
      defineComponent(
        () => () =>
          h(PreviewMap, {
            flowId: 7,
            nodeId: nodeId.value,
            outputHandle: "output-0",
            refreshKey: refreshKey.value,
          }),
      ),
    );
    expect(getMapRows.mock.calls).toEqual([[7, 1, "output-0"]]);

    nodeId.value = 2;
    await settle();
    expect(getMapRows).toHaveBeenCalledTimes(1);

    refreshKey.value += 1;
    await settle();
    expect(getMapRows.mock.calls).toEqual([
      [7, 1, "output-0"],
      [7, 2, "output-0"],
    ]);
  });
});
