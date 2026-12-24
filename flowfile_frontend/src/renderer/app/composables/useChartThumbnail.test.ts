// @vitest-environment happy-dom
import { ref } from "vue";
import { describe, expect, it, vi } from "vitest";
import type { IChart } from "@kanaries/graphic-walker/interfaces";

const drawn = vi.hoisted(() => ({ count: 0 }));
vi.mock(
  "../components/nodes/node-types/elements/exploreData/vueGraphicWalker/VueGraphicRenderer.vue",
  () => ({
    default: {
      setup() {
        drawn.count += 1;
        return () => null;
      },
    },
  }),
);

import { captureThumbnail } from "./useChartThumbnail";

const region = { fid: "region", name: "region" };
const builder = (encodings: Record<string, unknown[]>) => {
  const exportImage = vi.fn(async () => null);
  const chart = { visId: "v", encodings } as unknown as IChart;
  return { exportImage, gwRef: ref({ exportCode: async () => [chart], exportImage }) as any };
};

describe("captureThumbnail", () => {
  it("does not wait for a picture of a chart nothing is placed on", async () => {
    drawn.count = 0;
    const { gwRef, exportImage } = builder({
      dimensions: [region],
      measures: [],
      filters: [region],
      rows: [],
      columns: [],
      color: [],
    });

    await expect(captureThumbnail(gwRef, async () => [])).resolves.toBeNull();
    expect(drawn.count).toBe(0);
    expect(exportImage).not.toHaveBeenCalled();
  });

  it("still draws a chart with a field on it", async () => {
    vi.useFakeTimers();
    try {
      drawn.count = 0;
      const { gwRef, exportImage } = builder({
        dimensions: [region],
        measures: [],
        rows: [region],
      });
      const picture = captureThumbnail(gwRef, async () => []);
      await vi.advanceTimersByTimeAsync(9000);
      await expect(picture).resolves.toBeNull();
      expect(drawn.count).toBe(1);
      expect(exportImage).toHaveBeenCalledOnce();
    } finally {
      vi.useRealTimers();
    }
  });
});
