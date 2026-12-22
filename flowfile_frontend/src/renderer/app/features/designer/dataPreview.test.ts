// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { defineComponent, h, reactive } from "vue";
import { element, mountIn, settle, text } from "../../__fixtures__/mount";
import { Position } from "@vue-flow/core";
import DataPreview from "./dataPreview.vue";

const node = reactive({ flow_id: 7, isRunning: false, getTableExample: vi.fn() });
vi.mock("../../composables/useNodes", () => ({ fetchNodeTemplates: async () => [] }));
vi.mock("../../stores/column-store", () => ({ useNodeStore: () => node }));
vi.mock("../../stores/flow-store", () => ({
  useFlowStore: () => ({ getNodeArtifactSummary: () => null }),
}));
const results = reactive({ rows: {} as Record<number, Record<string, unknown>> });
vi.mock("../../stores/results-store", () => ({
  useResultsStore: () => ({ getNodeResult: (_flow: number, id: number) => results.rows[id] }),
}));
const drawer = reactive({
  previewFromFailure: undefined as number | undefined,
  failureBesideActive: false,
});
vi.mock("../../stores/drawer-store", () => ({ useDrawerStore: () => drawer }));
vi.mock("./editor/FailureCard.vue", () => ({
  default: {
    props: { row: Object, compact: Boolean },
    template:
      '<div class="failure-card-stub">{{ row.node_id }} failed{{ compact ? " (compact)" : "" }}</div>',
  },
}));
vi.mock("./composables/useFlowExecution", () => ({
  useFlowExecution: () => ({ isPollingActive: () => false }),
}));
vi.mock("@ag-grid-community/vue3", () => ({
  AgGridVue: { props: ["rowData"], template: "<div>{{ rowData }}</div>" },
}));
vi.mock("./ArtifactsPanel.vue", () => ({ default: { template: "<div/>" } }));
vi.mock("../../components/common/TableExportMenu/TableExportMenu.vue", () => ({
  default: { template: "<div/>" },
}));
vi.mock("../../api/node.api", () => ({ NodeApi: {} }));

const sample = (value: string) => ({
  data: [{ name: value }],
  table_schema: [{ name: "name", data_type: "String" }],
  number_of_columns: 1,
  number_of_records: 1,
  has_example_data: true,
  has_run_with_current_setup: true,
});
const advance = async () => {
  await settle();
  await vi.advanceTimersByTimeAsync(170);
  await settle();
};
function preview() {
  const props = reactive({
    nodeId: 1,
    graphVersion: 0,
    active: true,
    requestedHandle: "output-1",
    outputs: ["output-0", "output-1"].map((id) => ({ id, position: Position.Right })),
  });
  const wrapper = defineComponent({ setup: () => () => h(DataPreview, props) });
  return { props, host: mountIn(wrapper, { stubs: { "el-button": element("button") } }) };
}

describe("execution dock preview", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    node.getTableExample.mockReset();
    node.isRunning = false;
    results.rows = {};
    drawer.previewFromFailure = undefined;
    drawer.failureBesideActive = false;
  });
  afterEach(() => {
    vi.useRealTimers();
  });
  it("loads the requested upstream output and rejects a late response from a different step", async () => {
    let finish!: (result: unknown) => void;
    node.getTableExample
      .mockReturnValueOnce(
        new Promise((resolve) => {
          finish = resolve;
        }),
      )
      .mockResolvedValue(sample("newer"));
    const { props, host } = preview();
    const el = await host;
    await advance();
    expect(node.getTableExample).toHaveBeenCalledWith(7, 1, "output-1");
    props.nodeId = 2;
    props.requestedHandle = "output-0";
    await advance();
    expect(node.getTableExample).toHaveBeenLastCalledWith(7, 2, "output-0");
    finish(sample("older"));
    await settle();
    expect(el.querySelector(".table-container")?.getAttribute("data-node-id")).toBe("2");
    expect(text(el)).toContain("newer");
    expect(text(el)).not.toContain("older");
  });
  it("rechecks the stored sample when settings change, deferring reads on hidden tabs", async () => {
    node.getTableExample
      .mockResolvedValueOnce(sample("old"))
      .mockResolvedValue({ ...sample("stored"), has_run_with_current_setup: false });
    const { host, props } = preview();
    const el = await host;
    await advance();
    props.active = false;
    props.graphVersion++;
    await advance();
    expect(node.getTableExample).toHaveBeenCalledTimes(1);
    props.active = true;
    await advance();
    expect(text(el)).toContain("Settings changed since this data was made");
    expect(node.getTableExample).toHaveBeenCalledTimes(2);
  });

  it("refreshes after a rerun and distinguishes unavailable data from an empty sample", async () => {
    node.getTableExample
      .mockResolvedValueOnce(sample("old"))
      .mockResolvedValueOnce(null)
      .mockResolvedValue({ has_example_data: false });
    const { host } = preview();
    const el = await host;
    await advance();
    expect(text(el)).toContain("Showing 1 of 1 rows");
    node.isRunning = true;
    await settle();
    expect(text(el)).toContain("Showing data from the last run while the flow runs");
    node.isRunning = false;
    await advance();
    expect(text(el)).toContain("Couldn't load this data");
    expect(text(el)).not.toContain("old");
    el.querySelector<HTMLButtonElement>('[data-testid="retry-preview"]')!.click();
    await settle();
    expect(text(el)).toContain("No data to show yet");
    expect(text(el)).toContain("Fetch runs this node and the nodes before it.");
    expect(el.querySelector('[data-testid="fetch-data"]')?.textContent?.trim()).toBe("Fetch data");
  });

  it("keeps the old rows on screen, marked as outdated, while a settings change reloads them", async () => {
    let finish!: (result: unknown) => void;
    node.getTableExample.mockResolvedValueOnce(sample("old")).mockReturnValueOnce(
      new Promise((resolve) => {
        finish = resolve;
      }),
    );
    const { host, props } = preview();
    const el = await host;
    await advance();
    props.graphVersion++;
    await advance();
    expect(node.getTableExample).toHaveBeenCalledTimes(2);
    const container = el.querySelector<HTMLElement>(".table-container")!;
    expect(container.style.display).not.toBe("none");
    expect(text(el)).toContain("old");
    expect(text(el)).toContain("this data may be outdated");
    finish(sample("new"));
    await settle();
    expect(text(el)).toContain("new");
    expect(text(el)).not.toContain("may be outdated");
  });

  it("invites a click on the canvas when no node is selected", async () => {
    const { host, props } = preview();
    props.nodeId = null as unknown as number;
    const el = await host;
    await advance();
    expect(text(el)).toContain("Click a node on the canvas to see its data here.");
    expect(el.querySelector(".failure-card-stub")).toBeNull();
  });

  it("lets the failure take the room of the missing data, with fetching no longer the next step", async () => {
    node.getTableExample.mockResolvedValue({ has_example_data: false });
    results.rows[1] = { node_id: 1, success: false, error: "boom", is_running: false };
    const { host } = preview();
    const el = await host;
    await advance();
    expect(text(el.querySelector(".failure-card-stub"))).toBe("1 failed (compact)");
    expect(el.querySelector(".dp-failure--fill")).not.toBeNull();
    expect(text(el)).toContain("Fix the error, then fetch the data again.");
    expect(text(el)).not.toContain("No data to show yet");
  });

  it("leaves the failure to the dock when it already sits beside the data", async () => {
    node.getTableExample.mockResolvedValue(sample("rows"));
    results.rows[1] = { node_id: 1, success: false, error: "boom", is_running: false };
    drawer.previewFromFailure = 1;
    drawer.failureBesideActive = true;
    const { host } = preview();
    const el = await host;
    await advance();
    expect(el.querySelector(".failure-card-stub")).toBeNull();
  });

  it("stacks the failure Data was opened from above the input when the dock is too narrow", async () => {
    node.getTableExample.mockResolvedValue(sample("rows"));
    results.rows[3] = { node_id: 3, success: false, error: "boom", is_running: false };
    drawer.previewFromFailure = 3;
    const { host } = preview();
    const el = await host;
    await advance();
    expect(text(el.querySelector(".failure-card-stub"))).toBe("3 failed (compact)");
    expect(el.querySelector(".dp-failure--fill")).toBeNull();
  });

  it("does not treat a running, skipped or successful node as failed", async () => {
    node.getTableExample.mockResolvedValue(sample("rows"));
    results.rows[1] = { node_id: 1, success: false, is_running: true };
    const { host } = preview();
    const el = await host;
    await advance();
    expect(el.querySelector(".failure-card-stub")).toBeNull();
    results.rows[1] = { node_id: 1, success: true, is_running: false };
    await settle();
    expect(el.querySelector(".failure-card-stub")).toBeNull();
  });
});
