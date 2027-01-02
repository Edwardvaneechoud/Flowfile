// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from "vitest";
import { ref } from "vue";
import { createPinia, setActivePinia } from "pinia";
import type { NodeResult, RunInformation } from "../../../types";
import { element, mountIn, settle, text } from "../../../__fixtures__/mount";
import { useEditorStore } from "../../../stores/editor-store";
import { useResultsStore } from "../../../stores/results-store";
import { useDrawerStore } from "../../../stores/drawer-store";
import Results from "./results.vue";

const mock = vi.hoisted(() => ({
  copy: vi.fn(async () => true),
  explain: vi.fn(async () => true),
  focus: vi.fn(),
  admin: false,
  aiDisabled: false,
}));
vi.mock("../../../composables/useNodes", () => ({ fetchNodeTemplates: async () => [] }));
vi.mock("../../../api/flow.api", () => ({ FlowApi: {} }));
vi.mock("../../../stores/auth-store", () => ({
  useAuthStore: () => ({ isAdmin: mock.admin }),
}));
vi.mock("../../../stores/ai-settings-store", () => ({
  useAiSettingsStore: () => ({ aiDisabled: mock.aiDisabled }),
}));
vi.mock("../../../stores/flow-store", () => ({
  useFlowStore: () => ({
    flowId: 1,
    vueFlowInstance: {
      findNode: (id: string) => Number(id) < 5,
      getEdges: ref([
        { id: "a", source: "1", target: "2", sourceHandle: "output-0", targetHandle: "input-0" },
      ]),
    },
  }),
}));
vi.mock("../../../composables/usePopout", () => ({ usePopout: () => ({ focus: mock.focus }) }));
vi.mock("../../assistant/assistantBusy", () => ({ useAssistantBusy: () => ref(false) }));
vi.mock("../../assistant/assistantDelivery", () => ({ deliverToAssistant: mock.explain }));
vi.mock("../../../utils/clipboardUtils", () => ({ copyTextEverywhere: mock.copy }));
vi.mock("element-plus", () => ({ ElMessage: { success: vi.fn(), error: vi.fn() } }));

const node = (node_id: number, success: boolean | null, error = ""): NodeResult => ({
  node_id,
  node_name: node_id === 1 ? "Catalog reader" : node_id === 2 ? "Formula" : "Writer",
  start_timestamp: 1794338581,
  end_timestamp: 1794338582,
  success,
  error,
  run_time_ms: 1200,
  is_running: success === null,
});
const run = (fields: Partial<RunInformation> = {}): RunInformation => ({
  flow_id: 1,
  start_time: "2026-11-10T10:00:00",
  end_time: "2026-11-10T10:00:05",
  success: false,
  is_running: false,
  execution_mode: "Development",
  nodes_completed: 1,
  number_of_nodes: 4,
  node_step_result: [node(1, true), node(2, false, "Formula 1: column 'amunt' not found")],
  run_type: "full_run",
  ...fields,
});

let host: HTMLElement;
const stubs = { "el-button": element("button"), "router-link": element("a") };
const show = async (info: RunInformation | null = run(), props: Record<string, unknown> = {}) => {
  setActivePinia(createPinia());
  const pinia = createPinia();
  setActivePinia(pinia);
  if (info) useResultsStore().insertRunResult(info);
  host = await mountIn(Results, { pinia, props, stubs });
};
const all = () => text(host);
const card = () => text(host.querySelector(".execution-strip"));
const rowEl = (id: number) => host.querySelector<HTMLElement>(`[data-node-row="${id}"]`)!;
const card2 = () => rowEl(2).querySelector(".execution-strip");
const buttons = (scope: Element | null = host) =>
  Array.from(scope?.querySelectorAll<HTMLButtonElement>("button") ?? []);
const click = async (label: string, scope: Element | null = host) => {
  const button = buttons(scope).find((b) => text(b) === label);
  expect(button, label).toBeDefined();
  button!.click();
  await settle();
};

afterEach(() => {
  vi.clearAllMocks();
  mock.admin = false;
  mock.aiDisabled = false;
});

describe("Results", () => {
  it("shows a friendly empty state with a Run flow button before the first run", async () => {
    await show(null);
    expect(all()).toContain("Your flow hasn't run yet");
    expect(all()).toContain("Press Run to process your data");
    await click("play_arrow Run flow");
    expect(useEditorStore().runRequest).toBe(1);
  });

  it("states the outcome, the duration and where the flow stopped, with the error in place", async () => {
    await show();
    expect(all()).toContain("Flow stopped at Formula after 5 s");
    expect(all()).toContain("1 succeeded · 1 failed · 2 did not run");
    const ids = Array.from(host.querySelectorAll("[data-node-row]")).map((el) =>
      el.getAttribute("data-node-row"),
    );
    expect(ids).toEqual(["1", "2"]);
    expect(text(rowEl(2).querySelector(".execution-strip"))).toContain(
      "Column “amunt” is missing from the input.",
    );
    expect(text(rowEl(1))).toContain("1.2 s");
    expect(text(rowEl(1))).not.toContain("Succeeded");
    expect(all()).toContain("2 later nodes did not run because Formula failed.");
    expect(all()).not.toMatch(/Previous run|Latest run|Last run|#2/);
  });

  it("offers Fix with AI, input, settings and logs straight from the failure", async () => {
    await show();
    await click("auto_awesome Fix with AI");
    expect(mock.explain).toHaveBeenCalledWith(
      expect.objectContaining({ flowId: 1, nodeId: 2, error: expect.stringContaining("amunt") }),
    );
    await click("View input");
    expect(useEditorStore().nodeDataOpenRequest).toMatchObject({
      nodeId: 1,
      handle: "output-0",
      fromFailure: 2,
    });
    await click("Edit settings");
    expect(useEditorStore().nodeSettingsOpenRequest.nodeId).toBe(2);
    await click("View logs", rowEl(2));
    const drawer = useDrawerStore();
    expect(drawer.logTarget).toEqual({ flowId: 1, nodeId: 2 });
    expect(drawer.activeTab.bottomDock).toBe("logs");
    await click("Show error text");
    expect(card()).toContain("Node #2");
    expect(card()).toContain("column 'amunt' not found");
    await click("content_copy Copy error");
    expect(mock.copy).toHaveBeenCalledWith("Formula 1: column 'amunt' not found");
    expect(card()).toContain("Hide error text");
  });

  it("hides Fix with AI while AI is off", async () => {
    mock.aiDisabled = true;
    await show();
    expect(card()).not.toContain("Fix with AI");
    expect(card()).toContain("Edit settings");
  });

  it("keeps the flow failure, its AI help and logs through a node fetch", async () => {
    await show();
    useResultsStore().insertRunResult(
      run({ run_type: "fetch_one", success: true, node_step_result: [node(1, true)] }),
    );
    await settle();
    expect(all()).toContain("Flow stopped at Formula");
    expect(all()).toContain("Preview of Catalog reader refreshed in 5 s");
    expect(card()).toContain("amunt");
    expect(card()).toContain("Fix with AI");
    expect(card()).toContain("View logs");
    expect(all()).not.toContain("Node fetch");
  });

  it("shows a failed fetch as a red line under the flow summary", async () => {
    await show(run({ success: true, node_step_result: [node(1, true), node(2, true)] }));
    useResultsStore().insertRunResult(
      run({ run_type: "fetch_one", node_step_result: [node(2, false, "boom")] }),
    );
    await settle();
    expect(all()).toContain("Flow finished in 5 s");
    const line = host.querySelector(".fetch-line")!;
    expect(line.classList).toContain("tone-failed");
    expect(text(line)).toContain("Preview of Formula failed");
    await click("See why", line);
    expect(useEditorStore().nodeDataOpenRequest.nodeId).toBe(2);
  });

  it("selects and expands another failure in place", async () => {
    await show(
      run({
        node_step_result: [node(1, false, "first broke"), node(2, true), node(3, false, "third")],
      }),
    );
    expect(all()).toContain("2 nodes failed");
    expect(text(rowEl(1))).toContain("first broke");
    expect(rowEl(3).querySelector(".execution-strip")).toBeNull();
    expect(text(rowEl(3))).toContain("third");
    rowEl(3).querySelector<HTMLButtonElement>(".row-head")!.click();
    await settle();
    expect(useResultsStore().diagnosticNode[1]).toBe(3);
    expect(rowEl(1).querySelector(".execution-strip")).toBeNull();
    expect(text(rowEl(3).querySelector(".execution-strip"))).toContain("third");
    expect(all()).toContain("1 later node did not run because earlier nodes failed.");
  });

  it("opens a folded failure again when it is selected again", async () => {
    await show();
    rowEl(2).querySelector<HTMLButtonElement>(".row-head")!.click();
    await settle();
    expect(rowEl(2).querySelector(".execution-strip")).toBeNull();
    useDrawerStore().showFailure(2);
    await settle();
    expect(rowEl(2).querySelector(".execution-strip")).not.toBeNull();
  });

  it("expands a succeeded row into its actions and times", async () => {
    await show();
    rowEl(1).querySelector<HTMLButtonElement>(".row-head")!.click();
    await settle();
    expect(text(rowEl(1))).toContain("took 1.2 s");
    await click("center_focus_strong Show on canvas", rowEl(1));
    expect(useEditorStore().locateRequest.nodeId).toBe(1);
    await click("table_view Preview data", rowEl(1));
    expect(useEditorStore().nodeDataOpenRequest.nodeId).toBe(1);
    await click("tune Open settings", rowEl(1));
    expect(useEditorStore().nodeSettingsOpenRequest.nodeId).toBe(1);
  });

  it("says a removed node is gone instead of offering its actions", async () => {
    await show(run({ success: true, node_step_result: [node(1, true), node(7, true)] }));
    rowEl(7).querySelector<HTMLButtonElement>(".row-head")!.click();
    await settle();
    expect(text(rowEl(7))).toContain("This node was removed from the flow.");
    expect(text(rowEl(7))).not.toContain("Open settings");
  });

  it("shows success with gates, and a cancelled run without red", async () => {
    await show(
      run({
        success: true,
        number_of_nodes: 3,
        node_step_result: [node(1, true), node(2, true), { ...node(3, true), skipped: true }],
      }),
    );
    expect(all()).toContain("Flow finished in 5 s");
    expect(all()).toContain("2 nodes succeeded, 1 skipped (gate closed)");
    expect(text(rowEl(3))).toContain("Skipped (gate closed)");
    expect(rowEl(3).classList).toContain("tone-skipped");
    const stopped = { ...node(2, null), is_running: false, cancelled: true };
    await show(run({ cancelled: true, node_step_result: [node(1, true), stopped] }));
    expect(all()).toContain("Run cancelled after 5 s");
    expect(text(rowEl(2))).toContain("Cancelled");
    expect(host.querySelector(".execution-strip")).toBeNull();
    expect(all()).toContain("2 nodes did not run because the run was cancelled.");
  });

  it("shows live progress while running and clears the old rows while starting", async () => {
    await show();
    const results = useResultsStore();
    results.markRunStarted(1, "Performance");
    useEditorStore().isRunning = true;
    await settle();
    expect(all()).toContain("Starting your flow…");
    expect(all()).toContain("Performance mode");
    expect(host.querySelector("[data-node-row]")).toBeNull();
    results.insertRunResult(
      run({
        start_time: "2026-11-10T10:04:00",
        end_time: null,
        is_running: true,
        success: null,
        nodes_completed: 1,
        node_step_result: [node(1, true), node(2, null)],
      }),
    );
    await settle();
    expect(all()).toContain("Running… 1 of 4 nodes done");
    expect(all()).toContain("Development mode");
    expect(host.querySelector('[role="progressbar"]')).not.toBeNull();
    expect(rowEl(2).classList).toContain("tone-running");
    expect(text(rowEl(2))).toContain("Running");
    expect(host.querySelector(".execution-strip")).toBeNull();
  });

  it("scrolls to a failure selected before the dock opened", async () => {
    const scroll = vi.fn();
    HTMLElement.prototype.scrollIntoView = scroll;
    await show();
    await settle();
    expect(scroll).toHaveBeenCalled();
    expect((scroll.mock.contexts[0] as HTMLElement).dataset.nodeRow).toBe("2");
  });

  it("shows the failed node on the canvas from its card", async () => {
    await show();
    await click("Show on canvas", card2());
    expect(useEditorStore().locateRequest.nodeId).toBe(2);
  });

  it("offers Run again when settings changed after the run", async () => {
    await show();
    const editor = useEditorStore();
    // Only touching the drawer is no change.
    editor.drawerHasPendingEdits = () => true;
    editor.drawCloseFunction = () => undefined;
    await settle();
    expect(all()).not.toContain("You changed settings");
    useResultsStore().settingsChanged[1] = true;
    await settle();
    expect(all()).toContain("You changed settings after this run.");
    await click("play_arrow Run again");
    expect(editor.runRequest).toBe(1);
  });

  it("does not doubt the run report when only a preview fetch lost contact", async () => {
    await show();
    const editor = useEditorStore();
    editor.isRunning = true;
    editor.statusUnavailable = true;
    editor.statusLostOnFetch = true;
    await settle();
    expect(all()).not.toContain("We lost contact with this run");
    expect(all()).toContain("Flow stopped at Formula");
  });

  it("offers Retry status when contact with the run is lost", async () => {
    await show();
    const editor = useEditorStore();
    editor.isRunning = true;
    editor.statusUnavailable = true;
    await settle();
    expect(all()).toContain("We lost contact with this run");
    await click("refresh Retry status");
    expect(editor.retryStatusRequest).toBe(1);
  });

  it("explains a failed run with no node error and links to the logs", async () => {
    await show(run({ node_step_result: [node(1, true)] }));
    expect(all()).toContain("The flow stopped before any node reported an error.");
    await click("Open logs");
    expect(useDrawerStore().activeTab.bottomDock).toBe("logs");
  });

  it("focuses the logs window instead of a hidden tab when the logs are popped out", async () => {
    await show(run({ node_step_result: [node(1, true)] }));
    useEditorStore().isPoppedOut = () => true;
    await click("Open logs");
    expect(mock.focus).toHaveBeenCalledWith(1);
    expect(useDrawerStore().activeTab.bottomDock).not.toBe("logs");
  });

  it("shows one titled banner when every failure shares a compute error", async () => {
    const error = "HTTPConnectionPool: Failed to resolve worker";
    const failed = {
      ...node(1, false, error),
      compute_error: "ComputeUnavailable",
      backend_id: "worker",
    };
    await show(run({ node_step_result: [failed, { ...failed, node_id: 2 }] }));
    const banner = host.querySelector(".compute-error-banner")!;
    expect(text(banner)).toContain("The compute backend could not be reached");
    expect(text(banner).split(error)).toHaveLength(2);
    expect(text(banner)).toContain("Ask your administrator to check the worker.");
    expect(host.querySelector(".execution-strip")).toBeNull();
    expect(rowEl(1).classList).toContain("tone-failed");
    expect(text(rowEl(1))).toContain("Couldn't reach the worker");
  });

  it("groups repeated compute messages on mixed failures and keeps the raw text behind a toggle", async () => {
    mock.admin = true;
    const error = "HTTPConnectionPool: Failed to resolve worker";
    const failed = {
      ...node(1, false, error),
      compute_error: "ComputeUnavailable",
      backend_id: "worker",
    };
    await show(
      run({
        node_step_result: [failed, { ...failed, node_id: 2 }, node(3, false, "plain failure")],
      }),
    );
    expect(host.querySelector(".compute-error-banner")).toBeNull();
    expect(card()).toContain("its address could not be found");
    expect(card()).toContain("The same error happened on 2 nodes.");
    expect(card()).toContain("Check workers");
    expect(card()).not.toContain("Fix with AI");
    expect(card()).not.toContain("Edit settings");
    expect(card()).not.toContain(error);
    await click("Show error text");
    expect(card()).toContain("Node #1 · ComputeUnavailable · worker · 1200 ms");
    expect(card()).toContain(error);
  });

  it("shows the current settings warning on the failure and the others in a notice", async () => {
    await show(run({ node_step_result: [node(2, false, "Aggregation failed")] }));
    const results = useResultsStore();
    results.setNodeValidation(1, 2, {
      isValid: false,
      error: "Column(s) not available from the main input: product",
    });
    results.setNodeValidation(1, 3, { isValid: false, error: "Pick a column" });
    await settle();
    expect(card()).toContain("Aggregation failed");
    expect(card()).toContain("Your current settings also report: Missing from the input: product");
    const notice = host.querySelector('[data-testid="settings-warnings"]')!;
    expect(text(notice)).toContain("1 node has settings to check");
    await click("Show", notice);
    expect(text(notice)).toContain("Node 3: Pick a column");
    await click("Node 3", notice);
    expect(useEditorStore().nodeSettingsOpenRequest.nodeId).toBe(3);
  });

  it("restores the Performance mode notice with a dismiss", async () => {
    await show(
      run({
        success: true,
        execution_mode: "Performance",
        node_step_result: [node(1, true)],
      }),
    );
    expect(all()).toContain("This flow ran in Performance mode");
    await click("Development mode");
    expect(useEditorStore().flowSettingsOpenRequest).toBe(1);
    await click("×");
    expect(all()).not.toContain("Performance mode");
  });

  it("restores the placement notice with node names, details and a dismiss", async () => {
    const moved = {
      ...node(2, true),
      backend_id: "worker",
      fallback_from: "worker:gpu",
      fallback_reason: "it reads a local file",
    };
    await show(run({ success: true, node_step_result: [node(1, true), moved] }));
    const notice = host.querySelector('[data-testid="placement-notice"]')!;
    expect(text(notice)).toContain("1 node ran on");
    await click("Show details", notice);
    expect(text(notice)).toContain("Formula it reads a local file");
    await click("Formula", notice);
    expect(useEditorStore().locateRequest.nodeId).toBe(2);
    await click("×", notice);
    expect(host.querySelector('[data-testid="placement-notice"]')).toBeNull();
  });

  it("beside Data shows the summary and a compact card without a pager", async () => {
    await show(
      run({ node_step_result: [node(1, false, "first broke"), node(2, false, "second broke")] }),
      { compact: true },
    );
    expect(all()).toContain("2 nodes failed");
    expect(host.querySelectorAll(".execution-strip")).toHaveLength(1);
    expect(host.querySelector('[aria-label="Next error"]')).toBeNull();
    expect(host.querySelector("[data-node-row]")).toBeNull();
    expect(card()).toContain("Catalog reader failed");
    expect(card()).toContain("1 of 2 errors");
    await click("See all");
    const drawer = useDrawerStore();
    expect(drawer.activeTab.bottomDock).toBe("results");
    expect(useResultsStore().diagnosticNode[1]).toBe(1);
  });
});
