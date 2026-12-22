// @vitest-environment happy-dom
import { reactive, ref } from "vue";
import { describe, expect, it, vi, beforeEach } from "vitest";
import { element, mountIn, settle, text } from "../../../__fixtures__/mount";

const h = vi.hoisted(() => ({
  drawer: null as unknown as { logTarget: { flowId: number; nodeId: number } | null },
  editor: null as unknown as {
    isRunning: boolean;
    requestLocate: (id: number) => void;
    requestNodeSettings: (id: number) => void;
  },
  flow: null as unknown as { flowId: number; vueFlowInstance: unknown },
  report: null as unknown as { node_step_result: unknown[] } | null,
  stream: null as unknown as Record<string, unknown>,
}));

vi.mock("../../../stores/drawer-store", () => ({ useDrawerStore: () => h.drawer }));
vi.mock("../../../stores/editor-store", () => ({ useEditorStore: () => h.editor }));
vi.mock("../../../stores/flow-store", () => ({ useFlowStore: () => h.flow }));
vi.mock("../../../stores/results-store", () => ({
  useResultsStore: () => ({ reportFor: () => h.report, latestFetch: () => null }),
}));
vi.mock("./useLogStream", () => ({ useLogStream: () => h.stream }));

import LogViewer from "./LogViewer.vue";

const LOG = [
  "2026-12-21 14:03:05,120 - INFO - Starting to run flowfile flow...",
  "2026-12-21 14:03:05,200 - INFO - Node ID: 1 - Reading the file",
  "2026-12-21 14:03:06,010 - ERROR - Node ID: 3 - Formula failed",
  "Traceback (most recent call last):",
  "ColumnNotFoundError: price",
  "2026-12-21 14:03:06,500 - WARNING - Node ID: 4 - Slow",
  "2026-12-21 14:03:07,000 - INFO - Flow completed!",
].join("\n");

const mountViewer = (props: Record<string, unknown> = { inDesigner: true }) =>
  mountIn(LogViewer, { props, stubs: { "el-button": element("button") } });

beforeEach(() => {
  h.drawer = reactive({ logTarget: null });
  h.editor = reactive({ isRunning: false, requestLocate: vi.fn(), requestNodeSettings: vi.fn() });
  h.flow = reactive({ flowId: 7, vueFlowInstance: { findNode: () => ({}) } });
  h.report = {
    node_step_result: [
      { node_id: 3, node_name: "formula", description: "Formula" },
      { node_id: 1, node_name: "read" },
    ],
  };
  h.stream = {
    logs: ref(""),
    connectionStatus: ref("disconnected"),
    errorMessage: ref<string | null>(null),
    retrying: ref(false),
    startStreamingLogs: vi.fn(),
    stopStreamingLogs: vi.fn(),
    clearLogs: vi.fn(),
    ensureRead: vi.fn(),
  };
});

const logs = () => h.stream.logs as { value: string };

describe("LogViewer", () => {
  it("greets an empty log with what to do, and says it is waiting for a run", async () => {
    const el = await mountViewer();
    expect(text(el.querySelector(".log-empty__title"))).toBe("Nothing logged yet");
    expect(text(el.querySelector(".log-empty"))).toContain(
      "Run the flow and each node writes what it is doing here.",
    );
    expect(text(el.querySelector(".log-status"))).toBe("Waiting for a run");
  });

  it("shows a run separator, tinted error rows and named node links", async () => {
    logs().value = LOG;
    const el = await mountViewer();
    expect(text(el.querySelector(".run-separator"))).toBe("Run started · 14:03:05");
    const errors = Array.from(el.querySelectorAll(".line.error"));
    expect(errors).toHaveLength(3);
    expect(text(errors[0].querySelector(".node-link"))).toBe("Formula (#3)");
    expect(el.querySelectorAll(".line.warning")).toHaveLength(1);
    expect(text(el.querySelector(".log-status"))).toBe("Run finished");

    (el.querySelector(".line.error .node-link") as HTMLButtonElement).click();
    expect(h.editor.requestLocate).toHaveBeenCalledWith(3);
    (el.querySelector(".line.error .line-action") as HTMLButtonElement).click();
    expect(h.editor.requestNodeSettings).toHaveBeenCalledWith(3);
  });

  it("says a finished run failed or was cancelled instead of showing a green dot", async () => {
    logs().value = LOG;
    h.report = { ...h.report!, success: false, number_of_nodes: 2 } as typeof h.report;
    const el = await mountViewer();
    expect(text(el.querySelector(".log-status"))).toBe("Run failed");
    expect(el.querySelector(".log-status.is-failed")).not.toBeNull();
    h.report = { ...h.report!, cancelled: true } as typeof h.report;
    const cancelled = await mountViewer();
    expect(text(cancelled.querySelector(".log-status"))).toBe("Run cancelled");
  });

  it("View logs waits for the node's error while the log is still arriving", async () => {
    const status = h.stream.connectionStatus as { value: string };
    status.value = "connected";
    logs().value = "2026-12-21 14:03:05,200 - INFO - Node ID: 3 - Starting";
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    const tops: number[] = [];
    Object.defineProperty(box, "scrollTop", { get: () => 0, set: (v: number) => tops.push(v) });
    Object.defineProperty(HTMLElement.prototype, "offsetTop", {
      configurable: true,
      get(this: HTMLElement) {
        return Number(this.dataset.line ?? 0) * 100;
      },
    });
    logs().value += "\n2026-12-21 14:03:05,300 - INFO - Node ID: 3 - Still going";
    await settle();
    expect(tops).toEqual([]); // no second jump to the same line
    logs().value += "\n2026-12-21 14:03:05,400 - ERROR - Node ID: 3 - Failed";
    await settle();
    expect(tops).toEqual([200]);
  });

  it("View logs survives the re-read that empties and scrolls the log", async () => {
    const status = h.stream.connectionStatus as { value: string };
    logs().value = "2026-12-21 14:03:05,100 - INFO - Node ID: 1 - Reading";
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    status.value = "connected";
    logs().value = "";
    await settle();
    box.dispatchEvent(new Event("scroll")); // the emptied box clamps to its top
    const tops: number[] = [];
    Object.defineProperty(box, "scrollTop", { get: () => 0, set: (v: number) => tops.push(v) });
    logs().value = "2026-12-21 14:03:05,100 - INFO - Node ID: 1 - Reading";
    await settle();
    expect(tops).toEqual([]);
    logs().value += "\n2026-12-21 14:03:05,400 - ERROR - Node ID: 3 - Failed";
    await settle();
    expect(tops).toHaveLength(1);
  });

  it("names a node the run never reached by its canvas type", async () => {
    logs().value = "2026-12-21 14:03:05,200 - INFO - Node ID: 9 - Skipping node 9";
    h.flow.vueFlowInstance = {
      findNode: () => ({ data: { nodeTemplate: { name: "Write data" } } }),
    };
    const el = await mountViewer();
    expect(text(el.querySelector(".node-link"))).toBe("Write data (#9)");
  });

  it("a target shows one chip, a thin bar on its lines, and its filter keeps the traceback", async () => {
    logs().value = LOG;
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    const el = await mountViewer();
    expect(text(el.querySelector(".log-target__chip"))).toContain("Showing Formula (#3)");
    expect(text(el.querySelector(".log-target__only"))).toBe("Only lines from Formula");
    expect(el.querySelectorAll(".line.targeted")).toHaveLength(3);

    const only = el.querySelector(".log-target__only input") as HTMLInputElement;
    only.checked = true;
    only.dispatchEvent(new Event("change"));
    await settle();
    const shown = Array.from(el.querySelectorAll(".log-lines [data-line]")).map((row) =>
      row.getAttribute("data-line"),
    );
    expect(shown).toEqual(["2", "3", "4"]);

    (el.querySelector(".log-target__close") as HTMLButtonElement).click();
    await settle();
    expect(h.drawer.logTarget).toBeNull();
    expect(el.querySelector(".log-target")).toBeNull();
  });

  it("a search with no match offers to clear it", async () => {
    logs().value = LOG;
    const el = await mountViewer();
    const input = el.querySelector("input[type='search']") as HTMLInputElement;
    input.value = "nothing like this";
    input.dispatchEvent(new Event("input"));
    await settle();
    expect(text(el.querySelector(".log-empty"))).toContain("No lines match “nothing like this”.");
  });

  it("a cleared view says so and how to get the log back", async () => {
    logs().value = LOG;
    h.stream.clearLogs = vi.fn(() => (logs().value = ""));
    const el = await mountViewer();
    (el.querySelector("[aria-label='Clear view']") as HTMLButtonElement).click();
    await settle();
    expect(text(el.querySelector(".log-empty__title"))).toBe("View cleared");
    expect(text(el.querySelector(".log-empty"))).toContain("Reload to show the whole log again.");
  });

  it("reads the log when it is shown, beside Results or back from its window", async () => {
    await mountViewer({ inDesigner: true, active: false });
    expect(h.stream.ensureRead).not.toHaveBeenCalled();
    await mountViewer({ inDesigner: true, active: true });
    expect(h.stream.ensureRead).toHaveBeenCalledTimes(1);
  });

  it("a failed read shows a notice with Reload and a status that says so", async () => {
    (h.stream.connectionStatus as { value: string }).value = "error";
    (h.stream.errorMessage as { value: string }).value =
      "Could not read this flow’s log. Try Reload.";
    const el = await mountViewer();
    expect(text(el.querySelector(".log-status"))).toBe("Couldn't load the log");
    const notice = el.querySelector(".log-notice.is-error");
    expect(text(notice)).toContain("Could not read this flow’s log.");
    (notice!.querySelector("button") as HTMLButtonElement).click();
    expect(h.stream.startStreamingLogs).toHaveBeenCalled();
  });

  it("is live while the stream is open; a pop-out names what it shows and links nothing", async () => {
    logs().value = LOG;
    (h.stream.connectionStatus as { value: string }).value = "connected";
    const el = await mountViewer({});
    expect(text(el.querySelector(".log-status"))).toBe("Live");
    expect(text(el.querySelector(".log-caption"))).toBe("Log of the latest run");
    expect(el.querySelector("button.node-link")).toBeNull();
    expect(text(el.querySelector(".node-link.is-static"))).toBe("Read (#1)");
  });
});
