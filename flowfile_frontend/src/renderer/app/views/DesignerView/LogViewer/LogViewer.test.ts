// @vitest-environment happy-dom
import {
  reactive,
  ref,
  shallowRef,
  triggerRef,
  type FunctionalComponent,
  type ShallowRef,
} from "vue";
import { afterEach, describe, expect, it, vi, beforeEach } from "vitest";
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
import { appendLine, type LogEntry, type StreamedLine } from "./logLines";

const at = (time: string) => "2026-12-21 " + time + ".000";
const node = (node_id: number, message: string, level: StreamedLine["level"] = "INFO") => ({
  message,
  level,
  node_id,
  time: at("14:03:06"),
});
const LOG: StreamedLine[] = [
  { message: "Run started: 3 nodes", level: "INFO", time: at("14:03:05"), event: "run_started" },
  node(1, "Reading the file"),
  node(3, "Formula failed", "ERROR"),
  { message: "Traceback (most recent call last):", continuation: true },
  { message: "  ColumnNotFoundError: price", continuation: true },
  node(4, "Slow", "WARNING"),
  { message: "Run failed after 2 s", level: "ERROR", time: at("14:03:07"), event: "run_failed" },
];

const popover: FunctionalComponent = (_, { slots }) => [slots.reference?.(), slots.default?.()];
popover.inheritAttrs = false;
const mountViewer = (props: Record<string, unknown> = { inDesigner: true }) =>
  mountIn(LogViewer, { props, stubs: { "el-button": element("button"), "el-popover": popover } });

const entries = () => h.stream.entries as ShallowRef<LogEntry[]>;
const write = (...lines: StreamedLine[]) => {
  lines.forEach((line) => appendLine(entries().value, line));
  triggerRef(entries());
};
const shown = (el: Element) =>
  Array.from(el.querySelectorAll(".log-lines [data-line]")).map((row) =>
    Number(row.getAttribute("data-line")),
  );
const click = async (el: Element | null | undefined) => {
  (el as HTMLElement).click();
  await settle();
};
const button = (el: Element, label: string) =>
  Array.from(el.querySelectorAll("button")).find((b) => text(b) === label);
const option = (el: Element, label: string) =>
  Array.from(el.querySelectorAll(".node-filter-menu label")).find((l) => text(l).includes(label));

const LAYOUT = ["offsetTop", "offsetHeight"] as const;
const layout = LAYOUT.map((name) => Object.getOwnPropertyDescriptor(HTMLElement.prototype, name));
afterEach(() =>
  LAYOUT.forEach((name, i) =>
    layout[i]
      ? Object.defineProperty(HTMLElement.prototype, name, layout[i])
      : Reflect.deleteProperty(HTMLElement.prototype, name),
  ),
);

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
    entries: shallowRef([]),
    connectionStatus: ref("disconnected"),
    errorMessage: ref<string | null>(null),
    retrying: ref(false),
    startStreamingLogs: vi.fn(),
    stopStreamingLogs: vi.fn(),
    clearLogs: vi.fn(),
    ensureRead: vi.fn(),
  };
});

describe("LogViewer", () => {
  it("greets an empty log with what to do, and says it is waiting for a run", async () => {
    const el = await mountViewer();
    expect(text(el.querySelector(".log-empty__title"))).toBe("Nothing logged yet");
    expect(text(el.querySelector(".log-empty"))).toContain(
      "Run the flow and each node writes what it is doing here.",
    );
    expect(text(el.querySelector(".log-status"))).toBe("Waiting for a run");
  });

  it("shows a run separator, one tinted row per error with its traceback, and node links", async () => {
    write(...LOG);
    const el = await mountViewer();
    expect(text(el.querySelector(".run-separator"))).toBe("Run started: 3 nodes · 14:03:05");
    const [error, ...others] = Array.from(el.querySelectorAll(".line.error"));
    expect(others).toHaveLength(0);
    expect(text(error.querySelector(".node-link"))).toBe("Formula (#3)");
    expect(error.querySelector(".detail")!.textContent).toBe(
      "Traceback (most recent call last):\n  ColumnNotFoundError: price",
    );
    expect(text(el.querySelector(".line.flow-failed .msg"))).toBe("Run failed after 2 s");
    expect(el.querySelectorAll(".line.warning")).toHaveLength(1);
    expect(text(el.querySelector(".log-status"))).toBe("Run failed");

    (error.querySelector(".node-link") as HTMLButtonElement).click();
    expect(h.editor.requestLocate).toHaveBeenCalledWith(3);
    await click(button(error, "Open settings"));
    expect(h.editor.requestNodeSettings).toHaveBeenCalledWith(3);
  });

  it("the node filter shows only the picked nodes, any number of them", async () => {
    write(...LOG);
    const el = await mountViewer();
    const menu = el.querySelector(".node-filter-menu")!;
    expect(Array.from(menu.querySelectorAll("label")).map(text)).toEqual([
      "Messages about the flow2",
      "Read (#1)1",
      "Formula (#3)error1",
      "Node 4warning1",
    ]);

    await click(option(el, "Formula")!.querySelector("input"));
    expect(shown(el)).toEqual([2]);
    expect(text(el.querySelector(".node-filter__text"))).toBe("Formula (#3)");
    await click(option(el, "Read")!.querySelector("input"));
    expect(shown(el)).toEqual([1, 2]);
    expect(text(el.querySelector(".node-filter__text"))).toBe("2 picked");

    await click(button(menu, "Show all nodes"));
    expect(shown(el)).toEqual([0, 1, 2, 3, 4]);
    expect(text(el.querySelector(".node-filter__text"))).toBe("All nodes");
  });

  it("a row filters to its node, and the pick outlives a rerun but not a move to another flow", async () => {
    write(...LOG);
    const el = await mountViewer();
    await click(el.querySelector("[aria-label='Only lines from Read (#1)']"));
    expect(shown(el)).toEqual([1]);

    h.editor.isRunning = true;
    entries().value = [];
    await settle();
    write(LOG[0], node(3, "Running"));
    await settle();
    expect(shown(el)).toEqual([]);
    expect(option(el, "Read")).toBeDefined(); // still there to unpick, though it wrote nothing yet
    write(node(1, "Reading again"));
    await settle();
    expect(shown(el)).toEqual([2]);

    h.flow.flowId = 8;
    await settle();
    expect(shown(el)).toEqual([0, 1, 2]);
  });

  it("the level buttons count what the picked nodes logged and keep only that", async () => {
    write(...LOG);
    const el = await mountViewer();
    const levels = () => Array.from(el.querySelectorAll(".log-level")).map(text);
    expect(levels()).toEqual(["1 error", "1 warning"]);
    await click(button(el, "1 error"));
    expect(shown(el)).toEqual([2]);
    await click(button(el, "1 warning"));
    expect(shown(el)).toEqual([2, 3]);

    await click(option(el, "Read")!.querySelector("input"));
    expect(shown(el)).toEqual([]);
    expect(levels()).toEqual(["0 errors", "0 warnings"]);
    await click(button(el, "Show all lines"));
    expect(shown(el)).toEqual([0, 1, 2, 3, 4]);
  });

  it("filtering without a target keeps following the end of a live log", async () => {
    write(...LOG);
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    const tops: number[] = [];
    Object.defineProperty(box, "scrollHeight", { get: () => 900 });
    Object.defineProperty(box, "scrollTop", { get: () => 900, set: (v: number) => tops.push(v) });
    await click(option(el, "Read")!.querySelector("input"));
    write(node(1, "Still reading"));
    await settle();
    expect(tops).toEqual([900, 900]);
  });

  it("a drag of the scrollbar leaves the end though a line arrived after it was pressed", async () => {
    write(...LOG);
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    let height = 2000;
    let top = 1850;
    Object.defineProperty(box, "scrollHeight", { get: () => height });
    Object.defineProperty(box, "clientHeight", { get: () => 150 });
    Object.defineProperty(box, "scrollTop", {
      get: () => top,
      set: (v: number) => (top = Math.min(v, height - 150)),
    });
    box.dispatchEvent(new Event("pointerdown"));
    height = 2100;
    write(node(1, "Still reading"));
    await settle();
    expect(top).toBe(1950);
    box.dispatchEvent(new Event("scroll")); // the viewer's own

    top = 1200;
    box.dispatchEvent(new Event("scroll"));
    height = 2200;
    write(node(1, "And reading"));
    await settle();
    expect(top).toBe(1200);

    // Back at the end and released, the viewer follows again and its own scrolling is not taken for the reader's.
    top = 2050;
    box.dispatchEvent(new Event("scroll"));
    window.dispatchEvent(new Event("pointerup"));
    height = 2300;
    write(node(1, "More"));
    await settle();
    expect(top).toBe(2150);
    top = 100;
    box.dispatchEvent(new Event("scroll"));
    height = 2400;
    write(node(1, "The last"));
    await settle();
    expect(top).toBe(2250);
  });

  it("a scrollbar pulled back down follows again though a line arrived just then", async () => {
    write(...LOG);
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    let height = 2000;
    let top = 1850;
    Object.defineProperty(box, "scrollHeight", { get: () => height });
    Object.defineProperty(box, "clientHeight", { get: () => 150 });
    Object.defineProperty(box, "scrollTop", { get: () => top, set: (v: number) => (top = v) });
    const drag = (to: number) => {
      top = to;
      box.dispatchEvent(new Event("scroll"));
    };
    const grow = async (by: number) => {
      write(node(1, "Still reading"));
      await settle();
      height += by;
    };
    box.dispatchEvent(new Event("pointerdown"));
    drag(1200);
    await grow(23);
    expect(top).toBe(1200);
    drag(1500);
    await grow(23);
    expect(top, "not yet at the end").toBe(1500);

    drag(1873); // the end before that last line
    await grow(23);
    expect(top).toBe(2046);
  });

  it("a filter that shortens the list neither starts following nor loses the reader's place", async () => {
    write(...LOG);
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    let height = 2000;
    let top = 300;
    Object.defineProperty(box, "scrollHeight", { get: () => height });
    Object.defineProperty(box, "clientHeight", { get: () => 150 });
    Object.defineProperty(box, "scrollTop", { get: () => top, set: (v: number) => (top = v) });
    const rowProperty = (name: string, get: (this: HTMLElement) => number) =>
      Object.defineProperty(HTMLElement.prototype, name, { configurable: true, get });
    rowProperty("offsetTop", function () {
      return Number(this.dataset.line ?? 0) * 100;
    });
    rowProperty("offsetHeight", () => 100);
    box.dispatchEvent(new Event("wheel"));
    box.dispatchEvent(new Event("scroll"));

    await click(option(el, "Read")!.querySelector("input"));
    height = 150;
    top = 0;
    box.dispatchEvent(new Event("scroll")); // the browser clamps the shorter list
    await settle();
    expect(el.querySelector<HTMLButtonElement>("[aria-label='Jump to latest']")!.disabled).toBe(
      false,
    );
    height = 2000;
    await click(button(el, "Show all nodes"));
    expect(top).toBe(300);
  });

  it("a pick for a target ends with the target, unless a rerun ended it", async () => {
    write(...LOG);
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    const el = await mountViewer();
    expect(shown(el)).toEqual([2]);
    h.drawer.logTarget = null; // the Logs tab clicked
    await settle();
    expect(shown(el)).toEqual([0, 1, 2, 3, 4]);

    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    await settle();
    h.editor.isRunning = true;
    await settle();
    expect(h.drawer.logTarget).toBeNull();
    expect(shown(el)).toEqual([2]);
  });

  it("another node can be picked beside the target's, and dropping the target's node drops the target", async () => {
    write(...LOG);
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    const el = await mountViewer();
    await click(option(el, "Read")!.querySelector("input"));
    expect(shown(el)).toEqual([1, 2]);
    expect(h.drawer.logTarget).not.toBeNull();
    await click(option(el, "Formula")!.querySelector("input"));
    expect(h.drawer.logTarget).toBeNull();
    expect(el.querySelector(".log-target")).toBeNull();
    expect(shown(el)).toEqual([1]);
  });

  it("draws the last thousand records of a long log, and earlier ones on demand or for a target", async () => {
    write(node(3, "Failed", "ERROR"));
    write(...Array.from({ length: 2500 }, (_, i) => node(1, "line " + i)));
    const el = await mountViewer();
    expect(shown(el)).toHaveLength(1000);
    expect(shown(el).at(-1)).toBe(2500);
    await click(button(el, "Show earlier lines (1,501 above)"));
    expect(shown(el)).toHaveLength(2000);
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    await settle();
    expect(shown(el)[0]).toBe(0);
  });

  it("a long log that arrives in bursts keeps to its last rows, and a reader elsewhere is not moved", async () => {
    const lines = Array.from({ length: 1500 }, (_, i) => node(1, "line " + i));
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    let top = 0;
    Object.defineProperty(box, "scrollHeight", { get: () => 90000 });
    Object.defineProperty(box, "scrollTop", { get: () => top, set: (v: number) => (top = v) });
    write(...lines);
    await settle();
    top = 100; // the event of an earlier jump to the end, seen after more lines came
    box.dispatchEvent(new Event("scroll"));
    write(...lines);
    await settle();
    expect(shown(el)).toHaveLength(1000);
    expect(shown(el).at(-1)).toBe(2999);

    top = 100;
    box.dispatchEvent(new Event("wheel"));
    box.dispatchEvent(new Event("scroll"));
    await settle();
    const before = shown(el);
    write(...lines);
    await settle();
    expect(shown(el)).toEqual(before);
    await click(button(el, "Show later lines (1,500 below)"));
    expect(shown(el)).toHaveLength(2000);
    await click(el.querySelector("[aria-label='Jump to latest']"));
    expect(shown(el)).toHaveLength(1000);
    expect(shown(el).at(-1)).toBe(4499);
  });

  it("folds a long plan until it is opened or the search finds a line in it", async () => {
    write(node(2, "Plan of the write:"));
    for (const step of ["FILTER", "FROM", "CSV SCAN", "PROJECT 3/16"])
      write({ message: step, continuation: true });
    const el = await mountViewer();
    expect(el.querySelector(".detail")).toBeNull();
    await click(button(el, "Show 4 more lines"));
    expect(text(el.querySelector(".detail"))).toContain("CSV SCAN");
    await click(button(el, "Hide them"));
    expect(el.querySelector(".detail")).toBeNull();

    const input = el.querySelector("input[type='search']") as HTMLInputElement;
    input.value = "csv scan";
    input.dispatchEvent(new Event("input"));
    await settle();
    expect(shown(el)).toEqual([0]);
    expect(text(el.querySelector(".detail"))).toContain("CSV SCAN");
  });

  it("a record that grows while it is shown shows its new lines", async () => {
    write(node(3, "Failed", "ERROR"));
    const el = await mountViewer();
    write({ message: "KeyError: 'a'", continuation: true });
    await settle();
    expect(text(el.querySelector(".detail"))).toBe("KeyError: 'a'");
  });

  it("says how the run ended as soon as the log does, before the run's report arrives", async () => {
    write(...LOG);
    h.editor.isRunning = true;
    const el = await mountViewer();
    expect(text(el.querySelector(".log-status"))).toBe("Run failed");
    entries().value = [];
    write({ message: "Run started: 1 node", event: "run_started" });
    await settle();
    expect(text(el.querySelector(".log-status"))).toBe("Connecting…");
    write({ message: "Run finished in 2 s", event: "run_finished" });
    await settle();
    expect(text(el.querySelector(".log-status"))).toBe("Run finished");
  });

  it("takes the outcome from the report where the log has no end of a run", async () => {
    write(node(1, "Fetched"));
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
    write(node(3, "Starting"));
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
    write(node(3, "Still going"));
    await settle();
    expect(tops).toEqual([]); // no second jump to the same line
    write(node(3, "Failed", "ERROR"));
    await settle();
    expect(tops).toEqual([200]);
  });

  it("View logs survives the re-read that empties and scrolls the log", async () => {
    const status = h.stream.connectionStatus as { value: string };
    write(node(1, "Reading"));
    const el = await mountViewer();
    const box = el.querySelector(".log-lines") as HTMLElement;
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    status.value = "connected";
    entries().value = [];
    await settle();
    box.dispatchEvent(new Event("scroll")); // the emptied box clamps to its top
    const tops: number[] = [];
    Object.defineProperty(box, "scrollTop", { get: () => 0, set: (v: number) => tops.push(v) });
    write(node(1, "Reading"));
    await settle();
    expect(tops).toEqual([]);
    write(node(3, "Failed", "ERROR"));
    await settle();
    expect(tops).toHaveLength(1);
  });

  it("names a node by the type core sent where there is no canvas and no report", async () => {
    h.report = null;
    h.flow.vueFlowInstance = null;
    write({ ...node(5, "Sorting"), node_type: "group_by" });
    const el = await mountViewer({});
    expect(text(el.querySelector(".node-link"))).toBe("Group by (#5)");
  });

  it("names a node the run never reached by its canvas type", async () => {
    write(node(9, "Not run"));
    h.flow.vueFlowInstance = {
      findNode: () => ({ data: { nodeTemplate: { name: "Write data" } } }),
    };
    const el = await mountViewer();
    expect(text(el.querySelector(".node-link"))).toBe("Write data (#9)");
  });

  it("a target shows only its node's lines with their traceback, and all lines once its box is unticked", async () => {
    write(...LOG);
    h.drawer.logTarget = { flowId: 7, nodeId: 3 };
    const el = await mountViewer();
    expect(text(el.querySelector(".log-target__chip"))).toContain("Showing Formula (#3)");
    expect(text(el.querySelector(".log-target__only"))).toBe("Only lines from Formula");
    const only = el.querySelector(".log-target__only input") as HTMLInputElement;
    expect(only.checked).toBe(true);
    expect(shown(el)).toEqual([2]);
    expect(text(el.querySelector(".detail"))).toContain("ColumnNotFoundError");

    only.checked = false;
    only.dispatchEvent(new Event("change"));
    await settle();
    expect(shown(el)).toEqual([0, 1, 2, 3, 4]);
    expect(el.querySelectorAll(".line.targeted")).toHaveLength(1);

    h.drawer.logTarget = { flowId: 7, nodeId: 3 }; // View logs again
    await settle();
    expect(shown(el)).toEqual([2]);

    (el.querySelector(".log-target__close") as HTMLButtonElement).click();
    await settle();
    expect(h.drawer.logTarget).toBeNull();
    expect(el.querySelector(".log-target")).toBeNull();
    expect(shown(el)).toEqual([0, 1, 2, 3, 4]);
  });

  it("a search with no match offers to clear it", async () => {
    write(...LOG);
    const el = await mountViewer();
    const input = el.querySelector("input[type='search']") as HTMLInputElement;
    input.value = "nothing like this";
    input.dispatchEvent(new Event("input"));
    await settle();
    expect(text(el.querySelector(".log-empty"))).toContain("No lines match “nothing like this”.");
  });

  it("a cleared view says so and how to get the log back", async () => {
    write(...LOG);
    h.stream.clearLogs = vi.fn(() => (entries().value = []));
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
    write(...LOG);
    (h.stream.connectionStatus as { value: string }).value = "connected";
    const el = await mountViewer({});
    expect(text(el.querySelector(".log-status"))).toBe("Live");
    expect(text(el.querySelector(".log-caption"))).toBe("Log of the latest run");
    expect(el.querySelector("button.node-link")).toBeNull();
    expect(text(el.querySelector(".node-link.is-static"))).toBe("Read (#1)");
    expect(button(el, "Open settings")).toBeUndefined();
  });
});
