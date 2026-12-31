/// <reference types="node" />
// Run saves the open settings drawer before POST /flow/run/; a refused save must not start it.

import { readFileSync } from "node:fs";
import { setActivePinia, createPinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const mocks = vi.hoisted(() => ({
  calls: [] as string[],
  post: vi.fn(),
  get: vi.fn(),
  notify: vi.fn(),
  push: vi.fn(async (): Promise<unknown> => undefined),
  tutorial: vi.fn(),
  getFlowSettings: vi.fn(),
  revealConflicts: vi.fn(),
  externalTablesStale: vi.fn(),
  results: {
    diagnosticNode: {} as Record<number, number>,
    runClock: {} as Record<number, number>,
    settingsChanged: {} as Record<number, boolean>,
    markRunStarted: vi.fn((flowId: number) => {
      delete mocks.results.settingsChanged[flowId];
    }),
    clearRunStarted: vi.fn(),
    rekeyPendingRun: vi.fn(),
    forgetReports: vi.fn(),
    forgetFetch: vi.fn(),
    revealFailure: vi.fn((flowId: number, nodeId: number) => {
      mocks.results.diagnosticNode[flowId] = nodeId;
    }),
  },
  nodeState: {
    flow_id: 1,
    nodeId: -1,
    vueFlowInstance: null as unknown as import("@vue-flow/core").VueFlowStore,
    resetNodeResult: vi.fn(),
    showLogViewer: vi.fn(),
    insertRunResult: vi.fn(),
  },
}));

vi.mock("vue", async (importOriginal) => ({
  ...(await importOriginal<typeof import("vue")>()),
  onUnmounted: vi.fn(),
}));
vi.mock("axios", () => ({ default: { post: mocks.post, get: mocks.get } }));
vi.mock("element-plus", () => ({ ElNotification: mocks.notify, ElMessage: { error: vi.fn() } }));
vi.mock("@element-plus/icons-vue", () => ({ Promotion: {}, DataLine: {} }));
vi.mock("../api", () => ({ FlowApi: { getFlowSettings: mocks.getFlowSettings } }));
vi.mock("../api/flow.api", () => ({ FlowApi: { getFlowSettings: mocks.getFlowSettings } }));
vi.mock("../services/auth.service", () => ({ default: { getToken: vi.fn() } }));
vi.mock("../services/flowEventsClient", () => ({
  FlowEventsHttpError: class extends Error {},
  streamFlowEvents: vi.fn(),
}));
vi.mock("../stores/column-store", () => ({ useNodeStore: () => mocks.nodeState }));
vi.mock("../stores/node-store", () => ({ useNodeStore: () => mocks.nodeState }));
vi.mock("../stores/results-store", () => ({ useResultsStore: () => mocks.results }));
vi.mock("../router", () => ({ default: { push: mocks.push } }));
vi.mock("../stores/merge-conflicts-store", () => ({
  useMergeConflictsStore: () => ({ reveal: mocks.revealConflicts }),
}));
vi.mock("../stores/tutorial-store", () => ({
  useTutorialStore: () => ({ notify: mocks.tutorial }),
}));
vi.mock("../stores/catalog-store", () => ({
  useCatalogStore: () => ({ markExternalTablesStale: mocks.externalTablesStale }),
}));

import { compile, onUnmounted, ref, type VNode } from "vue";
import { useEditorStore } from "../stores/editor-store";
import { useFlowSyncStore } from "../stores/flow-sync-store";
import { useDrawerStore } from "../stores/drawer-store";
import { useItemStore } from "../components/common/DraggableItem/stateStore";
import { useFlowStore } from "../stores/flow-store";
import { useFlowExecution, resetFlowExecutionState, runToast } from "./useFlowExecution";
import type { NodeResult, RunInformation } from "../types";
import { useNodeSettings } from "./useNodeSettings";
import { noteAtOpen } from "../components/layout/Header/catalogNote";

const openDrawerWithSave = (save: () => Promise<unknown>) => {
  const editor = useEditorStore();
  editor.isDrawerOpen = true;
  mocks.nodeState.nodeId = 3;
  editor.setCloseFunction(save);
  return editor;
};

// Exercise the actual header orchestration without mounting its unrelated dialogs.
const createHeaderSettingsLoader = (
  button: ReturnType<typeof useFlowExecution>,
  flowState = { setParameters: vi.fn(), pendingRunStateCounter: 0 },
): (() => Promise<void>) => {
  const source = readFileSync(
    new URL("../components/layout/Header/HeaderButtons.vue", import.meta.url),
    "utf8",
  );
  const body = source
    .slice(source.indexOf("const loadFlowSettings ="), source.indexOf("const pushFlowSettings ="))
    .replace(": Promise<void>", "");
  return new Function(
    "nodeStore",
    "editorStore",
    "flowStore",
    "flowSettings",
    "runButton",
    "getFlowSettings",
    "getRunStatus",
    "noteAtOpen",
    "ElMessage",
    "descriptions",
    `let settingsLoad = null; ${body}; return loadFlowSettings;`,
  )(
    mocks.nodeState,
    useEditorStore(),
    flowState,
    ref(null),
    ref(button),
    mocks.getFlowSettings,
    mocks.get,
    noteAtOpen,
    { info: vi.fn() },
    { startRead: vi.fn(), note: vi.fn() },
  );
};

const loadHeaderSettings = (...args: Parameters<typeof createHeaderSettingsLoader>) =>
  createHeaderSettingsLoader(...args)();

const CANCEL_TITLES = ["Run cancelled", "Preview cancelled"];
const cancelToasts = () =>
  mocks.notify.mock.calls.filter(([notice]) => CANCEL_TITLES.includes(notice.title));
// A full run's terminal path ran: the tutorial hears of it once per finished, uncancelled run.
const runsFinished = () =>
  mocks.tutorial.mock.calls.filter(([event]) => event.type === "flow-run-completed");

const rekey = (from: number, to: number) =>
  useFlowSyncStore().handleEvent(from, {
    kind: "rekeyed",
    flow_id: from,
    revision: null,
    new_flow_id: to,
  });

describe("useFlowExecution.runFlow", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mocks.get.mockReset();
    vi.useFakeTimers();
    setActivePinia(createPinia());
    mocks.calls.length = 0;
    mocks.results.diagnosticNode = {};
    mocks.results.runClock = {};
    mocks.nodeState.flow_id = 1;
    mocks.nodeState.nodeId = -1;
    mocks.nodeState.vueFlowInstance = {
      nodesDraggable: ref(true),
      nodesConnectable: ref(true),
      elementsSelectable: ref(true),
    } as import("@vue-flow/core").VueFlowStore;
    mocks.getFlowSettings.mockImplementation(async () => {
      mocks.calls.push("settings");
      return { name: "flow", execution_mode: "Development", execution_location: "remote" };
    });
    mocks.post.mockImplementation(async (url: string) => {
      mocks.calls.push(url);
      return { status: 200 };
    });
    vi.stubGlobal("sessionStorage", { getItem: () => null, setItem: vi.fn() });
    vi.stubGlobal("document", {
      createElement: () => ({ textContent: "", innerHTML: "" }),
    });
  });

  afterEach(() => {
    resetFlowExecutionState();
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("points a run refused for merge conflicts at the conflict bar", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    mocks.post.mockRejectedValueOnce({
      response: {
        status: 409,
        data: {
          detail: {
            kind: "unresolved_conflicts",
            code: "UNRESOLVED_CONFLICTS",
            count: 1,
            message: "Settle the 1 merge conflict in this flow first.",
          },
        },
      },
    });
    await useFlowExecution(1).runFlow();

    expect(mocks.notify).toHaveBeenLastCalledWith(
      expect.objectContaining({
        title: "Flow not started",
        message:
          "Settle the 1 merge conflict in this flow first. Pick a side for each in the merge conflicts bar above the canvas.",
      }),
    );
    expect(mocks.revealConflicts).toHaveBeenCalledWith(1);
    expect(useEditorStore().isRunning).toBe(false);
  });

  it.each([true, false])(
    "recovers paused observation when Cancel rejects an already finished run (persistent=%s)",
    async (persistPolling) => {
      vi.spyOn(console, "error").mockImplementation(() => undefined);
      const onComplete = vi.fn();
      const execution = useFlowExecution(
        1,
        { interval: 2000, enabled: true, maxAttempts: 1 },
        { persistPolling },
      );
      await execution.triggerNodeFetch(3, { focusResultPanels: false, onComplete });
      mocks.get.mockRejectedValueOnce(new Error("status unavailable"));
      await vi.advanceTimersByTimeAsync(2000);
      expect(vi.getTimerCount()).toBe(0);
      expect(onComplete).not.toHaveBeenCalled();

      mocks.post.mockRejectedValueOnce({ response: { status: 422 } });
      mocks.get.mockResolvedValue({
        status: 200,
        data: { flow_id: 1, success: true, node_step_result: [] },
      });
      mocks.notify.mockClear();
      await execution.cancelFlow();

      expect(onComplete).toHaveBeenCalledOnce();
      expect(useEditorStore().isRunning).toBe(false);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(true);
      expect(mocks.notify.mock.calls.map(([notice]) => notice.title)).toEqual(["Data ready"]);
      expect(vi.getTimerCount()).toBe(0);
    },
  );

  it.each(["flow", "node"])(
    "adopts server-confirmed cancellation into an existing %s owner",
    async (kind) => {
      const onComplete = vi.fn();
      const execution = useFlowExecution(1, undefined, { persistPolling: true });
      if (kind === "flow") await execution.runFlow();
      else await execution.triggerNodeFetch(3, { onComplete });
      mocks.getFlowSettings.mockResolvedValue({
        name: "flow",
        is_running: true,
        is_canceled: true,
      });
      await loadHeaderSettings(execution);
      mocks.tutorial.mockClear();
      mocks.get.mockResolvedValue({
        status: 200,
        data: { flow_id: 1, success: false, node_step_result: [] },
      });
      await vi.advanceTimersByTimeAsync(2000);

      expect(mocks.notify).toHaveBeenLastCalledWith(
        expect.objectContaining({ title: kind === "flow" ? "Run cancelled" : "Preview cancelled" }),
      );
      expect(useEditorStore().showFlowResult).toBe(false);
      expect(useEditorStore().isShowingLogViewer).toBe(false);
      expect(mocks.tutorial).not.toHaveBeenCalled();
      if (kind === "node") expect(onComplete).toHaveBeenCalledOnce();
      expect(vi.getTimerCount()).toBe(0);
    },
  );

  it.each([true, false])(
    "adopts uncancelled replacement metadata while the previous owner is paused (success=%s)",
    async (success) => {
      vi.spyOn(console, "error").mockImplementation(() => undefined);
      const owner = useFlowExecution(
        1,
        { interval: 2000, enabled: true, maxAttempts: 1 },
        { persistPolling: true },
      );
      await owner.runFlow();
      useEditorStore().isCanceled = true;
      owner.startStatusPolling(1, false);
      mocks.get.mockRejectedValueOnce(new Error("status unavailable"));
      await vi.advanceTimersByTimeAsync(2000);
      expect(vi.getTimerCount()).toBe(0);

      mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
      await loadHeaderSettings(owner);
      mocks.notify.mockClear();
      mocks.tutorial.mockClear();
      mocks.externalTablesStale.mockClear();
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success } });
      await vi.advanceTimersByTimeAsync(2000);

      // The dock this run opened shows a success; a failure always toasts.
      expect(mocks.notify.mock.calls.map(([notice]) => notice.title)).toEqual(
        success ? [] : ["Flow failed"],
      );
      expect(runsFinished()).toHaveLength(1);
      expect(mocks.externalTablesStale).toHaveBeenCalledOnce();
      expect(useEditorStore().isRunning).toBe(false);
      expect(vi.getTimerCount()).toBe(0);
    },
  );

  it("ends the run and reports it even when marking the outside tables stale fails", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const owner = useFlowExecution(
      1,
      { interval: 2000, enabled: true, maxAttempts: 1 },
      { persistPolling: true },
    );
    await owner.runFlow();
    mocks.notify.mockClear();
    mocks.externalTablesStale.mockImplementationOnce(() => {
      throw new Error("store fault");
    });
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
    await vi.advanceTimersByTimeAsync(2000);

    expect(mocks.externalTablesStale).toHaveBeenCalledOnce();
    expect(useEditorStore().isRunning).toBe(false);
    expect(runsFinished()).toEqual([[{ type: "flow-run-completed", success: true }]]);
    expect(useEditorStore().showFlowResult).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each(["start", "cancel"])(
    "ignores a settings reply overtaken by a local %s",
    async (change) => {
      const owner = useFlowExecution(1, undefined, { persistPolling: true });
      if (change === "cancel") await owner.runFlow();
      let reply!: (settings: unknown) => void;
      mocks.getFlowSettings.mockImplementationOnce(
        () => new Promise((resolve) => (reply = resolve)),
      );
      const load = loadHeaderSettings(owner);
      mocks.get.mockResolvedValue({ status: 202, data: { flow_id: 1 } });
      if (change === "start") await owner.runFlow();
      else await owner.cancelFlow();
      mocks.getFlowSettings.mockResolvedValue({
        is_running: true,
        is_canceled: change === "cancel",
      });
      reply({ is_running: change === "cancel", is_canceled: false });
      await load;

      expect(useEditorStore().isRunning).toBe(true);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
      expect(useEditorStore().isCanceled).toBe(change === "cancel");
      if (change === "cancel") {
        mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
        await vi.advanceTimersByTimeAsync(2000);
        expect(mocks.notify).toHaveBeenLastCalledWith(
          expect.objectContaining({ title: "Run cancelled" }),
        );
      }
    },
  );

  it("re-reads settings when a run-state event overtakes the in-flight load", async () => {
    const owner = useFlowExecution(1, undefined, { persistPolling: true });
    await owner.runFlow();
    useEditorStore().isCanceled = true;
    owner.startStatusPolling(1, false);
    const flowState = { setParameters: vi.fn(), pendingRunStateCounter: 0 };
    let reply!: (settings: unknown) => void;
    mocks.getFlowSettings
      .mockClear()
      .mockImplementationOnce(() => new Promise((resolve) => (reply = resolve)));
    const load = loadHeaderSettings(owner, flowState);
    flowState.pendingRunStateCounter += 1;
    mocks.getFlowSettings.mockResolvedValueOnce({ is_running: true, is_canceled: false });
    reply({ is_running: true, is_canceled: true });
    await load;

    expect(mocks.getFlowSettings).toHaveBeenCalledTimes(2);
    expect(useEditorStore().isCanceled).toBe(false);
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(cancelToasts()).toHaveLength(0);
    expect(runsFinished()).toEqual([[{ type: "flow-run-completed", success: true }]]);
  });

  it("ignores settings from a retired owner even when the new run has the same UI flags", async () => {
    const owner = useFlowExecution(1, undefined, { persistPolling: true });
    await owner.runFlow();
    let reply!: (settings: unknown) => void;
    mocks.getFlowSettings.mockImplementationOnce(() => new Promise((resolve) => (reply = resolve)));
    const load = loadHeaderSettings(owner);
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await vi.advanceTimersByTimeAsync(2000);
    await owner.runFlow();
    mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
    reply({ is_running: true, is_canceled: true });
    await load;

    expect(useEditorStore().isRunning).toBe(true);
    expect(useEditorStore().isCanceled).toBe(false);
    expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
  });

  it("refreshes an overtaken settings load before adopting a lost start acknowledgement", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const owner = useFlowExecution(1, undefined, { persistPolling: true });
    const complete = vi.fn();
    let reply!: (settings: unknown) => void;
    let rejectStart!: (error: Error) => void;
    mocks.getFlowSettings.mockImplementationOnce(() => new Promise((resolve) => (reply = resolve)));
    const load = loadHeaderSettings(owner);
    mocks.post.mockImplementationOnce(() => new Promise((_, reject) => (rejectStart = reject)));
    const fetch = owner.triggerNodeFetch(3, { onComplete: complete }).then(
      () => null,
      (error) => error,
    );
    await Promise.resolve();
    mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
    reply({ is_running: true, is_canceled: false });
    await load;
    rejectStart(new Error("accepted start acknowledgement lost"));

    expect(await fetch).toBeNull();
    expect(useEditorStore().isRunning).toBe(true);
    expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(complete).toHaveBeenCalledOnce();
  });

  it("keeps the newest settings after switching A to B and back to A", async () => {
    const button = useFlowExecution(() => mocks.nodeState.flow_id, undefined, {
      persistPolling: true,
    });
    const load = createHeaderSettingsLoader(button);
    const reads: Array<{ id: number; resolve: (settings: unknown) => void }> = [];
    mocks.getFlowSettings.mockImplementation(
      (id) => new Promise((resolve) => reads.push({ id, resolve })),
    );
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1 } });
    const firstA = load();
    mocks.nodeState.flow_id = 2;
    const b = load();
    mocks.nodeState.flow_id = 1;
    const newestA = load();
    const duplicateA = load();
    expect(reads.map(({ id }) => id)).toEqual([1, 2, 1]);

    reads[2].resolve({ is_running: false, is_canceled: false });
    await Promise.all([newestA, duplicateA]);
    reads[0].resolve({ is_running: true, is_canceled: true });
    await firstA;
    reads[1].resolve({ is_running: false, is_canceled: false });
    await b;

    expect(useEditorStore().isRunning).toBe(false);
    expect(useEditorStore().isCanceled).toBe(false);
    expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    expect(mocks.getFlowSettings).toHaveBeenCalledTimes(3);
  });

  it("reports an already running flow for keyboard Run without starting again", async () => {
    useEditorStore().isRunning = true;
    await useFlowExecution(1).runFlow();
    expect(mocks.post).not.toHaveBeenCalled();
    expect(mocks.notify).toHaveBeenCalledWith(
      expect.objectContaining({ message: "Flow is already running" }),
    );
  });

  it.each(["run", "fetch"])(
    "unfreezes the selected idle canvas while a background %s POST fails",
    async (kind) => {
      vi.spyOn(console, "error").mockImplementation(() => undefined);
      let reject!: (error: Error) => void;
      mocks.post.mockImplementationOnce(() => new Promise((_, fail) => (reject = fail)));
      const execution = useFlowExecution(() => mocks.nodeState.flow_id, undefined, {
        persistPolling: true,
      });
      const pending = kind === "run" ? execution.runFlow() : execution.triggerNodeFetch(3);
      await vi.advanceTimersByTimeAsync(0);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
      mocks.nodeState.flow_id = 2;
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 2, success: true } });
      await loadHeaderSettings(execution);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(true);
      reject(new Error("offline"));
      await pending;
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(true);
      mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
      await loadHeaderSettings(execution);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
    },
  );

  it("lets the shared poller owner finish when settings refresh just before its terminal poll", async () => {
    const visible = useFlowExecution(1, undefined, { persistPolling: true });
    const hidden = useFlowExecution(1, undefined, { persistPolling: true });
    await visible.runFlow();
    mocks.notify.mockClear();
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
    await loadHeaderSettings(hidden);
    await vi.advanceTimersByTimeAsync(4000);
    expect(runsFinished()).toHaveLength(1);
    expect(mocks.notify).not.toHaveBeenCalled();
    expect(useEditorStore().showFlowResult).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("awaits the open drawer's save before starting the run", async () => {
    const editor = openDrawerWithSave(async () => {
      await Promise.resolve();
      mocks.calls.push("save");
      return true;
    });

    await useFlowExecution(1).runFlow();

    expect(mocks.calls).toEqual(["save", "settings", "/flow/run/"]);
    expect(editor.isRunning).toBe(true);
    expect(editor.isDrawerOpen).toBe(true);
  });

  it("does not start the run when the drawer's save is refused", async () => {
    const editor = openDrawerWithSave(async () => false);

    await useFlowExecution(1).runFlow();

    expect(mocks.post).not.toHaveBeenCalled();
    expect(mocks.getFlowSettings).not.toHaveBeenCalled();
    expect(editor.isRunning).toBe(false);
    expect(mocks.notify).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Flow not started", type: "error" }),
    );
  });

  it("does not start the run when the drawer's save throws", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    openDrawerWithSave(async () => {
      throw new Error("422 Flow is running");
    });

    await useFlowExecution(1).runFlow();

    expect(mocks.post).not.toHaveBeenCalled();
    expect(mocks.notify).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Flow not started" }),
    );
  });

  it("starts the run when the open drawer's node never loaded (nothing to save)", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const { pushNodeData } = useNodeSettings({ nodeRef: ref(null) });
    const editor = openDrawerWithSave(pushNodeData);

    await useFlowExecution(1).runFlow();

    expect(mocks.calls).toEqual(["settings", "/flow/run/"]);
    expect(editor.isRunning).toBe(true);
    expect(mocks.notify).not.toHaveBeenCalledWith(
      expect.objectContaining({ title: "Flow not started" }),
    );
  });

  it("starts one run when Run is clicked twice during the pre-run save", async () => {
    const save = vi.fn(async () => {
      await Promise.resolve();
      mocks.calls.push("save");
      return true;
    });
    openDrawerWithSave(save);
    const execution = useFlowExecution(1);

    await Promise.all([execution.runFlow(), execution.runFlow()]);

    expect(save).toHaveBeenCalledOnce();
    expect(mocks.calls).toEqual(["save", "settings", "/flow/run/"]);
  });

  it("saves the open drawer before running a single node, and refuses like Run", async () => {
    openDrawerWithSave(async () => false);

    await useFlowExecution(1).triggerNodeFetch(3);

    expect(mocks.post).not.toHaveBeenCalled();
    expect(mocks.notify).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Node not run", type: "error" }),
    );
  });

  it("starts the run clock before the POST and shows no start notification", async () => {
    mocks.results.markRunStarted.mockImplementationOnce(() => mocks.calls.push("clock"));

    await expect(useFlowExecution(1).runFlow()).resolves.toBe(true);

    expect(mocks.calls).toEqual(["settings", "clock", "/flow/run/"]);
    expect(mocks.results.markRunStarted).toHaveBeenCalledWith(1, "Development");
    expect(mocks.results.clearRunStarted).not.toHaveBeenCalled();
    expect(mocks.notify).not.toHaveBeenCalled();
  });

  it.each([
    ["refused", { response: { status: 500, data: { detail: "Flow is invalid" } } }],
    ["stale", { response: { status: 404, data: {} } }],
  ])("stops the run clock when core %s the start", async (_case, error) => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    mocks.post.mockRejectedValueOnce(error);

    await expect(useFlowExecution(1).runFlow()).resolves.toBe(false);

    expect(mocks.results.markRunStarted).toHaveBeenCalledWith(1, "Development");
    expect(mocks.results.clearRunStarted).toHaveBeenCalledWith(1);
    expect(mocks.notify).toHaveBeenCalledWith(expect.objectContaining({ type: "error" }));
  });

  it.each([
    ["answers 404", () => mocks.get.mockResolvedValue({ status: 404, data: {} })],
    ["fails with 404", () => mocks.get.mockRejectedValue({ response: { status: 404 } })],
  ])("keeps the run's report when the status of a node fetch %s", async (_case, answer) => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    answer();

    await useFlowExecution(1).triggerNodeFetch(3);
    await vi.advanceTimersByTimeAsync(2000);

    expect(mocks.results.forgetFetch).toHaveBeenCalledWith(1);
    expect(mocks.results.forgetReports).not.toHaveBeenCalled();

    await useFlowExecution(1).runFlow();
    await vi.advanceTimersByTimeAsync(2000);

    expect(mocks.results.forgetReports).toHaveBeenCalledWith(1);
  });

  it("skips the flush when no settings drawer is open", async () => {
    const save = vi.fn(async () => false);
    const editor = useEditorStore();
    editor.setCloseFunction(save);

    await useFlowExecution(1).runFlow();

    expect(save).not.toHaveBeenCalled();
    expect(mocks.calls).toEqual(["settings", "/flow/run/"]);
  });

  it("does not update another selected flow after its run button unmounts", async () => {
    const props = { flowId: 1 };
    const editor = useEditorStore();
    const execution = useFlowExecution(() => props.flowId, undefined, { persistPolling: true });
    mocks.get.mockResolvedValue({
      status: 200,
      data: { flow_id: 1, success: true, node_step_result: [] },
    });

    await execution.runFlow();
    vi.mocked(onUnmounted).mock.calls.forEach(([cleanup]) => cleanup());
    mocks.nodeState.flow_id = 2;
    editor.isRunning = true;
    mocks.notify.mockClear();
    await vi.advanceTimersByTimeAsync(2000);

    expect(editor.isRunning).toBe(true);
    expect(mocks.nodeState.insertRunResult).not.toHaveBeenCalled();
    expect(editor.showFlowResult).toBe(false);
    expect(editor.isShowingLogViewer).toBe(false);
    expect(mocks.notify).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("keeps running until cancellation returns the terminal node results", async () => {
    const running = { flow_id: 1, node_step_result: [{ node_id: 3, is_running: true }] };
    const cancelled = {
      flow_id: 1,
      success: false,
      node_step_result: [{ node_id: 3, is_running: false, success: null }],
    };
    mocks.get
      .mockResolvedValueOnce({ status: 202, data: running })
      .mockResolvedValueOnce({ status: 200, data: cancelled });
    const editor = useEditorStore();
    editor.isRunning = true;
    const execution = useFlowExecution(1);

    await execution.cancelFlow();

    expect(mocks.post).toHaveBeenCalledWith("/flow/cancel/", null, {
      params: { flow_id: 1 },
      headers: { accept: "application/json" },
    });
    expect(editor.isRunning).toBe(true);
    expect(execution.isPollingActive()).toBe(true);
    expect(editor.isCanceled).toBe(true);
    expect(execution.isCancelling.value).toBe(false);
    expect(mocks.nodeState.insertRunResult).toHaveBeenCalledWith(running);

    await vi.advanceTimersByTimeAsync(2000);

    expect(mocks.nodeState.insertRunResult).toHaveBeenLastCalledWith(cancelled);
    expect(editor.isRunning).toBe(false);
    expect(execution.isCancelling.value).toBe(false);
    expect(execution.isPollingActive()).toBe(false);
    expect(mocks.notify).not.toHaveBeenCalledWith(expect.objectContaining({ title: "Error" }));
    expect(mocks.tutorial).not.toHaveBeenCalledWith(
      expect.objectContaining({ type: "flow-run-completed" }),
    );
  });

  it.each([200, 202])("keeps panel focus when cancellation first returns %s", async (status) => {
    const editor = useEditorStore();
    const onComplete = vi.fn();
    const panel = useFlowExecution(1, undefined, {
      persistPolling: true,
      pollingKey: "table_flow_1",
    });
    const header = useFlowExecution(1, undefined, { persistPolling: true });
    const terminal = { flow_id: 1, success: false, node_step_result: [] };
    mocks.get
      .mockResolvedValueOnce({ status, data: terminal })
      .mockResolvedValue({ status: 200, data: terminal });

    try {
      await panel.triggerNodeFetch(3, { focusResultPanels: false, onComplete });
      await header.cancelFlow();

      expect(editor.isRunning).toBe(status === 202);
      expect(editor.showFlowResult).toBe(false);
      expect(editor.isShowingLogViewer).toBe(false);
      expect(onComplete).toHaveBeenCalledTimes(status === 200 ? 1 : 0);
      await vi.advanceTimersByTimeAsync(2000);

      expect(editor.isRunning).toBe(false);
      expect(editor.showFlowResult).toBe(false);
      expect(editor.isShowingLogViewer).toBe(false);
      expect(onComplete).toHaveBeenCalledOnce();
      expect(vi.getTimerCount()).toBe(0);
      const reports = mocks.notify.mock.calls.filter(([notice]) => notice.title !== "Cancelling…");
      expect(reports).toHaveLength(1);
      expect(reports[0][0].title).toBe("Preview cancelled");
      expect(mocks.tutorial).not.toHaveBeenCalledWith(
        expect.objectContaining({ type: "flow-run-completed" }),
      );
    } finally {
      panel.stopPolling("node_3");
      header.stopPolling();
    }
  });

  it.each(["acknowledged", "failed"])(
    "keeps B's pending cancel owned when A's POST is %s",
    async (outcome) => {
      vi.spyOn(console, "error").mockImplementation(() => undefined);
      const currentId = ref(1);
      const execution = useFlowExecution(currentId, undefined, { persistPolling: true });
      let finishA!: () => void;
      let finishB!: () => void;
      mocks.post
        .mockImplementationOnce(
          () =>
            new Promise((resolve, reject) => {
              finishA = () =>
                outcome === "failed" ? reject(new Error("offline")) : resolve({ status: 200 });
            }),
        )
        .mockImplementationOnce(
          () => new Promise((resolve) => (finishB = () => resolve({ status: 200 }))),
        );
      mocks.get.mockResolvedValue({ status: 202, data: { flow_id: 1 } });
      const first = execution.cancelFlow();
      currentId.value = mocks.nodeState.flow_id = 2;
      const second = execution.cancelFlow();
      finishA();
      await first;
      expect(execution.isCancelling.value).toBe(true);
      await execution.cancelFlow();
      expect(mocks.post).toHaveBeenCalledTimes(2);
      finishB();
      await second;
      expect(execution.isCancelling.value).toBe(false);
    },
  );

  it("keeps Stop visible during cancellation and disables it only for the POST", () => {
    vi.spyOn(console, "warn").mockImplementation(() => undefined);
    const source = readFileSync(
      new URL("../components/layout/Header/run.vue", import.meta.url),
      "utf8",
    );
    const template = source.split("<template>")[1].split("</template>")[0];
    const render = compile(template) as unknown as (context: object, cache: unknown[]) => VNode;
    const stopButton = (pending: boolean, stopReady: boolean): VNode =>
      (
        render(
          {
            nodeStore: { isRunning: true },
            isCancelling: true,
            cancelPending: pending,
            stopReady,
            runFlow: vi.fn(),
            cancelFlow: vi.fn(),
          },
          [],
        ).children as VNode[]
      )[0];
    for (const pending of [false, true]) {
      const stop = stopButton(pending, true);
      expect(stop.type).toBe("button");
      expect(stop.props?.class).toContain("run-btn--stop");
      expect(stop.props?.disabled).toBe(pending);
    }
    expect(stopButton(false, false).props?.disabled).toBe(true);
  });

  it("does not send another cancel request while one is pending", async () => {
    let finishRequest!: () => void;
    mocks.post.mockImplementationOnce(
      () => new Promise((resolve) => (finishRequest = () => resolve({ status: 200 }))),
    );
    mocks.get.mockResolvedValue({
      status: 200,
      data: { flow_id: 1, success: false, node_step_result: [] },
    });
    const execution = useFlowExecution(1);

    const first = execution.cancelFlow();
    const second = execution.cancelFlow();
    expect(mocks.post).toHaveBeenCalledTimes(1);
    expect(execution.isCancelling.value).toBe(true);

    finishRequest();
    await Promise.all([first, second]);
    expect(execution.isCancelling.value).toBe(false);
  });

  it("keeps the run active if the cancellation request fails", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    mocks.post.mockRejectedValueOnce(new Error("server unavailable"));
    const editor = useEditorStore();
    editor.isRunning = true;
    const execution = useFlowExecution(1);

    await execution.cancelFlow();

    expect(editor.isRunning).toBe(true);
    expect(execution.isCancelling.value).toBe(false);
    expect(mocks.get).not.toHaveBeenCalled();
    expect(mocks.notify).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Couldn't cancel", type: "error" }),
    );
  });

  it("keeps polling the cancelled flow when switching before acknowledgement", async () => {
    const currentId = ref(1);
    const editor = useEditorStore();
    editor.isRunning = true;
    const execution = useFlowExecution(() => currentId.value, undefined, { persistPolling: true });
    let acknowledge!: () => void;
    mocks.post.mockImplementationOnce(
      () => new Promise((resolve) => (acknowledge = () => resolve({ status: 200 }))),
    );
    const oldRunning = { flow_id: 1, node_step_result: [] };
    mocks.get
      .mockResolvedValueOnce({ status: 202, data: oldRunning })
      .mockResolvedValueOnce({ status: 200, data: { flow_id: 1, success: false } });

    const cancellation = execution.cancelFlow();
    currentId.value = 2;
    mocks.nodeState.flow_id = 2;
    editor.isCanceled = false;
    editor.isRunning = true; // Flow 2 is also running.
    acknowledge();
    await cancellation;
    mocks.nodeState.insertRunResult.mockClear();
    mocks.notify.mockClear();

    await vi.advanceTimersByTimeAsync(2000);

    expect(mocks.get).toHaveBeenNthCalledWith(2, "/flow/run_status/", {
      params: { flow_id: 1 },
      headers: { accept: "application/json" },
    });
    expect(mocks.nodeState.insertRunResult).not.toHaveBeenCalled();
    expect(mocks.notify).not.toHaveBeenCalled();
    expect(editor.isRunning).toBe(true);
    expect(editor.isCanceled).toBe(false);
    const requests = mocks.get.mock.calls.length;
    await vi.advanceTimersByTimeAsync(4000);
    expect(mocks.get).toHaveBeenCalledTimes(requests); // In particular, no further request for flow 1.
    expect(vi.getTimerCount()).toBe(0);
  });

  it("completes a background node fetch without changing the selected flow UI", async () => {
    const currentId = ref(11);
    mocks.nodeState.flow_id = 11;
    const editor = useEditorStore();
    const onComplete = vi.fn();
    const execution = useFlowExecution(currentId, undefined, { persistPolling: true });
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 11, success: true } });

    await execution.triggerNodeFetch(3, { focusResultPanels: false, onComplete });
    currentId.value = 12;
    mocks.nodeState.flow_id = 12;
    editor.isRunning = true;
    mocks.notify.mockClear();
    expect(onComplete).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(4000);

    expect(onComplete).toHaveBeenCalledOnce();
    expect(mocks.nodeState.insertRunResult).not.toHaveBeenCalled();
    expect(mocks.notify).not.toHaveBeenCalled();
    expect(editor.isRunning).toBe(true);
    expect(editor.showFlowResult).toBe(false);
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each(["flow", "node"])(
    "pauses %s observation after five consecutive failures and resumes its owner on Cancel",
    async (kind) => {
      vi.spyOn(console, "error").mockImplementation(() => undefined);
      const execution = useFlowExecution(1, undefined, { persistPolling: true });
      const complete = vi.fn();
      if (kind === "flow") await execution.runFlow();
      else await execution.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
      mocks.notify.mockClear();
      mocks.get.mockRejectedValue(new Error("offline"));
      await vi.advanceTimersByTimeAsync(8000);
      mocks.get.mockResolvedValueOnce({ status: 202, data: { flow_id: 1 } });
      await vi.advanceTimersByTimeAsync(2000);
      await vi.advanceTimersByTimeAsync(8000);
      expect(vi.getTimerCount()).toBe(1); // The healthy 202 reset the failure count.
      await vi.advanceTimersByTimeAsync(2000);
      expect(vi.getTimerCount()).toBe(0);
      expect(useEditorStore().isRunning).toBe(true);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
      expect(complete).not.toHaveBeenCalled();
      expect(execution.isPollingActive(kind === "node" ? "node_3" : "")).toBe(true);
      expect(mocks.notify).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({
          title: "Lost contact with the run",
          type: "error",
        }),
      );
      expect(useEditorStore().statusUnavailable).toBe(true);
      // Only a lost flow run puts the flow report in doubt.
      expect(useEditorStore().runStatusLost).toBe(kind === "flow");
      const failedCalls = mocks.get.mock.calls.length;
      await vi.advanceTimersByTimeAsync(6000);
      expect(mocks.get).toHaveBeenCalledTimes(failedCalls);
      mocks.get.mockResolvedValue({ status: 202, data: { flow_id: 1 } });
      if (kind === "flow") {
        expect(execution.checkStatusPolling()).toBe(true);
        await vi.advanceTimersByTimeAsync(0);
        expect(useEditorStore().statusUnavailable).toBe(false);
      } else await execution.cancelFlow();
      expect(vi.getTimerCount()).toBe(1);
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
      await vi.advanceTimersByTimeAsync(2000);
      expect(vi.getTimerCount()).toBe(0);
      expect(useEditorStore().isRunning).toBe(false);
      expect(complete).toHaveBeenCalledTimes(kind === "node" ? 1 : 0);
    },
  );

  it("resumes a paused local node owner when Cancel comes from another component", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const panel = useFlowExecution(1);
    const header = useFlowExecution(1, undefined, { persistPolling: true });
    const complete = vi.fn();
    await panel.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
    mocks.get.mockRejectedValue(new Error("offline"));
    await vi.advanceTimersByTimeAsync(10000);
    expect(panel.isPollingActive("node_3")).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
    mocks.get.mockResolvedValue({ status: 202, data: { flow_id: 1 } });
    await header.cancelFlow();
    expect(vi.getTimerCount()).toBe(1);
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(complete).toHaveBeenCalledOnce();
    expect(panel.isPollingActive("node_3")).toBe(false);
    expect(vi.getTimerCount()).toBe(0);
    expect(useEditorStore().showFlowResult).toBe(false);
  });

  it("keeps the preview waiting for its owner without extra timers while status is paused", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const execution = useFlowExecution(1, undefined, {
      persistPolling: true,
      pollingKey: "table_flow_1",
    });
    const source = readFileSync(
      new URL("../features/designer/dataPreview.vue", import.meta.url),
      "utf8",
    );
    const body = source.slice(
      source.indexOf("async function handleFetchData()"),
      source.indexOf("function removeData()"),
    );
    const fetching = ref(false);
    const download = vi.fn();
    const fetch = new Function(
      "currentNodeId",
      "isFetching",
      "isPollingActive",
      "triggerNodeFetch",
      "downloadData",
      "props",
      `${body}; return handleFetchData;`,
    )(ref(3), fetching, execution.isPollingActive, execution.triggerNodeFetch, download, {
      nodeId: 3,
    });
    await fetch();
    mocks.get.mockRejectedValue(new Error("offline"));
    await vi.advanceTimersByTimeAsync(10250);
    expect(execution.isPollingActive("node_3")).toBe(true);
    expect(vi.getTimerCount()).toBe(0); // Neither a status timer nor a second preview timer.
    expect(fetching.value).toBe(true);
    expect(download).not.toHaveBeenCalled();
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await execution.cancelFlow();
    await vi.advanceTimersByTimeAsync(250);
    expect(execution.isPollingActive("node_3")).toBe(false);
    expect(download).toHaveBeenCalledExactlyOnceWith(3);
    expect(fetching.value).toBe(false);
    vi.clearAllTimers();
  });

  it("restores cancellation metadata without panel focus or a tutorial", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    const start = vi.spyOn(execution, "startStatusPolling");
    mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: true });
    await loadHeaderSettings(execution);
    expect(start).toHaveBeenCalledWith(1, false);
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(useEditorStore().showFlowResult).toBe(false);
    expect(mocks.tutorial).not.toHaveBeenCalled();
    expect(mocks.notify).not.toHaveBeenCalledWith(expect.objectContaining({ title: "Error" }));
  });

  it("restores a running node fetch through its existing owner, not a flow tutorial poller", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    const complete = vi.fn();
    await execution.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
    mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
    await loadHeaderSettings(execution);
    expect(vi.getTimerCount()).toBe(1);
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(complete).toHaveBeenCalledOnce();
    expect(mocks.tutorial).not.toHaveBeenCalled();
    expect(useEditorStore().showFlowResult).toBe(false);
  });

  it.each(["flow", "node"])(
    "waits for the %s POST owner when settings refresh before acknowledgement",
    async (kind) => {
      const execution = useFlowExecution(1, undefined, { persistPolling: true });
      let acknowledge!: () => void;
      mocks.post.mockImplementationOnce(
        () => new Promise((resolve) => (acknowledge = () => resolve({ status: 200 }))),
      );
      const complete = vi.fn();
      const pending =
        kind === "flow"
          ? execution.runFlow()
          : execution.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
      await vi.advanceTimersByTimeAsync(0);
      mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
      await loadHeaderSettings(execution);
      expect(vi.getTimerCount()).toBe(0);
      acknowledge();
      await pending;
      expect(vi.getTimerCount()).toBe(1);
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
      await vi.advanceTimersByTimeAsync(2000);
      expect(complete).toHaveBeenCalledTimes(kind === "node" ? 1 : 0);
      expect(
        mocks.tutorial.mock.calls.filter(([event]) => event.type === "flow-run-completed"),
      ).toHaveLength(kind === "node" ? 0 : 1);
    },
  );

  it.each(["flow", "node"])(
    "refreezes the selected %s when acknowledgement follows an idle settings read",
    async (kind) => {
      const execution = useFlowExecution(1, undefined, { persistPolling: true });
      let acknowledge!: () => void;
      mocks.post.mockImplementationOnce(
        () => new Promise((resolve) => (acknowledge = () => resolve({ status: 200 }))),
      );
      const pending = kind === "flow" ? execution.runFlow() : execution.triggerNodeFetch(3);
      await vi.advanceTimersByTimeAsync(0);
      mocks.getFlowSettings.mockResolvedValue({ is_running: false, is_canceled: false });
      mocks.get.mockResolvedValue({ status: 202, data: { flow_id: 1 } });
      await loadHeaderSettings(execution);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(true);
      acknowledge();
      await pending;
      expect(useEditorStore().isRunning).toBe(true);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
      expect(mocks.nodeState.vueFlowInstance.nodesConnectable.value).toBe(false);
      expect(mocks.nodeState.vueFlowInstance.elementsSelectable.value).toBe(false);
      expect(vi.getTimerCount()).toBe(1);
    },
  );

  it.each(["flow", "node"])(
    "keeps a confirmed running %s observed when its pending POST rejects",
    async (kind) => {
      vi.spyOn(console, "error").mockImplementation(() => undefined);
      const owner = useFlowExecution(1, undefined, { persistPolling: true });
      const header = useFlowExecution(1, undefined, { persistPolling: true });
      const complete = vi.fn();
      let reject!: (error: Error) => void;
      mocks.post.mockImplementationOnce(() => new Promise((_, fail) => (reject = fail)));
      const pending =
        kind === "flow"
          ? owner.runFlow()
          : owner.triggerNodeFetch(3, {
              focusResultPanels: false,
              onComplete: complete,
            });
      await vi.advanceTimersByTimeAsync(0);
      mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
      await loadHeaderSettings(header);
      expect(useEditorStore().isRunning).toBe(true);
      reject(new Error("response lost"));
      await pending;
      expect(useEditorStore().isRunning).toBe(true);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(false);
      expect(vi.getTimerCount()).toBe(1);
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
      await vi.advanceTimersByTimeAsync(2000);
      expect(useEditorStore().isRunning).toBe(false);
      expect(mocks.nodeState.vueFlowInstance.nodesDraggable.value).toBe(true);
      expect(complete).toHaveBeenCalledTimes(kind === "node" ? 1 : 0);
      expect(vi.getTimerCount()).toBe(0);
    },
  );

  it("lets an idle settings refresh recover a paused owner's terminal path", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    mocks.get.mockRejectedValue(new Error("offline"));
    await vi.advanceTimersByTimeAsync(10000);
    expect(vi.getTimerCount()).toBe(0);
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
    mocks.notify.mockClear();
    mocks.tutorial.mockClear();
    await loadHeaderSettings(execution);
    await vi.advanceTimersByTimeAsync(0);
    expect(runsFinished()).toHaveLength(1);
    expect(useEditorStore().isRunning).toBe(false);
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each(["flow", "node"])(
    "does not revive a cancelled %s when its start acknowledgement arrives late",
    async (kind) => {
      const execution = useFlowExecution(1, undefined, { persistPolling: true });
      const complete = vi.fn();
      let acknowledge!: () => void;
      mocks.post.mockImplementationOnce(
        () => new Promise((resolve) => (acknowledge = () => resolve({ status: 200 }))),
      );
      const pending =
        kind === "flow"
          ? execution.runFlow()
          : execution.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
      await vi.advanceTimersByTimeAsync(0);
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
      await execution.cancelFlow();
      expect(useEditorStore().isRunning).toBe(false);
      expect(complete).toHaveBeenCalledTimes(kind === "node" ? 1 : 0);
      expect(vi.getTimerCount()).toBe(0);
      acknowledge();
      await pending;
      expect(useEditorStore().isRunning).toBe(false);
      await vi.advanceTimersByTimeAsync(2000);
      expect(complete).toHaveBeenCalledTimes(kind === "node" ? 1 : 0);
      expect(cancelToasts()).toHaveLength(1);
      expect(mocks.tutorial).not.toHaveBeenCalledWith(
        expect.objectContaining({ type: "flow-run-completed" }),
      );
    },
  );

  it.each(["flow", "node"])(
    "retires a cancelled pending %s before adopting another server run",
    async (kind) => {
      const execution = useFlowExecution(1, undefined, { persistPolling: true });
      const header = useFlowExecution(1, undefined, { persistPolling: true });
      const complete = vi.fn();
      let acknowledge!: () => void;
      mocks.post.mockImplementationOnce(
        () => new Promise((resolve) => (acknowledge = () => resolve({ status: 200 }))),
      );
      const pending =
        kind === "flow"
          ? execution.runFlow()
          : execution.triggerNodeFetch(3, { onComplete: complete });
      await vi.advanceTimersByTimeAsync(0);
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
      await header.cancelFlow();
      expect(complete).toHaveBeenCalledTimes(kind === "node" ? 1 : 0);
      expect(vi.getTimerCount()).toBe(0);
      mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
      await loadHeaderSettings(header);
      expect(vi.getTimerCount()).toBe(1);
      mocks.notify.mockClear();
      acknowledge();
      await pending;
      expect(useEditorStore().isRunning).toBe(true);
      expect(vi.getTimerCount()).toBe(1);
      expect(mocks.notify).not.toHaveBeenCalled();
      expect(complete).toHaveBeenCalledTimes(kind === "node" ? 1 : 0);
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
      await vi.advanceTimersByTimeAsync(2000);
      expect(useEditorStore().isRunning).toBe(false);
      expect(vi.getTimerCount()).toBe(0);
    },
  );

  it("settles the node owner when the cancel status wins before an older owner reply", async () => {
    const panel = useFlowExecution(1, undefined, {
      persistPolling: true,
      pollingKey: "table_flow_1",
    });
    const header = useFlowExecution(1, undefined, { persistPolling: true });
    const complete = vi.fn();
    await panel.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
    const replies: Array<(response: unknown) => void> = [];
    mocks.get.mockImplementation(() => new Promise((resolve) => replies.push(resolve)));
    await vi.advanceTimersByTimeAsync(2000);
    const cancelling = header.cancelFlow();
    await vi.advanceTimersByTimeAsync(0);
    expect(replies).toHaveLength(2);
    replies[1]({ status: 200, data: { flow_id: 1, success: false } });
    await cancelling;
    await vi.advanceTimersByTimeAsync(0);
    expect(complete).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
    expect(cancelToasts()).toEqual([[expect.objectContaining({ title: "Preview cancelled" })]]);
    await header.runFlow();
    mocks.notify.mockClear();
    mocks.nodeState.insertRunResult.mockClear();
    replies[0]({ status: 200, data: { flow_id: 1, success: false } });
    await vi.advanceTimersByTimeAsync(0);
    expect(useEditorStore().isRunning).toBe(true);
    expect(header.isPollingActive()).toBe(true);
    expect(complete).toHaveBeenCalledOnce();
    expect(mocks.notify).not.toHaveBeenCalled();
    expect(mocks.nodeState.insertRunResult).not.toHaveBeenCalled();
  });

  it("follows Save As without applying an in-flight old-ID result", async () => {
    const currentId = ref(1);
    const editor = useEditorStore();
    const execution = useFlowExecution(() => currentId.value, undefined, { persistPolling: true });
    const terminal = { flow_id: 2, success: true, node_step_result: [] };
    let finishOldStatus!: (response: unknown) => void;
    mocks.get
      .mockImplementationOnce(() => new Promise((resolve) => (finishOldStatus = resolve)))
      .mockResolvedValue({ status: 200, data: terminal });

    await execution.runFlow();
    const oldRequest = execution.checkRunStatus();
    currentId.value = 2;
    mocks.nodeState.flow_id = 2;
    const restored = useFlowExecution(() => currentId.value, undefined, { persistPolling: true });
    restored.startStatusPolling(2);
    rekey(1, 2);
    expect(vi.getTimerCount()).toBe(1);
    finishOldStatus({ status: 200, data: { flow_id: 1, success: false } });
    await oldRequest;
    expect(mocks.nodeState.insertRunResult).not.toHaveBeenCalled();
    expect(editor.isRunning).toBe(true);
    await vi.advanceTimersByTimeAsync(2000);

    expect(mocks.get).toHaveBeenCalledWith("/flow/run_status/", {
      params: { flow_id: 2 },
      headers: { accept: "application/json" },
    });
    expect(mocks.nodeState.insertRunResult).toHaveBeenCalledWith(terminal);
    expect(editor.isRunning).toBe(false);
    expect(execution.isPollingActive()).toBe(false);
  });
  it.each(["acknowledged", "rejected"])(
    "ignores an old %s cancellation after a same-ID replacement starts",
    async (outcome) => {
      vi.spyOn(console, "error").mockImplementation(() => undefined);
      const execution = useFlowExecution(1, undefined, { persistPolling: true });
      await execution.runFlow();
      let settle!: () => void;
      mocks.post.mockImplementationOnce(
        () =>
          new Promise((resolve, reject) => {
            settle = () =>
              outcome === "acknowledged" ? resolve({ status: 200 }) : reject(new Error("offline"));
          }),
      );
      const pending = execution.cancelFlow();
      expect(execution.isCancelling.value).toBe(true);
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
      await vi.advanceTimersByTimeAsync(2000);
      expect(execution.isCancelling.value).toBe(false);
      await execution.runFlow();
      expect(execution.isCancelling.value).toBe(false);
      mocks.notify.mockClear();
      mocks.get.mockClear();
      settle();
      await pending;
      expect(execution.isCancelling.value).toBe(false);
      expect(useEditorStore().isCanceled).toBe(false);
      expect(mocks.get).not.toHaveBeenCalled();
      expect(mocks.notify).not.toHaveBeenCalled();
      mocks.tutorial.mockClear();
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
      await vi.advanceTimersByTimeAsync(2000);
      expect(cancelToasts()).toHaveLength(0);
      expect(runsFinished()).toEqual([[{ type: "flow-run-completed", success: true }]]);
    },
  );

  it("rolls back a failed pending cancellation without relabelling a node failure", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const panel = useFlowExecution(1, undefined, { persistPolling: true, pollingKey: "panel" });
    const header = useFlowExecution(1, undefined, { persistPolling: true });
    const complete = vi.fn();
    await panel.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
    mocks.post.mockRejectedValueOnce(new Error("offline"));
    await header.cancelFlow();
    expect(header.isCancelling.value).toBe(false);
    mocks.notify.mockClear();
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(complete).toHaveBeenCalledOnce();
    expect(mocks.notify).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ title: "Preview of Node 3 failed", type: "error" }),
    );
  });

  it("retains acknowledged cancellation when a recovery Cancel request fails", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    mocks.get.mockResolvedValue({ status: 202, data: { flow_id: 1 } });
    await execution.cancelFlow();
    expect(useEditorStore().isCanceled).toBe(true);
    mocks.post.mockRejectedValueOnce(new Error("offline"));
    await execution.cancelFlow();
    expect(useEditorStore().isCanceled).toBe(true);
    mocks.notify.mockClear();
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(mocks.notify).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ title: "Run cancelled" }),
    );
  });

  it.each([true, false])(
    "settles a node terminal success=%s before a rejected Cancel without a false cancellation",
    async (success) => {
      const panel = useFlowExecution(1, undefined, { persistPolling: true, pollingKey: "panel" });
      const header = useFlowExecution(1, undefined, { persistPolling: true });
      const complete = vi.fn();
      await panel.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
      let reject!: () => void;
      mocks.post.mockImplementationOnce(
        () =>
          new Promise((_, fail) => {
            reject = () => fail(new Error("offline"));
          }),
      );
      const pending = header.cancelFlow();
      mocks.notify.mockClear();
      mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success } });
      await vi.advanceTimersByTimeAsync(2000);
      expect(mocks.notify.mock.calls.map(([notice]) => notice.title)).toEqual(
        success ? ["Data ready"] : [],
      );
      reject();
      await pending;
      expect(complete).toHaveBeenCalledOnce();
      expect(mocks.notify.mock.calls.map(([notice]) => notice.title)).toEqual(
        success ? ["Data ready"] : [],
      );
      expect(useEditorStore().isCanceled).toBe(false);
      expect(vi.getTimerCount()).toBe(0);
    },
  );

  it("REVIEW: adopts an uncancelled replacement after cancelled run", async () => {
    const owner = useFlowExecution(1, undefined, { persistPolling: true });
    const header = useFlowExecution(1, undefined, { persistPolling: true });
    await owner.runFlow();
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await header.cancelFlow();
    mocks.getFlowSettings.mockResolvedValue({ is_running: true, is_canceled: false });
    await loadHeaderSettings(header);
    mocks.notify.mockClear();
    mocks.tutorial.mockClear();
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: true } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(cancelToasts()).toHaveLength(0);
    expect(runsFinished()).toEqual([[{ type: "flow-run-completed", success: true }]]);
  });
  it("keeps an unsuccessful node terminal silent while cancel ACK is pending", async () => {
    const panel = useFlowExecution(1, undefined, {
      persistPolling: true,
      pollingKey: "table_flow_1",
    });
    const header = useFlowExecution(1, undefined, { persistPolling: true });
    const complete = vi.fn();
    await panel.triggerNodeFetch(3, { focusResultPanels: false, onComplete: complete });
    let acknowledge!: () => void;
    mocks.post.mockImplementationOnce(
      () => new Promise((resolve) => (acknowledge = () => resolve({ status: 200 }))),
    );
    const pending = header.cancelFlow();
    mocks.notify.mockClear();
    mocks.get.mockResolvedValue({ status: 200, data: { flow_id: 1, success: false } });
    await vi.advanceTimersByTimeAsync(2000);
    expect(complete).toHaveBeenCalledOnce();
    const reports = mocks.notify.mock.calls.map(([n]) => n.title);
    acknowledge();
    await pending;
    expect(reports).toEqual([]);
    expect(mocks.notify).not.toHaveBeenCalled();
    expect(complete).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });
});

const row = (id: number, name: string, fields: Partial<NodeResult> = {}): NodeResult => ({
  node_id: id,
  node_name: name,
  start_timestamp: 1_700_000_000 + id,
  end_timestamp: 1_700_000_000 + id + 1,
  success: true,
  error: "",
  run_time_ms: 1000,
  is_running: false,
  ...fields,
});

const report = (rows: NodeResult[], fields: Partial<RunInformation> = {}): RunInformation => ({
  flow_id: 1,
  start_time: "2026-12-21T14:03:00.000",
  end_time: "2026-12-21T14:03:04.200",
  success: rows.every((r) => r.success !== false),
  is_running: false,
  execution_mode: "Development",
  nodes_completed: rows.length,
  number_of_nodes: rows.length,
  node_step_result: rows,
  run_type: "full_run",
  ...fields,
});

const missingColumn = 'ColumnNotFoundError: column "salry" not found';

describe("runToast", () => {
  it("tells a finished flow's node count and time, quietly", () => {
    expect(runToast(report([row(1, "Read"), row(2, "Formula"), row(3, "Write")]))).toEqual({
      title: "Flow finished",
      message: "All 3 nodes succeeded in 4.2 s.",
      type: "success",
      quiet: true,
    });
  });

  it("names the node a flow stopped at and why", () => {
    const rows = [row(1, "Read"), row(2, "Formula", { success: false, error: missingColumn })];
    expect(runToast(report(rows))).toEqual({
      title: "Flow stopped at Formula",
      message: "Column “salry” is missing from the input.",
      type: "error",
      target: 2,
    });
  });

  it("counts several failures and selects the first", () => {
    const rows = [
      row(1, "Formula", { success: false, error: "boom" }),
      row(2, "Filter", { success: false, error: "bang" }),
    ];
    expect(runToast(report(rows))).toMatchObject({
      title: "2 nodes failed",
      message: "",
      target: 1,
    });
  });

  it("titles a failure every node shares with its compute error", () => {
    const failed = { success: false, compute_error: "ComputeUnavailable", error: "refused" };
    const rows = [row(1, "Read", failed), row(2, "Formula", failed)];
    expect(runToast(report(rows)).title).toBe("The compute backend could not be reached");
  });

  it("says a run without a node error failed, never to check the logging", () => {
    const toast = runToast(report([], { success: false }));
    expect(toast.title).toBe("Flow failed");
    expect(toast.message).not.toMatch(/logging/);
  });

  it("tells how long a cancelled run ran and how far it got", () => {
    const rows = [row(1, "Read"), row(2, "Formula"), row(3, "Write", { success: null })];
    expect(
      runToast(report(rows, { success: false, end_time: "2026-12-21T14:03:03.100" }), {
        cancelled: true,
      }),
    ).toEqual({ title: "Run cancelled", message: "Stopped after 3.1 s. 2 nodes had finished." });
  });

  it("describes a fetch by the node it previews", () => {
    const fetched = report([row(1, "Read"), row(2, "Formula")], { run_type: "fetch_one" });
    expect(runToast(fetched, { fetchedNode: 2 })).toMatchObject({
      title: "Data ready",
      message: "Preview of Formula refreshed in 4.2 s.",
      quiet: true,
    });
    const failed = report([row(1, "Read", { success: false, error: "boom" }), row(2, "Formula")], {
      run_type: "fetch_one",
    });
    expect(runToast(failed, { fetchedNode: 2 })).toEqual({
      title: "Preview of Formula failed",
      message: "Read failed: boom",
      type: "error",
      target: 1,
    });
  });
});

describe("useFlowExecution run outcome", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.useFakeTimers();
    setActivePinia(createPinia());
    mocks.nodeState.flow_id = 1;
    mocks.nodeState.nodeId = -1;
    mocks.results.diagnosticNode = {};
    mocks.results.runClock = {};
    mocks.getFlowSettings.mockResolvedValue({ name: "flow", execution_mode: "Development" });
    mocks.post.mockResolvedValue({ status: 200 });
    vi.stubGlobal("sessionStorage", { getItem: () => null, setItem: vi.fn() });
  });

  afterEach(() => {
    resetFlowExecutionState();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  const finishWith = async (data: RunInformation) => {
    mocks.get.mockResolvedValue({ status: 200, data });
    await vi.advanceTimersByTimeAsync(2000);
  };
  const failed = () =>
    report([row(1, "Read"), row(2, "Formula", { success: false, error: missingColumn })]);

  it("toasts a success only when the dock was closed during the run", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    useEditorStore().hideLogViewerForThisRun = true;
    useEditorStore().hideLogViewer();
    await finishWith(report([row(1, "Read")]));

    expect(useEditorStore().showFlowResult).toBe(false);
    expect(mocks.notify).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ title: "Flow finished", message: "1 node succeeded in 4.2 s." }),
    );
  });

  it("stops showing a run as starting once core answers with a finished report", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    mocks.results.clearRunStarted.mockClear();
    await finishWith(failed());
    expect(mocks.results.clearRunStarted).toHaveBeenCalledWith(1);
  });

  it("leaves a run started here pending while a preview fetch finishes", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.triggerNodeFetch(2, { focusResultPanels: false });
    await finishWith(report([row(2, "Formula")], { run_type: "fetch_one" }));
    expect(mocks.results.clearRunStarted).not.toHaveBeenCalled();
  });

  it("takes a run that is still starting along when Save As moves the flow", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    rekey(1, 2);
    expect(mocks.results.rekeyPendingRun).toHaveBeenCalledWith(1, 2);
  });

  it("opens Results on the failure when its toast is clicked", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    useEditorStore().hideLogViewerForThisRun = true;
    useEditorStore().hideLogViewer();
    const close = vi.fn();
    mocks.notify.mockReturnValue({ close });
    await finishWith(failed());

    const [toast] = mocks.notify.mock.calls.at(-1)!;
    expect(toast).toMatchObject({
      title: "Flow stopped at Formula",
      message: "Column “salry” is missing from the input. Click to see what went wrong.",
      type: "error",
    });
    toast.onClick();
    expect(mocks.results.diagnosticNode[useFlowStore().flowId]).toBe(2);
    expect(useDrawerStore().activeTab.bottomDock).toBe("results");
    expect(useEditorStore().showFlowResult).toBe(true);
    expect(close).toHaveBeenCalledOnce();
  });

  it("takes a toast clicked on another page to the designer, where the canvas opens the failure", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    vi.stubGlobal("location", { hash: "#/main/catalog?tab=runs" });
    mocks.notify.mockReturnValue({ close: vi.fn() });
    await finishWith(failed());

    const [toast] = mocks.notify.mock.calls.at(-1)!;
    toast.onClick();
    expect(mocks.push).toHaveBeenCalledWith({ name: "designer" });
    expect(useDrawerStore().dockRequest).toMatchObject({ flowId: 1, tab: "results", nodeId: 2 });
    expect(useDrawerStore().activeTab.bottomDock).toBeUndefined();
  });

  it("forgets the toast's request when the page keeps the user", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    vi.stubGlobal("location", { hash: "#/main/nodeDesigner" });
    mocks.notify.mockReturnValue({ close: vi.fn() });
    mocks.push.mockResolvedValueOnce({ type: 4 });
    await finishWith(failed());
    mocks.notify.mock.calls.at(-1)![0].onClick();
    await vi.advanceTimersByTimeAsync(0);
    expect(useDrawerStore().dockRequest).toBeNull();
  });

  it("keeps the changed-settings mark when core refuses the run", async () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);
    mocks.results.settingsChanged = { 1: true };
    mocks.post.mockRejectedValueOnce({ response: { status: 409, data: { detail: "no" } } });
    await useFlowExecution(1, undefined, { persistPolling: true }).runFlow();
    expect(mocks.results.settingsChanged[1]).toBe(true);
    await useFlowExecution(1, undefined, { persistPolling: true }).runFlow();
    expect(mocks.results.settingsChanged[1]).toBeUndefined();
  });

  it("promises no click in a pop-out window, which has no dock", async () => {
    vi.stubGlobal("location", { hash: "#/popout/table?flow=1" });
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    await finishWith(failed());
    const [toast] = mocks.notify.mock.calls.at(-1)!;
    expect(toast.onClick).toBeUndefined();
    expect(toast.message).toContain("Column “salry” is missing from the input.");
    expect(toast.message).not.toContain("Click");
  });

  it("files a report under the flow that was asked for, also after a Save As", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    await finishWith({ ...failed(), flow_id: 99 });
    expect(mocks.nodeState.insertRunResult).toHaveBeenLastCalledWith(
      expect.objectContaining({ flow_id: 1 }),
    );
  });

  it("toasts a success hidden behind full-screen settings", async () => {
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    useEditorStore().isDrawerOpen = true;
    const items = useItemStore();
    items.items.rightDrawer = { fullScreen: true } as (typeof items.items)[string];
    await finishWith(report([row(1, "Read")]));
    expect(mocks.notify).toHaveBeenCalledWith(expect.objectContaining({ title: "Flow finished" }));
  });

  it("keeps Data full width when a run fails while the dock shows Data", async () => {
    const drawer = useDrawerStore();
    drawer.setActiveTab("bottomDock", "data");
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    await finishWith(failed());

    expect(drawer.activeTab.bottomDock).toBe("data");
    expect(drawer.previewFromFailure).toBeUndefined();
  });

  it("leaves the Results tab and a successful run's Data alone", async () => {
    const drawer = useDrawerStore();
    const execution = useFlowExecution(1, undefined, { persistPolling: true });
    await execution.runFlow();
    await finishWith(failed());
    expect(drawer.previewFromFailure).toBeUndefined();

    drawer.setActiveTab("bottomDock", "data");
    await execution.runFlow();
    await finishWith(report([row(1, "Read")]));
    expect(drawer.previewFromFailure).toBeUndefined();
    expect(mocks.notify).not.toHaveBeenCalledWith(expect.objectContaining({ type: "success" }));
  });
});
