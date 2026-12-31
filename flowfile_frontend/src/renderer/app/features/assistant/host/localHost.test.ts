import { createPinia, setActivePinia } from "pinia";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { nextTick, reactive, ref } from "vue";

const state = vi.hoisted(() => ({
  flow: {
    flowId: 1,
    vueFlowInstance: null as unknown,
    setFlowId: (() => undefined) as (id: number) => void,
    requestReload: (() => undefined) as () => void,
    requestLayoutReset: (() => undefined) as () => void,
  },
  editor: {
    isRunning: false,
    isDrawerOpen: false,
    openAiDrawer: (() => undefined) as () => void,
    requestRun: (() => undefined) as (settled: RunSettled) => void,
    runSettled: null as RunSettled | null,
    noteExecutionMode: (() => undefined) as (flowId: number, mode: string) => void,
  },
  node: {
    nodeId: -1,
    nodeDescriptions: {} as Record<number, Record<number, { description: string }>>,
    setNodeDescription: (async () => undefined) as (id: number, text: string) => Promise<void>,
    cacheNodeDescriptionDict: (() => undefined) as (...args: unknown[]) => void,
  },
  api: {
    setNodeDescription: vi.fn<
      (flowId: number, nodeId: number, text: string) => Promise<{ success: boolean }>
    >(async () => ({ success: true })),
  },
  results: {
    runResults: {} as Record<number, unknown>,
    runPending: {} as Record<number, boolean>,
  },
  flowApi: {
    getFlowSettings: vi.fn<(flowId: number) => Promise<Record<string, unknown> | null>>(),
    updateFlowSettings: vi.fn<(settings: Record<string, unknown>) => Promise<null>>(),
  },
  sync: {
    rekeyedTo: null as { from: number; to: number } | null,
    closeCount: 0,
    closedFlowId: null as number | null,
  },
  semantic: {
    focusTableId: null as number | null,
    namespaceId: null as number | null,
    load: vi.fn(),
  },
  dashboard: { handQuestion: vi.fn() },
  designer: {
    codeOnly: false,
    draftId: 4,
    designerState: { node_name: "Trim text" },
    sourceFile: null as string | null,
    isDirty: true,
    sections: [] as { name: string; components: { name: string }[] }[],
    activeTab: "form",
    formMode: "preview",
    expanded: null as string | null,
    nodeMetadata: { node_name: "Trim text" },
    selectSection: (() => undefined) as (section: number) => void,
    selectComponent: (() => undefined) as (section: number, control: number) => void,
  },
  draft: {
    undoable: false,
    turnInput: vi.fn(),
    stamp: vi.fn(),
    apply: vi.fn(),
    undo: vi.fn(),
    forget: vi.fn(),
  },
  openNewNode: vi.fn(),
  duplicateNode: vi.fn(),
}));

vi.mock("../../../stores/node-designer-store", () => ({
  useNodeDesignerStore: () => state.designer,
}));
vi.mock("../../../stores/ai-node-draft-store", () => ({ useAiNodeDraftStore: () => state.draft }));
vi.mock("../../../pages/nodeDesigner/startNode", () => ({ openNewNode: state.openNewNode }));
vi.mock("../../../pages/nodeDesigner/loadSave", () => ({ duplicateNode: state.duplicateNode }));
vi.mock("../../../stores/flow-store", () => ({ useFlowStore: () => state.flow }));
vi.mock("../../../stores/editor-store", () => ({ useEditorStore: () => state.editor }));
vi.mock("../../../stores/node-store", () => ({ useNodeStore: () => state.node }));
vi.mock("../../../api/node.api", () => ({ NodeApi: state.api }));
vi.mock("../../../api/flow.api", () => ({ FlowApi: state.flowApi }));
vi.mock("../../../stores/results-store", () => ({ useResultsStore: () => state.results }));
vi.mock("../../../stores/flow-sync-store", () => ({ useFlowSyncStore: () => state.sync }));
vi.mock("../../../stores/semantic-model-store", () => ({
  useSemanticModelStore: () => state.semantic,
}));
vi.mock("../../../stores/ai-dashboard-store", () => ({
  useAiDashboardStore: () => state.dashboard,
}));
vi.mock("../../../views/CatalogView/semantic/semanticFormat", () => ({
  tablePageLocation: (id: number) => ({ name: "catalog", query: { tableId: String(id) } }),
  flowPageLocation: (id: number) => ({ name: "catalog", query: { flowId: String(id) } }),
  semanticModelLocation: (id: number) => ({
    name: "catalog",
    query: { semanticNamespaceId: String(id) },
  }),
}));

import { assistantHost, setAssistantHost, setAssistantRouter, type AssistantHost } from "./index";
import type { RunSettled } from "../../../stores/editor-store";

const node = (id: number, label: string, x = 0) =>
  reactive({
    id: String(id),
    position: { x, y: 0 },
    data: { id, label, nodeTemplate: { item: "filter", name: "Filter", image: "filter.svg" } },
  });

let route: { name: string; fullPath: string; query: Record<string, string>; params: object };
let push: ReturnType<typeof vi.fn>;

beforeEach(() => {
  route = reactive({ name: "designer", fullPath: "/main/designer", query: {}, params: {} });
  push = vi.fn(async (to: { name: string }) => {
    route.name = to.name;
    route.fullPath = `/main/${to.name}`;
  });
  Object.assign(state, {
    flow: reactive({
      flowId: 1,
      vueFlowInstance: null,
      setFlowId: vi.fn((id: number) => (state.flow.flowId = id)),
      requestReload: vi.fn(),
      requestLayoutReset: vi.fn(),
    }),
    editor: reactive({
      isRunning: false,
      isDrawerOpen: false,
      openAiDrawer: vi.fn(),
      requestRun: vi.fn(),
      runSettled: null,
      noteExecutionMode: vi.fn(),
    }),
    node: reactive({
      nodeId: -1,
      nodeDescriptions: {},
      setNodeDescription: vi.fn(async () => undefined),
      cacheNodeDescriptionDict: vi.fn(),
    }),
    results: reactive({ runResults: {}, runPending: {} }),
    sync: reactive({ rekeyedTo: null, closeCount: 0, closedFlowId: null }),
    semantic: reactive({ focusTableId: null, namespaceId: null, load: vi.fn() }),
    dashboard: { handQuestion: vi.fn() },
    designer: reactive({
      codeOnly: false,
      draftId: 4,
      designerState: { node_name: "Trim text" },
      sourceFile: null,
      isDirty: true,
      sections: [
        { name: "options", components: [{ name: "column" }, { name: "side" }] },
        { name: "output", components: [{ name: "name" }] },
      ],
      activeTab: "code",
      formMode: "preview",
      expanded: "result",
      nodeMetadata: { node_name: "Trim text" },
      selectSection: vi.fn(),
      selectComponent: vi.fn(),
    }),
    draft: reactive({
      undoable: false,
      turnInput: vi.fn(() => null),
      stamp: vi.fn(() => ({ draftId: 4, key: "k" })),
      apply: vi.fn(async () => true),
      undo: vi.fn(async () => false),
      forget: vi.fn(),
    }),
  });
  state.openNewNode.mockReset();
  state.duplicateNode.mockReset();
  state.api.setNodeDescription.mockClear();
  state.flowApi.getFlowSettings.mockReset();
  state.flowApi.updateFlowSettings.mockReset().mockResolvedValue(null);
  setAssistantRouter({ push, currentRoute: ref(route) } as never);
  setActivePinia(createPinia());
  setAssistantHost(null);
});

afterEach(() => setAssistantRouter(null));

describe("the local assistant host", () => {
  it("is one host per Pinia, unless another is installed", () => {
    const local = assistantHost();
    expect(assistantHost()).toBe(local);
    const other = { context: local.context } as AssistantHost;
    setAssistantHost(other);
    expect(assistantHost()).toBe(other);
    setAssistantHost(null);
    expect(assistantHost()).toBe(local);
    setActivePinia(createPinia());
    expect(assistantHost()).not.toBe(local);
  });

  it("tells the page, the open flow and the Designer's flow", async () => {
    const { context } = assistantHost();
    expect(context).toMatchObject({
      routeName: "designer",
      routePath: "/main/designer",
      flowId: 1,
      designerFlowId: 1,
    });
    route.name = "catalog";
    route.fullPath = "/main/catalog?tab=catalog";
    route.query = { tab: "catalog" };
    expect(context).toMatchObject({ routeName: "catalog", flowId: 1, designerFlowId: null });
    expect(context.query).toEqual({ tab: "catalog" });
    state.flow.flowId = -1;
    expect(context.flowId).toBeNull();
  });

  it("shows no routed page in a window without a router", () => {
    setAssistantRouter(null);
    setActivePinia(createPinia());
    const { context } = assistantHost();
    expect(context).toMatchObject({ routeName: null, routePath: null, designerFlowId: null });
    expect(context.flowId).toBe(1);
  });

  it("lists the canvas's nodes without working them out again when one is dragged", () => {
    const moved = node(4, "Orders", 10);
    state.flow.vueFlowInstance = reactive({
      getNodes: { value: [moved, node(5, "Totals")] },
      getSelectedNodes: { value: [moved] },
    });
    state.node.nodeDescriptions = { 1: { 5: { description: "Sum per region" } } };
    const { context } = assistantHost();
    const before = context.nodes;
    expect(before).toEqual([
      expect.objectContaining({ id: 4, label: "Orders", type: "filter", description: null }),
      expect.objectContaining({ id: 5, typeName: "Filter", image: "filter.svg" }),
    ]);
    expect(before[1].description).toBe("Sum per region");
    moved.position.x = 300;
    expect(context.nodes).toBe(before);
    expect(context.selectedNodes).toEqual([{ id: 4, label: "Orders" }]);
    state.editor.isDrawerOpen = true;
    state.node.nodeId = 5;
    expect(context.selectedNodes).toEqual([
      { id: 4, label: "Orders" },
      { id: 5, label: "Totals" },
    ]);
  });

  it("tells the Designer flow's last run and where it failed", () => {
    state.results.runResults = {
      1: {
        is_running: false,
        success: false,
        start_time: "2026-12-17T10:00:00",
        node_step_result: [
          { node_id: 2, success: true },
          { node_id: 3, node_name: "Join", success: false, error: "no column id" },
        ],
      },
    };
    const { context } = assistantHost();
    expect(context.lastRun).toEqual({
      flowId: 1,
      startTime: "2026-12-17T10:00:00",
      failedNode: { nodeId: 3, label: "Join (node 3)" },
    });
    // the canvas names the step; a run can carry a function's name instead
    const failed = { node_id: 3, node_name: "_func", success: false, error: "no column id" };
    state.results.runResults = {
      1: { is_running: false, success: false, start_time: null, node_step_result: [failed] },
    };
    expect(context.lastRun?.failedNode?.label).toBe("node 3");
    state.flow.vueFlowInstance = reactive({
      getNodes: { value: [{ id: "3", data: { id: 3, nodeTemplate: { name: "Join data" } } }] },
    });
    expect(context.lastRun?.failedNode?.label).toBe("Join data (node 3)");
    route.name = "catalog";
    expect(context.lastRun).toBeNull();
  });

  it("opens a flow in the Designer", async () => {
    route.name = "catalog";
    await assistantHost().run({ type: "openFlow", flowId: 9 });
    expect(state.flow.setFlowId).toHaveBeenCalledWith(9);
    expect(push).toHaveBeenCalledWith({ name: "designer" });
    expect(assistantHost().context.designerFlowId).toBe(9);
  });

  it("refuses to show an answer's step of a flow the Designer does not show", async () => {
    await expect(
      assistantHost().run({ type: "showAnswerStep", flowId: 2, nodeId: 4 }),
    ).rejects.toThrow("That flow is not open in the Designer.");
  });

  it("runs the Designer's flow through the toolbar's Run, and answers once core took the run", async () => {
    state.editor.requestRun = vi.fn((settled) => {
      state.editor.runSettled = null;
      queueMicrotask(() => settled(true));
    });
    await assistantHost().run({ type: "runFlow", flowId: 1 });
    expect(state.editor.requestRun).toHaveBeenCalledTimes(1);
  });

  it("starts no run of another flow or of one that runs, and says when a run did not start", async () => {
    const host = assistantHost();
    await expect(host.run({ type: "runFlow", flowId: 2 })).rejects.toThrow(
      "That flow is not open in the Designer.",
    );
    state.editor.isRunning = true;
    await expect(host.run({ type: "runFlow", flowId: 1 })).rejects.toThrow(
      "The flow is running already.",
    );
    expect(state.editor.requestRun).not.toHaveBeenCalled();

    // the toolbar took the request and says how its start ended
    state.editor.isRunning = false;
    const answers = (started: boolean | undefined) =>
      vi.fn((settled: RunSettled) => {
        state.editor.runSettled = null;
        queueMicrotask(() => settled(started));
      });
    state.editor.requestRun = answers(false);
    await expect(host.run({ type: "runFlow", flowId: 1 })).rejects.toThrow(
      "The run did not start.",
    );
    state.editor.requestRun = answers(undefined);
    await expect(host.run({ type: "runFlow", flowId: 1 })).rejects.toThrow(
      "The flow is running already.",
    );

    // no toolbar on screen takes the request
    state.editor.requestRun = vi.fn((settled) => (state.editor.runSettled = settled));
    await expect(host.run({ type: "runFlow", flowId: 1 })).rejects.toThrow(
      "The run did not start.",
    );
    expect(state.editor.runSettled).toBeNull();
  });

  it("waits for a slow start, whatever happens to the mark of a starting run", async () => {
    vi.useFakeTimers();
    try {
      let settle: RunSettled = () => undefined;
      state.editor.requestRun = vi.fn((settled) => (settle = settled));
      state.results.runPending[1] = true;
      const ended = vi.fn();
      const run = assistantHost().run({ type: "runFlow", flowId: 1 }).then(ended);
      delete state.results.runPending[1];
      await vi.advanceTimersByTimeAsync(60_000);
      expect(ended).not.toHaveBeenCalled();
      settle(true);
      await run;
      expect(ended).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("saves another execution mode on the flow's own settings and tells the toolbar", async () => {
    const host = assistantHost();
    const settings = { flow_id: 1, name: "Sales", execution_mode: "Performance" };
    state.flowApi.getFlowSettings.mockResolvedValue(settings);
    await host.run({ type: "setExecutionMode", flowId: 1, mode: "Development" });
    expect(state.flowApi.updateFlowSettings).toHaveBeenCalledWith({
      ...settings,
      execution_mode: "Development",
    });
    expect(state.editor.noteExecutionMode).toHaveBeenCalledWith(1, "Development");

    // already in that mode: nothing is saved
    await host.run({ type: "setExecutionMode", flowId: 1, mode: "Performance" });
    expect(state.flowApi.updateFlowSettings).toHaveBeenCalledTimes(1);
    expect(state.editor.noteExecutionMode).toHaveBeenCalledTimes(1);
  });

  it("changes no mode of another flow, of a running one, or when the settings cannot be read or saved", async () => {
    const host = assistantHost();
    const change = (flowId = 1) =>
      host.run({ type: "setExecutionMode", flowId, mode: "Development" });
    await expect(change(2)).rejects.toThrow("That flow is not open in the Designer.");
    state.editor.isRunning = true;
    await expect(change()).rejects.toThrow("The flow is running already.");
    expect(state.flowApi.getFlowSettings).not.toHaveBeenCalled();

    state.editor.isRunning = false;
    state.flowApi.getFlowSettings.mockResolvedValue(null);
    await expect(change()).rejects.toThrow("The execution mode could not be changed.");
    state.flowApi.getFlowSettings.mockResolvedValue({ flow_id: 1, execution_mode: "Performance" });
    state.flowApi.updateFlowSettings.mockRejectedValue(new Error("500"));
    await expect(change()).rejects.toThrow("The execution mode could not be changed.");
    expect(state.editor.noteExecutionMode).not.toHaveBeenCalled();
  });

  it("reloads or lays out the canvas only when it shows the flow", async () => {
    const host = assistantHost();
    await host.run({ type: "reloadFlow", flowId: 2 });
    await host.run({ type: "resetLayout", flowId: 2 });
    expect(state.flow.requestReload).not.toHaveBeenCalled();
    expect(state.flow.requestLayoutReset).not.toHaveBeenCalled();
    await host.run({ type: "reloadFlow", flowId: 1 });
    await host.run({ type: "resetLayout", flowId: 1 });
    expect(state.flow.requestReload).toHaveBeenCalledTimes(1);
    expect(state.flow.requestLayoutReset).toHaveBeenCalledTimes(1);
  });

  it("hands the dashboard builder its question in memory, then opens it on the tables", async () => {
    await assistantHost().run({ type: "buildDashboard", question: "Sales", tableIds: [3, 4] });
    expect(state.dashboard.handQuestion).toHaveBeenCalledWith("Sales");
    expect(push).toHaveBeenCalledWith({ name: "dashboard-new", query: { ai: "1", tables: "3,4" } });
    await assistantHost().run({ type: "buildDashboard", question: "Sales", tableIds: [] });
    expect(push).toHaveBeenLastCalledWith({ name: "dashboard-new", query: { ai: "1" } });
  });

  it("opens the semantic model on a table, loading it again when it is already open", async () => {
    state.semantic.namespaceId = 6;
    await assistantHost().run({ type: "openSemanticModel", namespaceId: 6, focusTableId: 11 });
    expect(state.semantic.focusTableId).toBe(11);
    expect(state.semantic.load).toHaveBeenCalledWith(6);
    expect(push).toHaveBeenCalledWith({
      name: "catalog",
      query: { semanticNamespaceId: "6" },
    });
  });

  it("opens settings, a table and a flow's page, and shows the assistant", async () => {
    const host = assistantHost();
    await host.run({ type: "openAiSettings", tab: "history" });
    await host.run({ type: "openCatalogTable", tableId: 5 });
    await host.run({ type: "openCatalogFlow", registrationId: 8 });
    await host.run({ type: "revealAssistant" });
    expect(push.mock.calls.map(([to]) => to)).toEqual([
      { name: "ai", query: { tab: "history" } },
      { name: "catalog", query: { tableId: "5" } },
      { name: "catalog", query: { flowId: "8" } },
    ]);
    expect(state.editor.openAiDrawer).toHaveBeenCalledOnce();
  });

  it("writes a node's description and passes a failure on", async () => {
    const host = assistantHost();
    const write = (description: string) =>
      host.run({ type: "setNodeDescription", flowId: 1, nodeId: 4, description });
    await write("Keeps open orders");
    expect(state.node.setNodeDescription).toHaveBeenCalledWith(4, "Keeps open orders");
    expect(state.api.setNodeDescription).not.toHaveBeenCalled();
    vi.mocked(state.node.setNodeDescription).mockRejectedValueOnce(new Error("refused"));
    await expect(write("x")).rejects.toThrow("refused");
  });

  it("writes a description to the flow it was made for when the window shows another", async () => {
    const host = assistantHost();
    state.flow.flowId = 2;
    const write = () =>
      host.run({
        type: "setNodeDescription",
        flowId: 1,
        nodeId: 4,
        description: "Keeps open orders",
      });
    await write();
    expect(state.node.setNodeDescription).not.toHaveBeenCalled();
    expect(state.api.setNodeDescription).toHaveBeenCalledExactlyOnceWith(1, 4, "Keeps open orders");
    expect(state.node.cacheNodeDescriptionDict).toHaveBeenCalledWith(
      1,
      4,
      "Keeps open orders",
      false,
    );
    state.api.setNodeDescription.mockResolvedValueOnce({ success: false });
    await expect(write()).rejects.toThrow("could not be saved");
    expect(state.node.cacheNodeDescriptionDict).toHaveBeenCalledOnce();
  });

  it("calls back when Save As moves a flow, until unsubscribed", async () => {
    const moves: unknown[] = [];
    const stop = assistantHost().onFlowRekeyed((move) => moves.push(move));
    state.sync.rekeyedTo = { from: 1, to: 7 };
    expect(moves).toEqual([{ from: 1, to: 7 }]);
    stop();
    state.sync.rekeyedTo = { from: 7, to: 8 };
    await nextTick();
    expect(moves).toHaveLength(1);
  });

  describe("the Node Designer's draft", () => {
    it("tells the draft whatever the page, and none in code-only mode", async () => {
      const { context, nodeDraft } = assistantHost();
      expect(context.nodeDraft).toEqual({
        draftId: 4,
        name: "Trim text",
        sourceFile: null,
        dirty: true,
        controls: 3,
        undoable: false,
      });
      state.designer.sourceFile = "trim_text.py";
      state.designer.isDirty = false;
      state.draft.undoable = true;
      // Undo is told once node building asked for the draft; nothing was applied before.
      expect(context.nodeDraft?.undoable).toBe(false);
      await nodeDraft.stamp();
      expect(context.nodeDraft).toMatchObject({
        sourceFile: "trim_text.py",
        dirty: false,
        undoable: true,
      });
      state.designer.codeOnly = true;
      expect(context.nodeDraft).toBeNull();
    });

    it("selects a group or a control in the form, by name", async () => {
      const host = assistantHost();
      await host.run({ type: "showNodeControl", section: "options", control: "side" });
      expect(state.designer.selectComponent).toHaveBeenCalledWith(0, 1);
      expect(state.designer.activeTab).toBe("form");
      expect(state.designer.formMode).toBe("edit");
      await host.run({ type: "showNodeControl", section: "output", control: null });
      expect(state.designer.selectSection).toHaveBeenCalledWith(1);
      state.designer.activeTab = "code";
      await host.run({ type: "showNodeControl", section: "gone", control: null });
      expect(state.designer.activeTab).toBe("code");
    });

    it("shows the code and opens a saved node", async () => {
      const host = assistantHost();
      state.designer.activeTab = "form";
      await host.run({ type: "showNodeCode" });
      expect(state.designer.activeTab).toBe("code");
      expect(state.designer.expanded).toBeNull();
      await host.run({ type: "openNodeFile", fileName: "trim_text.py" });
      expect(push).toHaveBeenCalledWith({
        name: "nodeDesigner",
        query: { openFile: "trim_text.py" },
      });
    });

    it("passes each call on the draft to the stores of the Node Designer", async () => {
      const { nodeDraft } = assistantHost();
      expect(await nodeDraft.turnInput("{}")).toBeNull();
      expect(state.draft.turnInput).toHaveBeenCalledWith("{}");
      expect(await nodeDraft.stamp()).toEqual({ draftId: 4, key: "k" });
      const change = { entryId: 2, draftId: 4, candidate: {}, sentJson: "{}", review: null };
      expect(await nodeDraft.apply(change as never)).toBe(true);
      expect(state.draft.apply).toHaveBeenCalledWith(change);
      expect(await nodeDraft.undo(2)).toBe(false);
      expect(state.draft.undo).toHaveBeenCalledWith(2);
      await nodeDraft.forget();
      expect(state.draft.forget).toHaveBeenCalled();
    });

    it("starts a new node and names a copy of a saved one", async () => {
      const { nodeDraft } = assistantHost();
      state.openNewNode.mockResolvedValueOnce("kept");
      expect(await nodeDraft.startNew()).toBe("kept");
      await nodeDraft.copy("trim_text.py", "Trim text copy");
      expect(state.duplicateNode).toHaveBeenCalledWith("trim_text.py");
      expect(state.designer.nodeMetadata.node_name).toBe("Trim text copy");
      state.duplicateNode.mockRejectedValueOnce(new Error("gone"));
      await expect(nodeDraft.copy("x.py", "X")).rejects.toThrow("gone");
      expect(state.designer.nodeMetadata.node_name).toBe("Trim text copy");
    });
  });
});
