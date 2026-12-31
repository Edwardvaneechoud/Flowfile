// The main window's assistant host: context from its stores and route, commands run in `execute`.
import type { Pinia } from "pinia";
import { computed, effectScope, nextTick, reactive, readonly, shallowRef, watch } from "vue";
import type { RouteLocationNormalizedLoaded, Router } from "vue-router";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import { useFlowSyncStore } from "../../../stores/flow-sync-store";
import { useNodeDesignerStore } from "../../../stores/node-designer-store";
import { useNodeStore } from "../../../stores/node-store";
import { useResultsStore } from "../../../stores/results-store";
import { lastHistoryStep } from "../../../views/DesignerView/historyStep";
import {
  FLOW_ALREADY_RUNNING,
  FLOW_NOT_IN_DESIGNER,
  MODE_NOT_SAVED,
  NOTHING_TO_UNDO,
  RUN_NOT_STARTED,
} from "../../ai/chatTrail";
import { locate } from "../../ai/nodeDesigner/nodeDesign";
import { canvasNode, readCanvasSelection } from "../canvasSelection";
import type {
  AssistantCanvasNode,
  AssistantCommand,
  AssistantContext,
  AssistantHost,
  AssistantNodeDraft,
  AssistantNodeRef,
  AssistantParams,
  AssistantQuery,
  AssistantRunState,
  NodeDraftPort,
} from "./types";

type LiveNode = {
  id: string;
  data?: {
    id?: number | string;
    label?: string | null;
    nodeTemplate?: { item?: unknown; name?: unknown; image?: unknown };
  };
};

type NodeFetch = (
  nodeId: number,
  opts: { focusResultPanels: boolean; onComplete: () => void },
) => Promise<unknown>;

const text = (value: unknown): string | null => (typeof value === "string" && value ? value : null);

/** How long the toolbar's Run may take to reach core before the assistant is told it did not start. */
export const RUN_START_WAIT_MS = 8_000;

/** The host over `pinia`'s stores; `routerOf` is read on each use (none: nothing routes). */
export function createLocalAssistantHost(
  pinia: Pinia,
  routerOf: () => Router | null,
): AssistantHost {
  const routeOf = (): RouteLocationNormalizedLoaded | null =>
    routerOf()?.currentRoute.value ?? null;

  // Each store is looked up when a field is read, so a field nobody reads sets up no store.
  const flowStore = () => useFlowStore(pinia);
  const editorStore = () => useEditorStore(pinia);
  const nodeStore = () => useNodeStore(pinia);
  const designerStore = () => useNodeDesignerStore(pinia);
  // Loaded when node building first asks for the draft: it brings the Test dock's code along.
  const draftModule = shallowRef<typeof import("../../../stores/ai-node-draft-store") | null>(null);
  const draftStore = async () => {
    draftModule.value ??= await import("../../../stores/ai-node-draft-store");
    return draftModule.value.useAiNodeDraftStore(pinia);
  };

  const scope = effectScope(true);
  const context = scope.run(() => {
    const routeName = computed<string | null>(() => {
      const name = routeOf()?.name;
      return typeof name === "string" ? name : null;
    });
    const flowId = computed<number | null>(() => {
      const id = flowStore().flowId;
      return id > 0 ? id : null;
    });
    const designerFlowId = computed<number | null>(() =>
      routeName.value === "designer" ? flowId.value : null,
    );

    const selectedNodes = computed<AssistantNodeRef[]>(() => {
      if (routeName.value !== "designer") return [];
      const instance = flowStore().vueFlowInstance;
      const selected = readCanvasSelection(instance);
      const drawerNode = nodeStore().nodeId;
      if (editorStore().isDrawerOpen && drawerNode > 0) {
        selected.push(canvasNode(instance, drawerNode));
      }
      return selected;
    });

    // Reads only ids, labels, templates and descriptions, so dragging a node changes nothing here.
    const nodes = computed<AssistantCanvasNode[]>(() => {
      const live = (flowStore().vueFlowInstance?.getNodes?.value ?? []) as LiveNode[];
      const descriptions =
        flowId.value === null ? undefined : nodeStore().nodeDescriptions[flowId.value];
      return live.flatMap((node) => {
        const id = Number(node.data?.id ?? node.id);
        if (!Number.isFinite(id)) return [];
        const template = node.data?.nodeTemplate;
        return [
          {
            id,
            label: node.data?.label ?? null,
            type: text(template?.item),
            typeName: text(template?.name),
            image: text(template?.image),
            description: descriptions?.[id]?.description || null,
          },
        ];
      });
    });

    const lastRun = computed<AssistantRunState | null>(() => {
      const id = designerFlowId.value;
      const run = id === null ? undefined : useResultsStore(pinia).runResults[id];
      if (id === null || !run) return null;
      let failedNode: AssistantRunState["failedNode"] = null;
      if (!run.is_running && run.success === false) {
        const node = run.node_step_result.find(
          (result) => result.success === false && result.error,
        );
        if (node) {
          // The canvas's name for the step: the run's own can be a function's, such as "_func".
          const onCanvas = nodes.value.find((shown) => shown.id === node.node_id)?.typeName;
          const name = onCanvas ?? node.node_name;
          const label =
            name && !name.startsWith("_")
              ? `${name} (node ${node.node_id})`
              : `node ${node.node_id}`;
          failedNode = { nodeId: node.node_id, label };
        }
      }
      return { flowId: id, startTime: run.start_time ?? null, failedNode };
    });

    const nodeDraft = computed<AssistantNodeDraft | null>(() => {
      const designer = designerStore();
      if (designer.codeOnly) return null;
      return {
        draftId: designer.draftId,
        name: designer.designerState.node_name,
        sourceFile: designer.sourceFile,
        dirty: designer.isDirty,
        controls: designer.sections.reduce((n, s) => n + s.components.length, 0),
        // Nothing was applied before node building first asked for the draft.
        undoable: draftModule.value?.useAiNodeDraftStore(pinia).undoable ?? false,
      };
    });

    return readonly(
      reactive({
        routeName,
        routePath: computed<string | null>(() => routeOf()?.fullPath ?? null),
        query: computed<AssistantQuery>(() => (routeOf()?.query ?? {}) as AssistantQuery),
        params: computed<AssistantParams>(() => (routeOf()?.params ?? {}) as AssistantParams),
        flowId,
        designerFlowId,
        selectedNodes,
        nodes,
        flowRunning: computed(() => editorStore().isRunning),
        lastRun,
        closedFlows: computed(() => useFlowSyncStore(pinia).closeCount),
        historyStep: lastHistoryStep,
        nodeDraft,
      }),
    ) as Readonly<AssistantContext>;
  })!;

  const push = async (to: Parameters<Router["push"]>[0]): Promise<void> => {
    await routerOf()?.push(to);
  };

  // Show the answer's fetch outlives the button that asked for it, so it is made once, here.
  let nodeFetch: Promise<NodeFetch> | null = null;
  const fetchNode = (): Promise<NodeFetch> =>
    (nodeFetch ??= import("../../../composables/useFlowExecution").then(
      ({ useFlowExecution }) =>
        scope.run(
          () =>
            useFlowExecution(
              () => flowStore().flowId,
              { interval: 2000, enabled: true },
              { persistPolling: true },
            ).triggerNodeFetch,
        )!,
    ));

  /** Carries out one command; the one place each is done, whichever window asked for it. */
  const execute = async (command: AssistantCommand): Promise<void> => {
    switch (command.type) {
      case "openFlow": {
        flowStore().setFlowId(command.flowId);
        await push({ name: "designer" });
        await nextTick();
        return;
      }
      case "showAnswerStep": {
        const { flowId, nodeId } = command;
        const flows = flowStore();
        const editor = editorStore();
        if (context.designerFlowId !== flowId) {
          throw new Error(FLOW_NOT_IN_DESIGNER);
        }
        if (editor.isRunning) return;
        if (!flows.vueFlowInstance?.findNode?.(String(nodeId))) return;
        const [{ useDrawerStore }, triggerNodeFetch] = await Promise.all([
          import("../../../stores/drawer-store"),
          fetchNode(),
        ]);
        const drawerStore = useDrawerStore(pinia);
        drawerStore.selectNodeForPreview(nodeId);
        await triggerNodeFetch(nodeId, {
          focusResultPanels: false,
          onComplete: () => {
            // read the rows again, unless the person moved the Data view to another step meanwhile
            const stillShown =
              drawerStore.previewNodeId === nodeId || editor.isPoppedOut("table", flowId);
            if (flows.flowId === flowId && stillShown) drawerStore.setPreviewNode(nodeId);
          },
        });
        return;
      }
      case "reloadFlow": {
        const flows = flowStore();
        if (flows.flowId === command.flowId) flows.requestReload();
        return;
      }
      case "resetLayout": {
        const flows = flowStore();
        if (flows.flowId === command.flowId) flows.requestLayoutReset();
        return;
      }
      case "undoLastChange": {
        const { pressHistory } = await import("../../../views/DesignerView/flowHistory");
        const outcome = await pressHistory("undo", command.flowId);
        if (outcome === "nothing") throw new Error(NOTHING_TO_UNDO);
        if (outcome === "failed") throw new Error("The last change could not be undone.");
        return;
      }
      case "runFlow": {
        const { flowId } = command;
        if (context.designerFlowId !== flowId) throw new Error(FLOW_NOT_IN_DESIGNER);
        const editor = editorStore();
        if (editor.isRunning) throw new Error(FLOW_ALREADY_RUNNING);
        const results = useResultsStore(pinia);
        // The toolbar's Run marks the run as starting, then core takes it or the mark is dropped.
        await new Promise<void>((resolve, reject) => {
          let marked = false;
          const settle = (started: boolean) => {
            clearTimeout(timer);
            stop();
            if (started) resolve();
            else reject(new Error(RUN_NOT_STARTED));
          };
          const timer = setTimeout(() => settle(false), RUN_START_WAIT_MS);
          const stop = watch(
            () => [editor.isRunning, !!results.runPending[flowId]] as const,
            ([running, pending]) => {
              if (running) return settle(true);
              if (pending) marked = true;
              else if (marked) settle(false);
            },
            { flush: "sync" },
          );
          editor.requestRun();
        });
        return;
      }
      case "setExecutionMode": {
        const { flowId, mode } = command;
        if (context.designerFlowId !== flowId) throw new Error(FLOW_NOT_IN_DESIGNER);
        const editor = editorStore();
        if (editor.isRunning) throw new Error(FLOW_ALREADY_RUNNING);
        const { FlowApi } = await import("../../../api/flow.api");
        const settings = await FlowApi.getFlowSettings(flowId);
        if (!settings) throw new Error(MODE_NOT_SAVED);
        if (settings.execution_mode === mode) return;
        try {
          await FlowApi.updateFlowSettings({ ...settings, execution_mode: mode });
        } catch {
          throw new Error(MODE_NOT_SAVED);
        }
        editor.noteExecutionMode(flowId, mode);
        return;
      }
      case "setNodeDescription": {
        const { flowId, nodeId, description } = command;
        if (flowStore().flowId === flowId) {
          await nodeStore().setNodeDescription(nodeId, description);
          return;
        }
        // The window shows another flow by now; the description goes to its own.
        const { NodeApi } = await import("../../../api/node.api");
        const result = await NodeApi.setNodeDescription(flowId, nodeId, description);
        if (!result?.success) throw new Error("The description could not be saved.");
        nodeStore().cacheNodeDescriptionDict(flowId, nodeId, description, false);
        return;
      }
      case "openAiSettings":
        await push({ name: "ai", query: { tab: command.tab } });
        return;
      case "openCatalogTable": {
        const { tablePageLocation } =
          await import("../../../views/CatalogView/semantic/semanticFormat");
        await push(tablePageLocation(command.tableId));
        return;
      }
      case "openCatalogFlow": {
        const { flowPageLocation } =
          await import("../../../views/CatalogView/semantic/semanticFormat");
        await push(flowPageLocation(command.registrationId));
        return;
      }
      case "openSemanticModel": {
        const [{ useSemanticModelStore }, { semanticModelLocation }] = await Promise.all([
          import("../../../stores/semantic-model-store"),
          import("../../../views/CatalogView/semantic/semanticFormat"),
        ]);
        const semanticStore = useSemanticModelStore(pinia);
        semanticStore.focusTableId = command.focusTableId;
        // An open panel does not reload on the same location, and its model predates the save.
        if (semanticStore.namespaceId === command.namespaceId) {
          void semanticStore.load(command.namespaceId);
        }
        await push(semanticModelLocation(command.namespaceId));
        return;
      }
      case "buildDashboard": {
        const [{ useAiDashboardStore }, { tableIdsQuery }] = await Promise.all([
          import("../../../stores/ai-dashboard-store"),
          import("../../../views/DashboardsView/aiSourceScope"),
        ]);
        useAiDashboardStore(pinia).handQuestion(command.question);
        const { tableIds } = command;
        const query =
          tableIds.length > 0 ? { ai: "1", tables: tableIdsQuery(tableIds) } : { ai: "1" };
        await push({ name: "dashboard-new", query });
        return;
      }
      case "showNodeControl": {
        const designer = designerStore();
        const where = locate(designer.sections, command.section, command.control);
        if (!where) return;
        designer.activeTab = "form";
        designer.formMode = "edit";
        if (where.control === null) designer.selectSection(where.section);
        else designer.selectComponent(where.section, where.control);
        return;
      }
      case "showNodeCode": {
        const designer = designerStore();
        designer.activeTab = "code";
        if (designer.expanded && designer.expanded !== "code") designer.expanded = null;
        return;
      }
      case "openNodeFile":
        await push({ name: "nodeDesigner", query: { openFile: command.fileName } });
        return;
      case "revealAssistant":
        editorStore().openAiDrawer();
        return;
      case "notify": {
        const { ElMessage } = await import("element-plus");
        ElMessage({ type: command.level, message: command.message });
        return;
      }
    }
  };

  // The draft is this window's: each call goes straight to the stores of the Node Designer.
  const nodeDraft: NodeDraftPort = {
    turnInput: async (handEditsSince) => (await draftStore()).turnInput(handEditsSince),
    stamp: async () => (await draftStore()).stamp(),
    apply: async (change) => (await draftStore()).apply(change),
    undo: async (entryId) => (await draftStore()).undo(entryId),
    forget: async () => (await draftStore()).forget(),
    startNew: async () => {
      const { openNewNode } = await import("../../../pages/nodeDesigner/startNode");
      return openNewNode();
    },
    copy: async (fileName, name) => {
      const { duplicateNode } = await import("../../../pages/nodeDesigner/loadSave");
      await duplicateNode(fileName);
      designerStore().nodeMetadata.node_name = name;
    },
  };

  return {
    context,
    run: execute,
    nodeDraft,
    onFlowRekeyed: (callback) =>
      watch(
        () => useFlowSyncStore(pinia).rekeyedTo,
        (moved) => {
          if (moved) callback({ from: moved.from, to: moved.to });
        },
        { flush: "sync" },
      ),
  };
}
