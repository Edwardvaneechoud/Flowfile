// The assistant host of the window that shows the app: its context read from the stores and the route,
// and every command carried out in `execute`.
import type { Pinia } from "pinia";
import { computed, effectScope, nextTick, reactive, readonly, watch } from "vue";
import type { RouteLocationNormalizedLoaded, Router } from "vue-router";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import { useFlowSyncStore } from "../../../stores/flow-sync-store";
import { useNodeStore } from "../../../stores/node-store";
import { useResultsStore } from "../../../stores/results-store";
import { canvasNode, readCanvasSelection } from "../canvasSelection";
import type {
  AssistantCanvasNode,
  AssistantCommand,
  AssistantContext,
  AssistantHost,
  AssistantNodeRef,
  AssistantParams,
  AssistantQuery,
  AssistantRunState,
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

/**
 * The host for the window whose `pinia` holds the flow, editor and results stores. `routerOf` gives the
 * router the app entry registered (`setAssistantRouter`), read on each use, so a window without one (a
 * unit test) shows no routed page and navigates nowhere.
 */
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
          const label = node.node_name
            ? `${node.node_name} (node ${node.node_id})`
            : `node ${node.node_id}`;
          failedNode = { nodeId: node.node_id, label };
        }
      }
      return { flowId: id, startTime: run.start_time ?? null, failedNode };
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
        closedFlowId: computed(() => useFlowSyncStore(pinia).closedFlowId),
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
          throw new Error("That flow is not open in the Designer.");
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

  return {
    context,
    run: execute,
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
