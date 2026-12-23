// Node Store - Manages node data, validation, and node-level state
// IMPORTANT: This store includes backward compatibility proxies to other stores
import { defineStore } from "pinia";
import type { Node } from "@vue-flow/core";
import type {
  NodeData,
  NodeHandle,
  TableExample,
  NodeDescriptionDictionary,
  NodeReferenceDictionary,
  ExpressionsOverview,
  NodeInput,
  GraphOperation,
  OperationResponse,
} from "../types";
import { FlowApi, NodeApi, ExpressionsApi } from "../api";
import { withExpectation } from "../api/settingsExpectation";
import { useFlowStore } from "./flow-store";
import { useResultsStore } from "./results-store";
import { useEditorStore } from "./editor-store";

export const useNodeStore = defineStore("node", {
  state: () => ({
    nodeId: -1 as number,
    previousNodeId: -1 as number,
    nodeData: null as NodeData | null,
    nodeDataFlowId: -1 as number,
    nodeExists: false,
    isLoaded: false,
    sizeDataPreview: 300 as number,
    dataTypes: [
      "String",
      "Date",
      "Datetime",
      "Time",
      "Int64",
      "Int32",
      "Int16",
      "Float64",
      "Float32",
      "Boolean",
    ],
    nodeDescriptions: {} as NodeDescriptionDictionary,
    nodeReferences: {} as NodeReferenceDictionary,
    allExpressions: null as null | ExpressionsOverview[],
  }),

  getters: {
    currentNodeId: (state) => state.nodeId,
    currentNodeData: (state) => state.nodeData,

    // Backward compatibility: read-only getters (use snake_case for legacy)
    /** @deprecated Use `nodeId` (camelCase) instead. This getter is read-only. */
    node_id: (state) => state.nodeId,
    /** @deprecated Use `isLoaded` (camelCase) instead. This getter is read-only. */
    is_loaded: (state) => state.isLoaded,

    // Proxy getters to other stores
    /** @deprecated Use `useFlowStore().flowId` directly. This getter is read-only. */
    flow_id(): number {
      return useFlowStore().flowId;
    },
    /** @deprecated Use `useFlowStore().vueFlowInstance` directly. This getter is read-only. */
    vueFlowInstance() {
      return useFlowStore().vueFlowInstance;
    },
    /** @deprecated Use `useEditorStore().isRunning` directly. This getter is read-only. */
    isRunning(): boolean {
      return useEditorStore()?.isRunning || false;
    },
    /** @deprecated Use `useEditorStore().isDrawerOpen` directly. This getter is read-only. */
    isDrawerOpen(): boolean {
      return useEditorStore()?.isDrawerOpen || false;
    },
    /** @deprecated Use `useEditorStore().activeDrawerComponent` directly. This getter is read-only. */
    activeDrawerComponent() {
      return useEditorStore()?.activeDrawerComponent;
    },
    /** @deprecated Use `useEditorStore().drawerProps` directly. This getter is read-only. */
    drawerProps() {
      return useEditorStore()?.drawerProps || {};
    },
    /** @deprecated Use `useEditorStore().showCodeGenerator` directly. This getter is read-only. */
    showCodeGenerator(): boolean {
      return useEditorStore()?.showCodeGenerator || false;
    },
    /** @deprecated Use `useEditorStore().showFlowResult` directly. This getter is read-only. */
    showFlowResult(): boolean {
      return useEditorStore()?.showFlowResult || false;
    },
    /** @deprecated Use `useEditorStore().isShowingLogViewer` directly. This getter is read-only. */
    isShowingLogViewer(): boolean {
      return useEditorStore()?.isShowingLogViewer || false;
    },
    /** @deprecated Use `useEditorStore().hideLogViewerForThisRun` directly. This getter is read-only. */
    hideLogViewerForThisRun(): boolean {
      return useEditorStore()?.hideLogViewerForThisRun || false;
    },
    /** @deprecated Use `useEditorStore().displayLogViewer` directly. This getter is read-only. */
    displayLogViewer(): boolean {
      const editorStore = useEditorStore();
      return editorStore?.displayLogViewer !== undefined ? editorStore.displayLogViewer : true;
    },
    /** @deprecated Use `useEditorStore().inputCode` directly. This getter is read-only. */
    inputCode(): string {
      return useEditorStore()?.inputCode || "";
    },
    /** @deprecated Use `useResultsStore().currentRunResult` directly. This getter is read-only. */
    currentRunResult() {
      return useResultsStore()?.currentRunResult;
    },
    /** @deprecated Use `useResultsStore().runResults` directly. This getter is read-only. */
    runResults() {
      return useResultsStore()?.runResults || {};
    },
  },

  actions: {
    // ========== Node Data Management ==========
    /**
     * Fetch a node's data, serving the single-slot cache when it already holds
     * this exact node's payload for the current flow.
     *
     * The cache is keyed on the payload actually stored (`nodeData.node_id` +
     * `nodeDataFlowId`), never on `this.nodeId` — that field tracks the
     * *selected* node (the open settings drawer) and says nothing about what
     * the slot holds. Gating on the selection used to let a fetch for node B
     * poison later cached reads for node A while A stayed selected.
     */
    async getNodeData(
      nodeId: number,
      useCache = true,
      includeOutput = false,
    ): Promise<NodeData | null> {
      const flowStore = useFlowStore();
      const flowId = flowStore.flowId;

      if (
        useCache &&
        this.nodeData &&
        Number(this.nodeData.node_id) === nodeId &&
        this.nodeDataFlowId === flowId
      ) {
        this.isLoaded = true;
        return this.nodeData;
      }

      try {
        console.log("Getting node data");
        const data = await NodeApi.getNodeData(flowId, nodeId, includeOutput);
        this.nodeData = data;
        this.nodeDataFlowId = flowId;
        this.isLoaded = true;
        this.nodeExists = true;
        return this.nodeData;
      } catch (error) {
        console.error("Error fetching node data:", error);
        this.nodeData = null;
        this.nodeDataFlowId = -1;
        this.isLoaded = false;
        this.nodeExists = false;
        return null;
      }
    },

    // Settings-open fast path: fetches without input schemas so the custom-node
    // drawer renders before upstream schema prediction runs. Always fetches and
    // writes the store's single nodeData slot so it stays pointed at the current
    // node — but until the follow-up full fetch lands, main_input is unset, so
    // cached readers may only rely on fields the light payload carries
    // (e.g. setting_input).
    async getNodeDataLight(nodeId: number): Promise<NodeData | null> {
      const flowStore = useFlowStore();
      const flowId = flowStore.flowId;

      try {
        const data = await NodeApi.getNodeData(flowId, nodeId, false, false);
        this.nodeData = data;
        this.nodeDataFlowId = flowId;
        this.isLoaded = true;
        this.nodeExists = true;
        return this.nodeData;
      } catch (error) {
        console.error("Error fetching node data:", error);
        this.nodeData = null;
        this.nodeDataFlowId = -1;
        this.isLoaded = false;
        this.nodeExists = false;
        return null;
      }
    },

    async reloadCurrentNodeData(): Promise<NodeData | null> {
      return this.getNodeData(this.nodeId, false);
    },

    getCurrentNodeData(): NodeData | null {
      return this.nodeData;
    },

    async getTableExample(
      flowId: number,
      nodeId: number,
      outputHandle?: string,
    ): Promise<TableExample | null> {
      try {
        return await NodeApi.getTableExample(flowId, nodeId, outputHandle);
      } catch (error) {
        console.error("Error fetching table example:", error);
        return null;
      }
    },

    // ========== Node ID Management ==========
    setFlowIdAndNodeId(flowId: number, nodeId: number) {
      const flowStore = useFlowStore();

      if (this.nodeId === nodeId && flowStore.flowId === flowId) {
        return;
      }

      console.log("Automatically pushing the node data");
      if (flowStore.flowId !== flowId) {
        flowStore.setFlowId(flowId);
      }
      this.nodeId = nodeId;
    },

    doReset() {
      this.isLoaded = false;
    },

    // ========== Node Descriptions ==========
    initializeDescriptionCache(flowId: number): void {
      if (!this.nodeDescriptions[flowId]) {
        this.nodeDescriptions[flowId] = {};
      }
    },

    cacheNodeDescriptionDict(
      flowId: number,
      nodeId: number,
      description: string,
      isAutoGenerated = false,
    ): void {
      this.initializeDescriptionCache(flowId);
      this.nodeDescriptions[flowId][nodeId] = { description, is_auto_generated: isAutoGenerated };
      if (
        this.nodeData &&
        this.nodeDataFlowId === flowId &&
        this.nodeData.node_id === nodeId &&
        this.nodeData.setting_input
      ) {
        this.nodeData.setting_input.description = isAutoGenerated ? "" : description;
      }
    },

    // Seeded from /flow_data/v2 before nodes mount so NodeWrapper reads hit the cache.
    seedNodeDescriptions(flowId: number, nodeInputs: NodeInput[]): void {
      this.nodeDescriptions[flowId] = {};
      for (const input of nodeInputs) {
        if (input.description === undefined) continue;
        this.cacheNodeDescriptionDict(
          flowId,
          input.id,
          input.description,
          input.is_auto_generated ?? true,
        );
      }
    },

    clearNodeDescriptionCache(flowId: number, nodeId: number): void {
      if (this.nodeDescriptions[flowId] && this.nodeDescriptions[flowId][nodeId]) {
        delete this.nodeDescriptions[flowId][nodeId];
      }
    },

    clearFlowDescriptionCache(flowId: number): void {
      if (this.nodeDescriptions[flowId]) {
        delete this.nodeDescriptions[flowId];
      }
    },

    clearAllDescriptionCaches(): void {
      this.nodeDescriptions = {};
    },

    async getNodeDescription(nodeId: number, forceRefresh = false): Promise<string> {
      const flowStore = useFlowStore();
      this.initializeDescriptionCache(flowStore.flowId);

      const cached = this.nodeDescriptions[flowStore.flowId]?.[nodeId];
      if (!forceRefresh && cached) {
        return cached.description;
      }

      try {
        const response = await NodeApi.getNodeDescription(flowStore.flowId, nodeId);
        this.cacheNodeDescriptionDict(
          flowStore.flowId,
          nodeId,
          response.description,
          response.is_auto_generated,
        );
        return response.description;
      } catch (error) {
        console.info("Error fetching node description:", error);
        if (cached) {
          console.warn("Using cached description due to API error");
          return cached.description;
        }
        return "";
      }
    },

    async setNodeDescription(nodeId: number, description: string): Promise<void> {
      const flowStore = useFlowStore();

      try {
        this.cacheNodeDescriptionDict(flowStore.flowId, nodeId, description, false);
        const result = await NodeApi.setNodeDescription(flowStore.flowId, nodeId, description);

        if (result?.success) {
          this.noteSettingsFingerprint(nodeId, result.settings_fingerprint);
          useEditorStore().bumpGraphVersion();
        } else {
          console.warn("Unexpected response:", result);
        }
      } catch (error: any) {
        if (error.response) {
          console.error("API error:", error.response.data.message);
        } else if (error.request) {
          console.error("The request was made but no response was received");
        } else {
          console.error("Error", error.message);
        }
        throw error;
      }
    },

    updateNodeDescription(nodeId: number, description: string) {
      const flowStore = useFlowStore();
      this.cacheNodeDescriptionDict(flowStore.flowId, nodeId, description, false);
    },

    // ========== Node References ==========
    initializeReferenceCache(flowId: number): void {
      if (!this.nodeReferences[flowId]) {
        this.nodeReferences[flowId] = {};
      }
    },

    cacheNodeReferenceDict(flowId: number, nodeId: number, reference: string): void {
      this.initializeReferenceCache(flowId);
      this.nodeReferences[flowId][nodeId] = reference;
      if (
        this.nodeData &&
        this.nodeDataFlowId === flowId &&
        this.nodeData.node_id === nodeId &&
        this.nodeData.setting_input
      ) {
        this.nodeData.setting_input.node_reference = reference;
      }
    },

    clearNodeReferenceCache(flowId: number, nodeId: number): void {
      if (this.nodeReferences[flowId] && this.nodeReferences[flowId][nodeId]) {
        delete this.nodeReferences[flowId][nodeId];
      }
    },

    clearFlowReferenceCache(flowId: number): void {
      if (this.nodeReferences[flowId]) {
        delete this.nodeReferences[flowId];
      }
    },

    clearAllReferenceCaches(): void {
      this.nodeReferences = {};
    },

    async getNodeReference(nodeId: number, forceRefresh = false): Promise<string> {
      const flowStore = useFlowStore();
      this.initializeReferenceCache(flowStore.flowId);

      if (!forceRefresh && this.nodeReferences[flowStore.flowId]?.[nodeId]) {
        return this.nodeReferences[flowStore.flowId][nodeId];
      }

      try {
        const reference = await NodeApi.getNodeReference(flowStore.flowId, nodeId);
        this.cacheNodeReferenceDict(flowStore.flowId, nodeId, reference);
        return reference;
      } catch (error) {
        console.info("Error fetching node reference:", error);
        if (this.nodeReferences[flowStore.flowId]?.[nodeId]) {
          console.warn("Using cached reference due to API error");
          return this.nodeReferences[flowStore.flowId][nodeId];
        }
        return "";
      }
    },

    async setNodeReference(nodeId: number, reference: string): Promise<void> {
      const flowStore = useFlowStore();
      const editorStore = useEditorStore();

      try {
        this.cacheNodeReferenceDict(flowStore.flowId, nodeId, reference);
        const result = await NodeApi.setNodeReference(flowStore.flowId, nodeId, reference);

        if (result?.success) {
          this.noteSettingsFingerprint(nodeId, result.settings_fingerprint);
          editorStore.bumpGraphVersion();
          const vf = flowStore.vueFlowInstance;
          if (vf) {
            const node = vf.findNode(String(nodeId));
            if (node?.data) {
              node.data.nodeReference = reference;
            }
            if (editorStore.showEdgeLabels) {
              const nodeIdStr = String(nodeId);
              for (const edge of vf.getEdges.value) {
                if (edge.source === nodeIdStr) {
                  // Prefer output handle label for multi-output nodes
                  if (node?.data?.outputs && edge.sourceHandle) {
                    const output = (node.data.outputs as NodeHandle[]).find(
                      (o) => o.id === edge.sourceHandle,
                    );
                    if (output?.label) {
                      edge.label = output.label;
                      continue;
                    }
                  }
                  edge.label = reference || `df_${nodeId}`;
                }
              }
            }
          }
        } else {
          console.warn("Unexpected response:", result);
        }
      } catch (error: unknown) {
        if (error instanceof Error && "response" in error) {
          const axiosErr = error as {
            response?: { data?: { message?: string; detail?: string } };
            request?: unknown;
          };
          if (axiosErr.response) {
            console.error(
              "API error:",
              axiosErr.response.data?.message || axiosErr.response.data?.detail,
            );
            throw new Error(axiosErr.response.data?.detail || "Failed to update reference");
          } else if (axiosErr.request) {
            console.error("The request was made but no response was received");
          }
        }
        console.error("Error", error instanceof Error ? error.message : String(error));
        throw error;
      }
    },

    async validateNodeReference(
      nodeId: number,
      reference: string,
    ): Promise<{ valid: boolean; error: string | null }> {
      const flowStore = useFlowStore();
      try {
        return await NodeApi.validateNodeReference(flowStore.flowId, nodeId, reference);
      } catch (error) {
        console.error("Error validating node reference:", error);
        return { valid: false, error: "Failed to validate reference" };
      }
    },

    updateNodeReference(nodeId: number, reference: string) {
      const flowStore = useFlowStore();
      this.cacheNodeReferenceDict(flowStore.flowId, nodeId, reference);
    },

    // ========== Node Settings Updates ==========
    async refreshAutoGeneratedDescription(nodeId: number): Promise<void> {
      const flowStore = useFlowStore();
      const cached = this.nodeDescriptions[flowStore.flowId]?.[nodeId];
      if (!cached || cached.is_auto_generated) {
        await this.getNodeDescription(nodeId, true);
      }
    },

    // Settings saves never send positions: the server keeps pos_x/pos_y/group_id of the live node.
    async updateSettingsDirectly(inputData: any): Promise<OperationResponse> {
      const flowStore = useFlowStore();

      try {
        const node = flowStore.vueFlowInstance?.findNode(String(inputData.node_id)) as Node;
        const response = await NodeApi.updateSettingsDirectly(
          node.data.nodeTemplate.item,
          inputData,
        );
        this.noteSettingsSaved(
          Number(inputData.flow_id ?? flowStore.flowId),
          inputData.node_id,
          response.settings_fingerprint,
        );
        useEditorStore().bumpGraphVersion();
        flowStore.fetchSettingsValidation();

        this.refreshAutoGeneratedDescription(inputData.node_id);

        return response;
      } catch (error: any) {
        console.error("Error updating settings directly:", error.response?.data);
        throw error;
      }
    },

    async updateUserDefinedSettings(
      inputData: any,
      options?: { expectedFingerprint?: string },
    ): Promise<OperationResponse> {
      const flowStore = useFlowStore();

      try {
        const node = flowStore.vueFlowInstance?.findNode(String(inputData.value.node_id)) as Node;
        const nodeType = node.data.nodeTemplate.item;
        const response = await NodeApi.updateUserDefinedSettings(
          nodeType,
          inputData.value,
          options?.expectedFingerprint,
        );
        this.noteSettingsSaved(
          Number(inputData.value.flow_id ?? flowStore.flowId),
          inputData.value.node_id,
          response.settings_fingerprint,
        );
        useEditorStore().bumpGraphVersion();
        flowStore.fetchSettingsValidation();

        this.refreshAutoGeneratedDescription(inputData.value.node_id);

        return response;
      } catch (error: any) {
        console.error("Error updating settings:", error.response?.data);
        throw error;
      }
    },

    /**
     * Save a node's settings. With `batch`, the save and the batch's operations are one
     * atomic step (e.g. a settings change plus the edges it invalidates). With
     * `expectedFingerprint` core refuses the save (409) when the node's settings moved since.
     */
    async updateSettings(
      inputData: any,
      inputNodeType?: string,
      batch?: { label: string; operations: GraphOperation[] },
      options?: { expectedFingerprint?: string },
    ): Promise<OperationResponse> {
      const flowStore = useFlowStore();

      try {
        const node = flowStore.vueFlowInstance?.findNode(String(inputData.value.node_id)) as Node;
        const nodeType = inputNodeType ?? node.data.nodeTemplate.item;

        const response = batch
          ? await FlowApi.applyOperations(Number(inputData.value.flow_id), batch.label, [
              {
                op: "update_settings",
                node_type: nodeType,
                settings: withExpectation(inputData.value, options?.expectedFingerprint),
              },
              ...batch.operations,
            ])
          : await NodeApi.updateSettingsDirectly(
              nodeType,
              inputData.value,
              options?.expectedFingerprint,
            );
        this.noteSettingsSaved(
          Number(inputData.value.flow_id ?? flowStore.flowId),
          inputData.value.node_id,
          response.settings_fingerprint,
        );
        useEditorStore().bumpGraphVersion();
        flowStore.fetchSettingsValidation();

        this.refreshAutoGeneratedDescription(inputData.value.node_id);

        return response;
      } catch (error: any) {
        console.error("Error updating settings:", error.response?.data);
        throw error;
      }
    },

    /**
     * A save of this node's settings landed: the cached node data now expects the fingerprint core
     * handed back, so the drawer's next save in the same session is checked against that, not the
     * one it loaded with. No fingerprint in the response (a batch over several nodes) drops the
     * expectation: the next save is unconditional, as before.
     */
    noteSettingsFingerprint(nodeId: number | string, fingerprint: string | null | undefined): void {
      if (!this.nodeData || Number(this.nodeData.node_id) !== Number(nodeId)) return;
      this.nodeData.settings_fingerprint = fingerprint ?? null;
    },

    /** A settings save landed (not a description): the last run no longer covers a changed node. */
    noteSettingsSaved(
      flowId: number,
      nodeId: number | string,
      fingerprint: string | null | undefined,
    ): void {
      const known = !!this.nodeData && Number(this.nodeData.node_id) === Number(nodeId);
      const before = known ? this.nodeData?.settings_fingerprint : null;
      // Without two fingerprints to compare, a save counts as a change.
      if (!fingerprint || fingerprint !== before) useResultsStore().settingsChanged[flowId] = true;
      this.noteSettingsFingerprint(nodeId, fingerprint);
    },

    // ========== Expressions ==========
    async fetchExpressionsOverview(): Promise<ExpressionsOverview[]> {
      try {
        const expressions = await ExpressionsApi.getExpressionsOverview();
        this.allExpressions = expressions;
        return this.allExpressions;
      } catch (error) {
        console.error("Error fetching expressions overview:", error);
        return [];
      }
    },

    async getExpressionsOverview(): Promise<ExpressionsOverview[]> {
      if (this.allExpressions) {
        return this.allExpressions;
      } else {
        return await this.fetchExpressionsOverview();
      }
    },

    // ========== Utilities ==========
    getDataTypes() {
      return this.dataTypes;
    },

    getSizeDataPreview() {
      return this.sizeDataPreview;
    },

    setSizeDataPreview(newHeight: number) {
      this.sizeDataPreview = newHeight;
    },

    getEditorNodeData() {
      const flowStore = useFlowStore();
      if (this.nodeId) {
        return flowStore.vueFlowInstance?.findNode(String(this.nodeId));
      }
      return null;
    },

    // ========== Backward Compatibility Actions (Proxy to other stores) ==========
    /** @deprecated Use `useFlowStore().setFlowId()` directly instead. */
    setFlowId(flowId: number) {
      const flowStore = useFlowStore();
      flowStore.setFlowId(flowId);
    },

    /** @deprecated Use `useFlowStore().setVueFlowInstance()` directly instead. */
    setVueFlowInstance(vueFlowInstance: any) {
      const flowStore = useFlowStore();
      flowStore.setVueFlowInstance(vueFlowInstance);
    },

    /** @deprecated Use `useFlowStore().getVueFlowInstance()` directly instead. */
    getVueFlowInstance() {
      const flowStore = useFlowStore();
      return flowStore.getVueFlowInstance();
    },

    /** @deprecated Use `useResultsStore().setNodeResult()` directly instead. */
    setNodeResult(nodeId: number, result: any) {
      const flowStore = useFlowStore();
      const resultsStore = useResultsStore();
      resultsStore.setNodeResult(flowStore.flowId, nodeId, result);
    },

    /** @deprecated Use `useResultsStore().getNodeResult()` directly instead. */
    getNodeResult(nodeId: number) {
      const flowStore = useFlowStore();
      const resultsStore = useResultsStore();
      return resultsStore.getNodeResult(flowStore.flowId, nodeId);
    },

    /** @deprecated Use `useResultsStore().clearFlowResults(flowId)` directly instead. */
    resetNodeResult() {
      const resultsStore = useResultsStore();
      resultsStore.clearFlowResults(this.flow_id);
    },

    /** @deprecated Use `useResultsStore().forgetReports(flowId)` directly instead. */
    clearFlowResults(flowId: number) {
      const resultsStore = useResultsStore();
      resultsStore.forgetReports(flowId);
    },

    /** @deprecated Use `useResultsStore().setNodeValidation()` directly instead. */
    setNodeValidation(nodeId: number | string, nodeValidationInput: any) {
      const flowStore = useFlowStore();
      const resultsStore = useResultsStore();
      resultsStore.setNodeValidation(flowStore.flowId, nodeId, nodeValidationInput);
    },

    /** @deprecated Use `useResultsStore().resetNodeValidation()` directly instead. */
    resetNodeValidation() {
      const resultsStore = useResultsStore();
      resultsStore.resetNodeValidation();
    },

    /** @deprecated Use `useResultsStore().getNodeValidation()` directly instead. */
    getNodeValidation(nodeId: number) {
      const flowStore = useFlowStore();
      const resultsStore = useResultsStore();
      return resultsStore.getNodeValidation(flowStore.flowId, nodeId);
    },

    /** @deprecated Use `useResultsStore().insertRunResult()` directly instead. */
    insertRunResult(runResult: any) {
      const resultsStore = useResultsStore();
      resultsStore.insertRunResult(runResult);
    },

    /** @deprecated Use `useResultsStore().resetRunResults()` directly instead. */
    resetRunResults() {
      const resultsStore = useResultsStore();
      resultsStore.resetRunResults();
    },

    /** @deprecated Use `useResultsStore().getRunResult()` directly instead. */
    getRunResult(flowId: number) {
      const resultsStore = useResultsStore();
      return resultsStore.getRunResult(flowId);
    },

    /** @deprecated Use `useEditorStore().openDrawer()` directly instead. */
    openDrawer(component: any, nodeTitleInfo: any, props: Record<string, any> = {}) {
      const editorStore = useEditorStore();
      editorStore.openDrawer(component, nodeTitleInfo, props);
    },

    /** @deprecated Use `useEditorStore().closeDrawer()` directly instead. */
    closeDrawer() {
      const editorStore = useEditorStore();
      editorStore.closeDrawer();
      this.nodeId = -1;
    },

    /** @deprecated Use `useEditorStore().toggleDrawer()` directly instead. */
    toggleDrawer() {
      const editorStore = useEditorStore();
      editorStore.toggleDrawer();
    },

    /** @deprecated Use `useEditorStore().pushNodeData()` directly instead. */
    pushNodeData() {
      const editorStore = useEditorStore();
      editorStore.pushNodeData();
    },

    /** @deprecated Use `useEditorStore().executeDrawCloseFunction()` directly instead. */
    executeDrawCloseFunction() {
      const editorStore = useEditorStore();
      return editorStore.executeDrawCloseFunction();
    },

    /** @deprecated Use `useEditorStore().clearCloseFunction()` directly instead. */
    clearCloseFunction() {
      const editorStore = useEditorStore();
      editorStore.clearCloseFunction();
    },

    /** @deprecated Use `useEditorStore().toggleCodeGenerator()` directly instead. */
    toggleCodeGenerator() {
      const editorStore = useEditorStore();
      editorStore.toggleCodeGenerator();
    },

    /** @deprecated Use `useEditorStore().setCodeGeneratorVisibility()` directly instead. */
    setCodeGeneratorVisibility(visible: boolean) {
      const editorStore = useEditorStore();
      editorStore.setCodeGeneratorVisibility(visible);
    },

    /** @deprecated Use `useEditorStore().showLogViewer()` directly instead. */
    showLogViewer() {
      const editorStore = useEditorStore();
      editorStore.showLogViewer();
    },

    /** @deprecated Use `useEditorStore().hideLogViewer()` directly instead. */
    hideLogViewer() {
      const editorStore = useEditorStore();
      editorStore.hideLogViewer();
    },

    /** @deprecated Use `useEditorStore().toggleLogViewer()` directly instead. */
    toggleLogViewer() {
      const editorStore = useEditorStore();
      editorStore.toggleLogViewer();
    },

    /** @deprecated Use `useEditorStore().setInputCode()` directly instead. */
    setInputCode(newCode: string) {
      const editorStore = useEditorStore();
      editorStore.setInputCode(newCode);
    },

    /** @deprecated Use `useEditorStore().setInitialEditorData()` directly instead. */
    setInitialEditorData(editorDataString: string) {
      const editorStore = useEditorStore();
      editorStore.setInitialEditorData(editorDataString);
    },

    /** @deprecated Use `useEditorStore().getInitialEditorData()` directly instead. */
    getInitialEditorData() {
      const editorStore = useEditorStore();
      return editorStore.getInitialEditorData();
    },
  },
});
