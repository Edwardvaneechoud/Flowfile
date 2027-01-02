// Flow API Service - Handles all flow-related HTTP requests
import axios from "../services/axios.config";
import type {
  FlowSettings,
  RunInformation,
  VueFlowInput,
  LocalFileInfo,
  NodeConnection,
  NodePromise,
  InputNameInfo,
  HistoryState,
  UndoRedoResult,
  OperationResponse,
  FlowArtifactData,
  FlowSettingsValidation,
  PlacementPreview,
  CreateGroupRequest,
  UpdateGroupRequest,
  UpdateLayoutRequest,
  GroupOperationResponse,
  CreateCommentRequest,
  UpdateCommentRequest,
  CommentOperationResponse,
  GraphOperation,
} from "../types";

export class FlowApi {
  // Flow CRUD Operations

  /**
   * Get all active flow sessions
   */
  static async getAllFlows(): Promise<FlowSettings[]> {
    const response = await axios.get<FlowSettings[]>("/active_flowfile_sessions/", {
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Get flow data (nodes and edges) for a specific flow
   */
  static async getFlowData(flowId: number): Promise<VueFlowInput> {
    const response = await axios.get<VueFlowInput>("/flow_data/v2", {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Get flow settings for a specific flow
   */
  static async getFlowSettings(flowId: number): Promise<FlowSettings | null> {
    try {
      const response = await axios.get<FlowSettings>("/editor/flow", {
        headers: { accept: "application/json" },
        params: { flow_id: flowId },
        validateStatus: (status) => status === 200 || status === 404,
      });

      if (response.status === 200) {
        return response.data;
      }
      return null;
    } catch (error) {
      return null;
    }
  }

  /**
   * Update flow settings
   */
  static async updateFlowSettings(flowSettings: FlowSettings): Promise<null> {
    const response = await axios.post("/flow_settings", flowSettings, {
      headers: { accept: "application/json" },
    });
    if (response.status === 200) {
      return null;
    }
    throw Error("Error updating flow settings");
  }

  /**
   * Create a new flow.
   *
   * `registerInCatalog` and `persist` are independent: the first controls the
   * FlowRegistration row, the second whether the YAML is written immediately.
   */
  static async createFlow(
    flowPath: string | null = null,
    name: string | null = null,
    namespaceId: number | null = null,
    registerInCatalog = true,
    persist = true,
  ): Promise<number> {
    const response = await axios.post(
      "/editor/create_flow/",
      {},
      {
        headers: { accept: "application/json" },
        params: {
          flow_path: flowPath,
          name: name,
          namespace_id: namespaceId,
          register_in_catalog: registerInCatalog,
          persist: persist,
        },
      },
    );
    if (response.status === 200) {
      return response.data;
    }
    throw Error("Error creating flow");
  }

  /**
   * Rename a flow (catalog registration + in-memory session name)
   */
  static async renameFlow(flowId: number, name: string): Promise<FlowSettings> {
    const response = await axios.post<FlowSettings>(
      "/editor/rename_flow/",
      { flow_id: flowId, name },
      { headers: { accept: "application/json" } },
    );
    return response.data;
  }

  /** Set the open flow's description, as one undo step; nothing is saved. An empty text clears it. */
  static async setFlowDescription(flowId: number, description: string): Promise<FlowSettings> {
    const response = await axios.post<FlowSettings>(
      "/editor/flow_description/",
      { flow_id: flowId, description },
      { headers: { accept: "application/json" } },
    );
    return response.data;
  }

  /**
   * Close a flow
   */
  static async closeFlow(flowId: number): Promise<any> {
    const response = await axios.post(
      "/editor/close_flow/",
      {},
      {
        params: { flow_id: flowId },
        headers: { accept: "application/json" },
      },
    );
    return response.data;
  }

  /**
   * Import a saved flow from file path
   */
  static async importFlow(flowPath: string): Promise<number> {
    const response = await axios.get("/import_flow/", {
      params: { flow_path: flowPath },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Get list of saved flow files
   */
  static async getSavedFlows(): Promise<LocalFileInfo[]> {
    const response = await axios.get<LocalFileInfo[]>("/files/available_flow_files", {
      headers: { accept: "application/json" },
    });
    if (response.status === 200) {
      return response.data;
    }
    throw Error("Error fetching flow data");
  }

  // Flow Execution Operations

  /**
   * Run the entire flow
   */
  static async runFlow(flowId: number): Promise<void> {
    await axios.post("/flow/run/", null, {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
  }

  /**
   * Cancel flow execution
   */
  static async cancelFlow(flowId: number): Promise<void> {
    await axios.post("/flow/cancel/", null, {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
  }

  /**
   * Get run status for a flow
   */
  static async getRunStatus(flowId: number): Promise<RunInformation> {
    const response = await axios.get<RunInformation>("/flow/run_status/", {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Trigger data fetch for a specific node
   */
  static async triggerNodeFetch(flowId: number, nodeId: number): Promise<void> {
    await axios.post("/node/trigger_fetch_data", null, {
      params: {
        flow_id: flowId,
        node_id: nodeId,
      },
      headers: { accept: "application/json" },
    });
  }

  // Node Operations within Flow

  /**
   * Insert a new node into the flow
   */
  static async insertNode(
    flowId: number,
    nodeId: number,
    nodeType: string,
    posX = 0,
    posY = 0,
  ): Promise<OperationResponse> {
    const response = await axios.post<OperationResponse>(
      "editor/add_node/",
      {},
      {
        params: {
          flow_id: flowId,
          node_id: nodeId,
          node_type: nodeType,
          pos_x: posX,
          pos_y: posY,
        },
        headers: { accept: "application/json" },
      },
    );
    return response.data;
  }

  /**
   * Copy a node from one flow to another
   */
  static async copyNode(
    nodeIdToCopyFrom: number,
    flowIdToCopyFrom: number,
    nodePromise: NodePromise,
  ): Promise<OperationResponse> {
    const response = await axios.post<OperationResponse>("editor/copy_node", nodePromise, {
      params: {
        node_id_to_copy_from: nodeIdToCopyFrom,
        flow_id_to_copy_from: flowIdToCopyFrom,
      },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Connect two nodes
   */
  static async connectNode(
    flowId: number,
    nodeConnection: NodeConnection,
  ): Promise<OperationResponse> {
    const response = await axios.post<OperationResponse>("/editor/connect_node/", nodeConnection, {
      headers: {
        "Content-Type": "application/json",
        accept: "application/json",
      },
      params: { flow_id: flowId },
    });
    return response.data;
  }

  // Node Group Operations (visual containers; organizational only)

  /** Create a visual group around a set of nodes. Returns the server-assigned group. */
  static async createGroup(
    flowId: number,
    request: CreateGroupRequest,
  ): Promise<GroupOperationResponse> {
    const response = await axios.post<GroupOperationResponse>("/editor/create_group/", request, {
      params: { flow_id: flowId },
      headers: { "Content-Type": "application/json", accept: "application/json" },
    });
    return response.data;
  }

  /** Rename / recolor / move / resize a group box. */
  static async updateGroup(
    flowId: number,
    groupId: number,
    request: UpdateGroupRequest,
  ): Promise<GroupOperationResponse> {
    const response = await axios.post<GroupOperationResponse>("/editor/update_group/", request, {
      params: { flow_id: flowId, group_id: groupId },
      headers: { "Content-Type": "application/json", accept: "application/json" },
    });
    return response.data;
  }

  /** Delete (ungroup) a group box. Member nodes are kept. */
  static async deleteGroup(flowId: number, groupId: number): Promise<OperationResponse> {
    const response = await axios.post<OperationResponse>(
      "/editor/delete_group/",
      {},
      {
        params: { flow_id: flowId, group_id: groupId },
        headers: { accept: "application/json" },
      },
    );
    return response.data;
  }

  /** Add nodes to an existing group. */
  static async addNodesToGroup(
    flowId: number,
    groupId: number,
    nodeIds: number[],
  ): Promise<GroupOperationResponse> {
    const response = await axios.post<GroupOperationResponse>(
      "/editor/group/add_nodes/",
      { node_ids: nodeIds },
      {
        params: { flow_id: flowId, group_id: groupId },
        headers: { "Content-Type": "application/json", accept: "application/json" },
      },
    );
    return response.data;
  }

  /** Remove nodes from their group (a group emptied this way is pruned). */
  static async removeNodesFromGroup(flowId: number, nodeIds: number[]): Promise<OperationResponse> {
    const response = await axios.post<OperationResponse>(
      "/editor/group/remove_nodes/",
      { node_ids: nodeIds },
      {
        params: { flow_id: flowId },
        headers: { "Content-Type": "application/json", accept: "application/json" },
      },
    );
    return response.data;
  }

  // Canvas Comment Operations (free text notes; organizational only)

  /** Create a canvas comment. Returns the server-assigned comment. */
  static async createComment(
    flowId: number,
    request: CreateCommentRequest,
  ): Promise<CommentOperationResponse> {
    const response = await axios.post<CommentOperationResponse>(
      "/editor/create_comment/",
      request,
      {
        params: { flow_id: flowId },
        headers: { "Content-Type": "application/json", accept: "application/json" },
      },
    );
    return response.data;
  }

  /** Edit, move or resize a canvas comment. */
  static async updateComment(
    flowId: number,
    commentId: number,
    request: UpdateCommentRequest,
  ): Promise<CommentOperationResponse> {
    const response = await axios.post<CommentOperationResponse>(
      "/editor/update_comment/",
      request,
      {
        params: { flow_id: flowId, comment_id: commentId },
        headers: { "Content-Type": "application/json", accept: "application/json" },
      },
    );
    return response.data;
  }

  /** Persist dragged node positions, group bounds and/or comment bounds (one drag-end -> one call). */
  static async updateLayout(
    flowId: number,
    request: UpdateLayoutRequest,
    mutationSlot?: number,
  ): Promise<OperationResponse> {
    const response = await axios.post<OperationResponse>("/editor/update_layout/", request, {
      params: { flow_id: flowId },
      headers: { "Content-Type": "application/json", accept: "application/json" },
      mutationSlot,
    });
    return response.data;
  }

  /** Apply one gesture's primitive operations atomically: all or nothing, one undo step. */
  static async applyOperations(
    flowId: number,
    label: string,
    operations: GraphOperation[],
    mutationSlot?: number,
  ): Promise<OperationResponse> {
    const response = await axios.post<OperationResponse>(
      "/editor/apply_operations/",
      { flow_id: flowId, label, operations },
      {
        headers: { "Content-Type": "application/json", accept: "application/json" },
        mutationSlot,
      },
    );
    return response.data;
  }

  // History/Undo-Redo Operations

  /**
   * Undo the last action on the flow graph
   */
  static async undo(flowId: number): Promise<UndoRedoResult> {
    const response = await axios.post<UndoRedoResult>("/editor/undo/", null, {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Redo the last undone action on the flow graph
   */
  static async redo(flowId: number): Promise<UndoRedoResult> {
    const response = await axios.post<UndoRedoResult>("/editor/redo/", null, {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Get the current state of the history system for a flow
   */
  static async getHistoryStatus(flowId: number): Promise<HistoryState> {
    const response = await axios.get<HistoryState>("/editor/history_status/", {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  // Artifact Operations

  /**
   * Get artifact visualization data for a flow (badges, edges)
   */
  static async getArtifacts(flowId: number): Promise<FlowArtifactData> {
    const response = await axios.get<FlowArtifactData>("/flow/artifacts", {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Get the backend's conservative settings validation (missing column references) for a flow.
   */
  static async getSettingsValidation(flowId: number): Promise<FlowSettingsValidation> {
    const response = await axios.get<FlowSettingsValidation>("/flow/settings_validation", {
      params: { flow_id: flowId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Preview cached capabilities by default; explicitly probe cold backends off the fast preview path.
   */
  static async getPlacement(flowId: number, probe = false): Promise<PlacementPreview> {
    const response = await axios.get<PlacementPreview>("/flow/placement", {
      params: { flow_id: flowId, probe },
      headers: { accept: "application/json" },
    });
    return response.data;
  }

  /**
   * Get the transitive upstream node IDs for a given node in a flow.
   * Used to filter which artifacts are reachable via the DAG.
   */
  static async getNodeUpstreamIds(flowId: number, nodeId: number): Promise<number[]> {
    const response = await axios.get<{ upstream_node_ids: number[] }>("/flow/node_upstream_ids", {
      params: { flow_id: flowId, node_id: nodeId },
      headers: { accept: "application/json" },
    });
    return response.data.upstream_node_ids;
  }

  /**
   * Get the named input keys available for a kernel node.
   * Each entry has: name, source_node_id, source_node_type.
   */
  static async getNodeInputNames(flowId: number, nodeId: number): Promise<InputNameInfo[]> {
    const response = await axios.get("/node/input_names", {
      params: { flow_id: flowId, node_id: nodeId },
      headers: { accept: "application/json" },
    });
    return response.data;
  }
}
