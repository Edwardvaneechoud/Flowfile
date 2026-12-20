// What the app's window tells and does for the assistant, as plain JSON another window can read.
import type { AiSettingsTabKey } from "../../../views/AiSettingsView/aiSettingsTabs";

/** A route's query as vue-router keeps it. */
export type AssistantQuery = Record<string, string | null | (string | null)[]>;
/** A route's params as vue-router keeps them. */
export type AssistantParams = Record<string, string | string[]>;

/** A node of the canvas as a chip names it. */
export interface AssistantNodeRef {
  id: number;
  label: string | null;
}

/** A node of the open flow's canvas, with what the mentions and the diff preview read of it. */
export interface AssistantCanvasNode {
  id: number;
  label: string | null;
  /** The node type (`node.data.nodeTemplate.item`), e.g. `catalog_reader`. */
  type: string | null;
  /** The type as the palette names it (`nodeTemplate.name`). */
  typeName: string | null;
  /** The palette icon's file (`nodeTemplate.image`). */
  image: string | null;
  /** The description the canvas shows above the node. */
  description: string | null;
}

/** The last run of the flow on the Designer, as the Fix card reads it. */
export interface AssistantRunState {
  flowId: number;
  /** The run's start, which a fix is kept against. */
  startTime: string | null;
  /** The first failing node of a finished failed run, else null. */
  failedNode: { nodeId: number; label: string } | null;
}

export interface FlowRekey {
  from: number;
  to: number;
}

/** What the window showing the app shows now. */
export interface AssistantContext {
  /** The route's name; null with no routed page. */
  routeName: string | null;
  /** The route's full path; null when the window has no router (unit tests). */
  routePath: string | null;
  query: AssistantQuery;
  params: AssistantParams;
  /** The flow open in the flow store, whatever the page; null when none. */
  flowId: number | null;
  /** The flow on screen in the Designer; null on any other page. */
  designerFlowId: number | null;
  /** On the Designer: the canvas's selected nodes, then the node whose settings drawer is open. */
  selectedNodes: AssistantNodeRef[];
  /** The canvas's nodes (those of `flowId`); empty before the canvas mounts. */
  nodes: AssistantCanvasNode[];
  /** Whether the open flow is running. */
  flowRunning: boolean;
  /** The last run of the Designer's flow; null off the Designer or before a run. */
  lastRun: AssistantRunState | null;
  /** Moves each time a flow is closed elsewhere. */
  closedFlows: number;
}

/** What the assistant asks the window showing the app to do. */
export type AssistantCommand =
  /** Opens a flow in the Designer; resolves once the navigation settled. */
  | { type: "openFlow"; flowId: number }
  /** Opens the Data view on a step of the Designer's flow and fetches its rows. */
  | { type: "showAnswerStep"; flowId: number; nodeId: number }
  /** Reads the canvas again when it shows `flowId` (a change was applied to it). */
  | { type: "reloadFlow"; flowId: number }
  /** Lays the canvas out again when it shows `flowId`. */
  | { type: "resetLayout"; flowId: number }
  /** Writes a node's description on `flowId`, whichever flow the window shows by then. */
  | { type: "setNodeDescription"; flowId: number; nodeId: number; description: string }
  | { type: "openAiSettings"; tab: AiSettingsTabKey }
  | { type: "openCatalogTable"; tableId: number }
  /** The catalog page of a registered flow. */
  | { type: "openCatalogFlow"; registrationId: number }
  /** A schema's semantic model, on one table's card when `focusTableId` is set. */
  | { type: "openSemanticModel"; namespaceId: number; focusTableId: number | null }
  /** The AI dashboard builder, with the question handed through memory and these tables picked. */
  | { type: "buildDashboard"; question: string; tableIds: number[] }
  /** Shows the assistant. */
  | { type: "revealAssistant" }
  /** A short result line, shown as a toast in the window showing the app. */
  | { type: "notify"; level: "success" | "warning"; message: string };

export type AssistantCommandType = AssistantCommand["type"];

export interface AssistantHost {
  /** Reactive and read synchronously; each field is worked out only when read. */
  readonly context: Readonly<AssistantContext>;
  run(command: AssistantCommand): Promise<void>;
  /** Calls back when Save As gave a flow a new id; returns the unsubscribe. */
  onFlowRekeyed(callback: (move: FlowRekey) => void): () => void;
  /** Whether this window holds the Node Designer, so its chat can build custom nodes; the AI
   * window's stores are not the page's, so it builds none. */
  readonly buildsNodes: boolean;
}
