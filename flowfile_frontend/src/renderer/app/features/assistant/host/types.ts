// What the app's window tells and does for the assistant, as plain JSON another window can read.
import type { HistoryStep } from "../../../views/DesignerView/historyStep";
import type { DesignerState } from "../../../pages/nodeDesigner/designerState";
import type { AiSettingsTabKey } from "../../../views/AiSettingsView/aiSettingsTabs";
import type { ExecutionMode } from "../../../types/flow.types";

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

/** The Node Designer's draft, as the node chip and the node cards read it. */
export interface AssistantNodeDraft {
  draftId: number;
  name: string;
  /** The file the draft was opened from; null for a node not saved yet. */
  sourceFile: string | null;
  dirty: boolean;
  /** How many controls its form holds. */
  controls: number;
  /** Whether Undo AI change would still put back exactly what the last applied change replaced. */
  undoable: boolean;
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
  /** The undo or redo that ran last in the app window, on whichever flow; null before one. */
  historyStep: HistoryStep | null;
  /** The Node Designer's draft, whatever the page; null in code-only mode. */
  nodeDraft: AssistantNodeDraft | null;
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
  /** Takes back the last change of `flowId` while it is the open flow; rejects with `NOTHING_TO_UNDO`
   * when there is none, and with another sentence when it failed. */
  | { type: "undoLastChange"; flowId: number }
  /** Starts a run of `flowId` as the toolbar's Run does, while it is the Designer's flow; resolves once
   * core took the run, and rejects with a sentence when it is running already or did not start. */
  | { type: "runFlow"; flowId: number }
  /** Sets the execution mode of `flowId` while it is the Designer's flow and not running. */
  | { type: "setExecutionMode"; flowId: number; mode: ExecutionMode }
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
  /** Selects a group, or one of its controls, in the Node Designer's form. */
  | { type: "showNodeControl"; section: string; control: string | null }
  /** Shows the Node Designer's code. */
  | { type: "showNodeCode" }
  /** Opens a saved custom node in the Node Designer. */
  | { type: "openNodeFile"; fileName: string }
  /** Shows the assistant. */
  | { type: "revealAssistant" }
  /** A short result line, shown as a toast in the window showing the app. */
  | { type: "notify"; level: "success" | "warning"; message: string };

export type AssistantCommandType = AssistantCommand["type"];

/** The draft as one node turn sends it. */
export interface NodeDraftTurnInput {
  draftId: number;
  revision: number;
  /** The draft, with the Test dock's tables where the draft keeps none and the person filled one. */
  design: DesignerState;
  /** The draft's form and code as text; a reply is stale once this moved. */
  key: string;
  fileName: string | null;
  unsaved: boolean;
  selection: { section: string | null; control: string | null } | null;
  handEdits: string[];
  replaceableInputs: number[];
  replaceableSettings: string[];
  /** What the last Run test of this very draft failed with; null when it passed or the draft moved. */
  testError: string | null;
}

/** Which draft is open and what its form and code are now. */
export interface NodeDraftStamp {
  draftId: number;
  key: string;
}

/** A proposal to write into the draft it was made for. */
export interface NodeDraftChange {
  /** The chat message of the proposal's card, which Undo names again. */
  entryId: number;
  draftId: number;
  candidate: DesignerState;
  /** The draft as it was sent for this proposal. */
  sentJson: string;
  /** What lights up once applied; null lights nothing. */
  review: { controls: { section: string; control: string }[]; lines: number[] } | null;
}

/** `new`: a new node is open; `kept`: the person opened the unsaved node instead; `none`: nothing. */
export type NewNodeOutcome = "new" | "kept" | "none";

/** What node building asks of the window that holds the Node Designer. */
export interface NodeDraftPort {
  /** Null when there is no draft to build (code-only mode). */
  turnInput(handEditsSince: string | null): Promise<NodeDraftTurnInput | null>;
  stamp(): Promise<NodeDraftStamp | null>;
  /** False when the draft is no longer the one the proposal was made for. */
  apply(change: NodeDraftChange): Promise<boolean>;
  /** Takes back the change applied for `entryId`; false once the draft was edited since. */
  undo(entryId: number): Promise<boolean>;
  /** Drops what was kept for Undo and of the AI's own test data. */
  forget(): Promise<void>;
  /** Opens the Node Designer on a new node, asking first about unsaved work. */
  startNew(): Promise<NewNodeOutcome>;
  /** Opens a copy of a saved node under `name`. */
  copy(fileName: string, name: string): Promise<void>;
}

export interface AssistantHost {
  /** Reactive and read synchronously; each field is worked out only when read. */
  readonly context: Readonly<AssistantContext>;
  run(command: AssistantCommand): Promise<void>;
  /** Calls back when Save As gave a flow a new id; returns the unsubscribe. */
  onFlowRekeyed(callback: (move: FlowRekey) => void): () => void;
  /** The Node Designer's draft, in whichever window holds the designer. */
  readonly nodeDraft: NodeDraftPort;
}
