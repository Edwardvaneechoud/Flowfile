import type { AssistantContext } from "./types";

/** A context with no page, no flow and nothing selected: what a host shows before it knows more. */
export const emptyAssistantContext = (): AssistantContext => ({
  routeName: null,
  routePath: null,
  query: {},
  params: {},
  flowId: null,
  designerFlowId: null,
  selectedNodes: [],
  nodes: [],
  flowRunning: false,
  lastRun: null,
  closedFlows: 0,
  historyStep: null,
  nodeDraft: null,
});
