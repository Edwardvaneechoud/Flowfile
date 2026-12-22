// An assistant host for a test: a context it sets and the commands the code under test ran.
import { reactive } from "vue";
import { emptyAssistantContext } from "../features/assistant/host/emptyContext";
import type {
  AssistantCommand,
  AssistantContext,
  AssistantHost,
  NodeDraftPort,
} from "../features/assistant/host/types";

export { emptyAssistantContext };

/** A draft port that holds no draft and does nothing, but for the calls a test gives it. */
export const fakeNodeDraftPort = (calls: Partial<NodeDraftPort> = {}): NodeDraftPort => ({
  turnInput: async () => null,
  stamp: async () => null,
  apply: async () => false,
  undo: async () => false,
  forget: async () => undefined,
  startNew: async () => "none",
  copy: async () => undefined,
  ...calls,
});

/** A host whose `context` the test changes and whose `run` only records the command. */
export const fakeAssistantHost = (
  context: Partial<AssistantContext> = {},
  nodeDraft: Partial<NodeDraftPort> = {},
) => {
  const commands: AssistantCommand[] = [];
  const host: AssistantHost & { context: AssistantContext } = {
    context: reactive({ ...emptyAssistantContext(), ...context }),
    run: async (command) => {
      commands.push(command);
    },
    onFlowRekeyed: () => () => undefined,
    nodeDraft: fakeNodeDraftPort(nodeDraft),
  };
  return { host, commands };
};
