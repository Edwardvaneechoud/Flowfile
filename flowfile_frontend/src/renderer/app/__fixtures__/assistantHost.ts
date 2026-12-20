// An assistant host for a test: a context it sets and the commands the code under test ran.
import { reactive } from "vue";
import { emptyAssistantContext } from "../features/assistant/host/emptyContext";
import type {
  AssistantCommand,
  AssistantContext,
  AssistantHost,
} from "../features/assistant/host/types";

export { emptyAssistantContext };

/** A host whose `context` the test changes and whose `run` only records the command. */
export const fakeAssistantHost = (context: Partial<AssistantContext> = {}) => {
  const commands: AssistantCommand[] = [];
  const host: AssistantHost & { context: AssistantContext } = {
    context: reactive({ ...emptyAssistantContext(), ...context }),
    run: async (command) => {
      commands.push(command);
    },
    onFlowRekeyed: () => () => undefined,
    buildsNodes: false,
  };
  return { host, commands };
};
