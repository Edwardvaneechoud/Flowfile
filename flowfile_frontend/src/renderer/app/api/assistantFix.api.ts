// "Explain and fix" (core's assistant/build_routes.py): the explanation of a flow's failed run, kept as a task,
// and the body that starts the staged agent on the failing node.
import axios from "../services/axios.config";
import type { AssistantTask } from "./assistant.api";

export interface FixRunBody {
  flow_id: number;
  node_id: number | null;
  provider: string;
  model: string | null;
}

/** What `POST /ai/agent/start` takes for the fix, besides the flow and the provider. */
export interface FixRunAgent {
  surface: "agent_staged";
  prompt: string;
  selected_node_ids: number[];
  skip_plan: boolean;
}

export interface FixRunResult {
  task: AssistantTask;
  agent: FixRunAgent | null;
}

export class AssistantFixApi {
  static async fixRun(body: FixRunBody): Promise<FixRunResult> {
    return (await axios.post<FixRunResult>("/ai/assistant/fix_run", body)).data;
  }
}
