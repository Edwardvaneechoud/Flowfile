// "Paste SQL or Python" (core's assistant/build_routes.py): a pasted query or script rewritten as a flow and
// staged on the open flow or a new draft, kept as a task, for the diff preview.
import axios from "../services/axios.config";
import type { GraphDiffPayload } from "../features/ai/aiDiffTypes";
import type { AssistantTask } from "./assistant.api";

export interface PasteFlowBody {
  text: string;
  /** The open flow to stage on; null makes a new draft. */
  flow_id: number | null;
  provider: string;
  model: string | null;
}

export interface PasteFlowResult {
  task: AssistantTask;
  /** The flow the change is staged on; null when nothing was staged. */
  flow_id: number | null;
  new_flow: boolean;
  diff: GraphDiffPayload | null;
  /** What did not become a node of its own, in plain words. */
  not_translated: string[];
  code: string | null;
}

export class AssistantPasteApi {
  static async pasteFlow(body: PasteFlowBody): Promise<PasteFlowResult> {
    return (await axios.post<PasteFlowResult>("/ai/assistant/paste_flow", body)).data;
  }
}
