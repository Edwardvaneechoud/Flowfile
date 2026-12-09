// What the assistant's stores share around a request: the line a failure shows, and the verdict call.
import { AiDisabledError } from "../api/ai.api";
import { AssistantApi, type AssistantTask, type Verdict } from "../api/assistant.api";
import { detailOf } from "../utils/apiDetail";
import { useAiSettingsStore } from "./ai-settings-store";

/** Core's sentence for a failed request, or `fallback`; null when AI is switched off, which sets the shared flag. */
export function failureLine(err: unknown, fallback: string): string | null {
  if (err instanceof AiDisabledError) {
    useAiSettingsStore().aiDisabled = true;
    return null;
  }
  return detailOf(err, fallback);
}

/** Keep Right or Not right on a task: the task as judged, or the line to show when it was not kept. */
export async function judgeTask(
  id: string,
  verdict: Verdict,
  note: string | null,
): Promise<{ task: AssistantTask | null; error: string | null }> {
  try {
    return { task: await AssistantApi.verdict(id, verdict, note), error: null };
  } catch (err) {
    return { task: null, error: failureLine(err, "Your verdict could not be kept.") };
  }
}
