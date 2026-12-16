// What the assistant's stores share around a request: the line a failure shows.
import { AiDisabledError } from "../api/ai.api";
import { AI_OFF_TEXT, aiErrorText } from "../features/ai/frame/aiError";
import { useAiSettingsStore } from "./ai-settings-store";

/** Core's sentence for a failed request, or `fallback`; AI switched off also sets the shared flag. */
export function failureLine(err: unknown, fallback: string): string {
  if (err instanceof AiDisabledError) {
    useAiSettingsStore().aiDisabled = true;
    return AI_OFF_TEXT;
  }
  return aiErrorText(err, fallback);
}
