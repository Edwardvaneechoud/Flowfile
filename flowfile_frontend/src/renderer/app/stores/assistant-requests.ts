// What the assistant's stores share around a request: the line a failure shows.
import { AiDisabledError } from "../api/ai.api";
import { aiErrorText } from "../features/ai/frame/aiError";
import { useAiSettingsStore } from "./ai-settings-store";

/** Core's sentence for a failed request, or `fallback`; null when AI is switched off, which sets the shared flag. */
export function failureLine(err: unknown, fallback: string): string | null {
  if (err instanceof AiDisabledError) {
    useAiSettingsStore().aiDisabled = true;
    return null;
  }
  return aiErrorText(err, fallback);
}
