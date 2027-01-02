// Which model answered, in words: the frame's footer and the places too small for a frame.
import { productName } from "../../../views/AiSettingsView/aiProviderTypes";
import {
  LOCAL_PROVIDER_ID,
  LOCAL_PROVIDER_LABEL,
} from "../../../views/AiSettingsView/localModelApi";

export interface AnsweredBy {
  provider: string | null;
  model: string | null;
}

/** "Answered by gpt-6-luna (OpenAI)", or "" when neither is known. */
export function modelLine(answeredBy: AnsweredBy | null | undefined, verb = "Answered"): string {
  const provider = answeredBy?.provider ?? null;
  const raw = answeredBy?.model ?? null;
  const name =
    raw && provider && raw.startsWith(`${provider}/`) ? raw.slice(provider.length + 1) : raw;
  const label =
    provider === LOCAL_PROVIDER_ID ? LOCAL_PROVIDER_LABEL : provider && productName(provider);
  if (name && label) return `${verb} by ${name} (${label})`;
  if (name || label) return `${verb} by ${name ?? label}`;
  return "";
}
