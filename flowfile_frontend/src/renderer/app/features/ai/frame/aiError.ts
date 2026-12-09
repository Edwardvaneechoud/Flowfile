// The one place an AI error becomes a sentence, and the test for "AI is not set up".
import { AI_DISABLED_DETAIL } from "../../../views/AiSettingsView/aiProviderTypes";

export const NOT_SET_UP_TEXT =
  "AI is not set up yet. Add a provider key, an Ollama address or the on-device model in Settings, AI.";
export const AI_OFF_TEXT =
  "AI is turned off on this server. An administrator can turn it on in Settings, AI.";

// Core's text for a provider with no key, before AI_NOT_SET_UP had a code.
const OLD_NOT_SET_UP =
  /is not configured|no ai provider configured|local model is not installed|no ai is set up/i;

interface Refusal {
  status: number | null;
  body: unknown;
}

/** The status and body of an axios error or a stream's `AiStreamHttpError`; null for anything else. */
function refusalOf(err: unknown): Refusal | null {
  if (typeof err !== "object" || err === null) return null;
  const axiosLike = err as { response?: { status?: number; data?: unknown } };
  if (axiosLike.response) {
    return { status: axiosLike.response.status ?? null, body: axiosLike.response.data };
  }
  const stream = err as { status?: unknown; detail?: unknown };
  if (typeof stream.status === "number" && typeof stream.detail === "string") {
    let detail: unknown = stream.detail;
    try {
      detail = JSON.parse(stream.detail);
    } catch {
      // A plain string detail.
    }
    const body = typeof detail === "object" && detail !== null ? detail : { detail };
    return { status: stream.status, body };
  }
  return null;
}

/** The object carrying a code word: the body itself, or its `detail`. */
function coded(body: unknown): Record<string, unknown> | null {
  if (typeof body !== "object" || body === null) return null;
  const top = body as Record<string, unknown>;
  if (typeof top.code === "string" || typeof top.error_code === "string") return top;
  const inner = top.detail;
  if (typeof inner === "object" && inner !== null && !Array.isArray(inner)) {
    return inner as Record<string, unknown>;
  }
  return null;
}

const codeOf = (body: unknown): string | null => {
  const holder = coded(body);
  const code = holder?.code ?? holder?.error_code;
  return typeof code === "string" ? code : null;
};

const detailString = (body: unknown): string | null => {
  const detail = (body as { detail?: unknown } | null)?.detail;
  return typeof detail === "string" ? detail : null;
};

const isAiOff = (err: unknown, refusal: Refusal | null): boolean =>
  (err as { name?: unknown } | null)?.name === "AiDisabledError" ||
  (refusal?.status === 503 && detailString(refusal.body) === AI_DISABLED_DETAIL);

/** Core said AI is not set up: `{localAvailable}` when it did, else null. */
export function aiNotSetUp(err: unknown): { localAvailable: boolean } | null {
  const refusal = refusalOf(err);
  if (!refusal || refusal.status !== 409) return null;
  if (codeOf(refusal.body) === "AI_NOT_SET_UP") {
    return { localAvailable: coded(refusal.body)?.local_available === true };
  }
  const old = detailString(refusal.body);
  return old !== null && OLD_NOT_SET_UP.test(old) ? { localAvailable: false } : null;
}

/** An AI request's failure in one sentence: core's own words where it sent some, never "HTTP 409: …". */
export function aiErrorText(err: unknown, fallback = "Something went wrong. Try again."): string {
  const refusal = refusalOf(err);
  if (isAiOff(err, refusal)) return AI_OFF_TEXT;
  if (aiNotSetUp(err)) return NOT_SET_UP_TEXT;
  if (refusal) {
    const detail = detailString(refusal.body);
    if (detail) return detail;
    const message = coded(refusal.body)?.message;
    if (typeof message === "string" && message) return message;
    const list = (refusal.body as { detail?: unknown } | null)?.detail;
    if (Array.isArray(list)) {
      const messages = list
        .map((entry) => (entry as { msg?: unknown })?.msg)
        .filter((msg): msg is string => typeof msg === "string");
      if (messages.length > 0) return messages.join("; ");
    }
    return fallback;
  }
  if (typeof err === "string" && err) return err;
  if ((err as { code?: unknown } | null)?.code === "ERR_NETWORK") {
    return "Flowfile's server did not answer. Check that it is running and try again.";
  }
  return fallback;
}
