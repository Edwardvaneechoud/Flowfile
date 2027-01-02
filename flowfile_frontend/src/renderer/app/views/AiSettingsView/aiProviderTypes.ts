// TypeScript types mirroring the Pydantic schemas in
// flowfile_core/flowfile_core/ai/credentials.py.
//
// FE convention: camelCase fields. The api.ts layer maps to/from the
// snake_case shapes the backend exposes (matches DatabaseView/api.ts).

// "server": no key of the person's own answers, and the server offers the provider to everyone.
export type AiProviderStatus = "configured" | "server" | "env_fallback" | "unconfigured";

export type AiProviderTestStatus = "ok" | "error";

export interface AiProviderCredential {
  provider: string;
  hasKey: boolean;
  apiBase: string | null;
  defaultModel: string | null;
  // Curated model list. null or [] both mean "no curated list, use
  // defaultModel only". Order is preserved from the backend.
  models: string[] | null;
  // An administrator's row offered to everyone on a server who has no key of their own.
  forEveryone?: boolean;
  lastTestedAt: string | null;
  lastTestStatus: AiProviderTestStatus | null;
  lastTestError: string | null;
  createdAt: string | null;
  updatedAt: string | null;
}

export interface AiProvider {
  provider: string;
  supportsTools: boolean;
  supportsStreaming: boolean;
  defaultModel: string;
  surfaces: Record<string, string>;
  status: AiProviderStatus;
  credential: AiProviderCredential | null;
  // What the server's AI policy lets the provider answer with; any model when the list is empty.
  allowed?: boolean;
  allowedModels?: string[];
  // For status "server": the curated models of the provider the server offers (its default is `defaultModel`).
  servedModels?: string[];
  // The server's extension provides it to everyone, so nobody sets it up here.
  fromExtension?: boolean;
}

const PRODUCT_NAMES: Record<string, string> = {
  anthropic: "Anthropic",
  google: "Google",
  groq: "Groq",
  ollama: "Ollama",
  openai: "OpenAI",
  openrouter: "OpenRouter",
};

/** A provider's name as the product writes it. */
export const productName = (name: string): string => PRODUCT_NAMES[name] ?? name;

/** A provider's name on a page: as the product writes it where the server's extension set the policy. */
export const shownProvider = (name: string, policy: MyAiPolicy | null | undefined): string =>
  policy?.setBy ? productName(name) : name;

/** Where the server's extension set the policy: the server's own key answers, also for the one who saved it. */
export const answersEveryone = (
  provider: AiProvider,
  policy: MyAiPolicy | null | undefined,
): boolean =>
  !!policy?.setBy &&
  !provider.fromExtension &&
  provider.status === "configured" &&
  provider.credential?.forEveryone === true;

/** The default model and curated models of whichever key answers for a provider: the server's when it does. */
export const answering = (
  provider: AiProvider,
): { defaultModel: string | null; models: string[] } =>
  provider.status === "server"
    ? { defaultModel: provider.defaultModel ?? null, models: provider.servedModels ?? [] }
    : {
        defaultModel: provider.credential?.defaultModel ?? provider.defaultModel ?? null,
        models: provider.credential?.models ?? [],
      };

// Body for POST /ai/providers/{name}.
//
// Field semantics (must match credentials.ProviderCredentialInput):
// - apiKey=null     → keep existing secret untouched
// - apiKey="sk-..." → store/rotate in place
// - clearApiKey     → drop secret (mutually exclusive with apiKey, 422 if both)
// - apiBase / defaultModel: null leaves the field as-is, otherwise overwrites.
// - models=null     → keep the existing curated list untouched.
// - models=[a, b]   → replace the curated list verbatim, in order.
// - models=[]       → clear the curated list (collapses with clearModels).
// - clearModels     → null the curated list (mutually exclusive with non-empty models, 422).
export interface AiProviderCredentialInput {
  apiKey: string | null;
  clearApiKey: boolean;
  apiBase: string | null;
  defaultModel: string | null;
  models: string[] | null;
  clearModels: boolean;
  // null leaves it as it is; only an administrator of a server sets it.
  forEveryone?: boolean | null;
}

// What the server's extension says about the policy it set; core checked its shape.
export interface AiPolicyNote {
  title: string;
  note: string;
  tone: "info" | "warning";
  link: { label: string; url: string } | null;
}

// The server's AI policy as the caller is held to it (GET /ai/policy).
export interface MyAiPolicy {
  applies: boolean;
  mayUse: boolean;
  personalKeys: boolean;
  sendValues: boolean;
  providers: string[] | null;
  models: Record<string, string[]>;
  setBy: string | null;
  note?: AiPolicyNote | null;
}

// The rules an administrator sets (GET and PUT /system/ai_policy).
export interface AiPolicyRules {
  providers: string[] | null;
  models: Record<string, string[]>;
  personal_keys: boolean;
  send_values: boolean;
  groups: number[] | null;
}

export interface ServerAiPolicy {
  policy: AiPolicyRules;
  setBy: string | null;
  note: AiPolicyNote | null;
}

// One AI request as an administrator reads it (GET /system/ai_activity): never a person's words or a row.
export interface AiActivityLine {
  id: string;
  at: string | null;
  user_id: number;
  username: string | null;
  kind: string;
  provider: string | null;
  model: string | null;
  status: string;
  outcome: string | null;
  level: string | null;
  on_device: boolean;
  total_tokens: number;
  calls: number;
  sources: {
    name: string | null;
    kind: string | null;
    columns: number | null;
    rows_sampled: number | null;
    columns_kept_back: number | null;
  }[];
}

export interface AiProviderTestResult {
  ok: boolean;
  error: string | null;
}

// Server-side detail string raised by `require_ai_enabled` when the
// flag is off. The api.ts layer matches on this to convert the 503
// into a typed AiDisabledError that the view renders as a dedicated
// empty-state.
//
// Mirrors flowfile_core.ai.feature_flag.DISABLED_DETAIL byte-for-byte;
// bumping this string is a contract change shared with the backend.
export const AI_DISABLED_DETAIL = "AI features are disabled. Set FEATURE_FLAG_AI=true to enable.";

// Admin AI feature-flag toggle.
//
// Mirrors flowfile_core.ai.admin_routes.FeatureFlagState. `persisted`
// is always false: the toggle lives in process memory. Cross-restart
// persistence requires the user to set FEATURE_FLAG_AI in their .env
// (which the UI surfaces as a hint).
export interface AiFeatureFlagState {
  enabled: boolean;
  persisted: boolean;
}
