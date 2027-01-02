// Axios wrappers for the BYOK endpoints (/ai/providers,
// /ai/providers/{name}, /ai/providers/{name}/test). Mirrors the
// DatabaseView/api.ts pattern: TS-side camelCase, snake_case mappers
// at the boundary.

import axios from "../../services/axios.config";
import type {
  AiActivityLine,
  AiFeatureFlagState,
  AiPolicyRules,
  AiProvider,
  AiProviderCredential,
  AiProviderCredentialInput,
  AiProviderTestResult,
  MyAiPolicy,
  ServerAiPolicy,
} from "./aiProviderTypes";
import { AI_DISABLED_DETAIL } from "./aiProviderTypes";
import { isAiOff } from "../../features/ai/frame/aiError";

const API_BASE_URL = "/ai/providers";
// Admin feature-flag endpoint lives outside the gated /ai/* router so
// admins can flip the AI gate from the UI without first satisfying it.
const ADMIN_FEATURE_FLAG_URL = "/system/feature_flags/ai";

interface PyAiProviderCredential {
  provider: string;
  has_key: boolean;
  api_base: string | null;
  default_model: string | null;
  models: string[] | null;
  for_everyone?: boolean;
  last_tested_at: string | null;
  last_test_status: "ok" | "error" | null;
  last_test_error: string | null;
  created_at: string | null;
  updated_at: string | null;
}

interface PyAiProvider {
  provider: string;
  supports_tools: boolean;
  supports_streaming: boolean;
  default_model: string;
  surfaces: Record<string, string>;
  status: "configured" | "server" | "env_fallback" | "unconfigured";
  credential: PyAiProviderCredential | null;
  allowed?: boolean;
  allowed_models?: string[];
  served_models?: string[];
  from_extension?: boolean;
}

interface PyAiProviderCredentialInput {
  api_key: string | null;
  clear_api_key: boolean;
  api_base: string | null;
  default_model: string | null;
  models: string[] | null;
  clear_models: boolean;
  for_everyone?: boolean | null;
}

interface PyAiProviderTestResult {
  ok: boolean;
  error: string | null;
}

const fromPyCredential = (raw: PyAiProviderCredential): AiProviderCredential => ({
  provider: raw.provider,
  hasKey: raw.has_key,
  apiBase: raw.api_base,
  defaultModel: raw.default_model,
  models: raw.models,
  forEveryone: raw.for_everyone === true,
  lastTestedAt: raw.last_tested_at,
  lastTestStatus: raw.last_test_status,
  lastTestError: raw.last_test_error,
  createdAt: raw.created_at,
  updatedAt: raw.updated_at,
});

const fromPyProvider = (raw: PyAiProvider): AiProvider => ({
  provider: raw.provider,
  supportsTools: raw.supports_tools,
  supportsStreaming: raw.supports_streaming,
  defaultModel: raw.default_model,
  surfaces: raw.surfaces,
  status: raw.status,
  credential: raw.credential ? fromPyCredential(raw.credential) : null,
  allowed: raw.allowed !== false,
  allowedModels: raw.allowed_models ?? [],
  servedModels: raw.served_models ?? [],
  fromExtension: raw.from_extension === true,
});

const toPyInput = (input: AiProviderCredentialInput): PyAiProviderCredentialInput => ({
  api_key: input.apiKey,
  clear_api_key: input.clearApiKey,
  api_base: input.apiBase,
  default_model: input.defaultModel,
  models: input.models,
  clear_models: input.clearModels,
  ...(input.forEveryone === undefined ? {} : { for_everyone: input.forEveryone }),
});

// Thrown by every fetcher when the backend reports the AI subsystem
// is off (503 with the disabled-detail marker). Lets the view render
// a dedicated empty-state without sniffing axios error shapes
// everywhere.
export class AiDisabledError extends Error {
  constructor(message: string = AI_DISABLED_DETAIL) {
    super(message);
    this.name = "AiDisabledError";
  }
}

const isAiDisabledError = isAiOff;

export const fetchAiProviders = async (): Promise<AiProvider[]> => {
  try {
    const response = await axios.get<PyAiProvider[]>(API_BASE_URL);
    return response.data.map(fromPyProvider);
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    console.error("API Error: Failed to load AI providers:", error);
    throw error;
  }
};

export const upsertAiProvider = async (
  provider: string,
  payload: AiProviderCredentialInput,
): Promise<AiProviderCredential> => {
  try {
    const response = await axios.post<PyAiProviderCredential>(
      `${API_BASE_URL}/${encodeURIComponent(provider)}`,
      toPyInput(payload),
    );
    return fromPyCredential(response.data);
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    console.error("API Error: Failed to save provider credential:", error);
    const detail = (error as { response?: { data?: { detail?: string } } })?.response?.data?.detail;
    throw new Error(detail || "Failed to save provider credential");
  }
};

export const deleteAiProvider = async (provider: string): Promise<void> => {
  try {
    await axios.delete(`${API_BASE_URL}/${encodeURIComponent(provider)}`);
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    console.error("API Error: Failed to delete provider credential:", error);
    throw error;
  }
};

export const testAiProvider = async (provider: string): Promise<AiProviderTestResult> => {
  try {
    const response = await axios.post<PyAiProviderTestResult>(
      `${API_BASE_URL}/${encodeURIComponent(provider)}/test`,
    );
    return { ok: response.data.ok, error: response.data.error };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    console.error("API Error: Failed to test provider:", error);
    throw error;
  }
};

// Admin endpoint for flipping FEATURE_FLAG_AI on the running
// process. Returns the new state on success. Backend reuses
// get_current_admin_user, so non-admin callers see a 403 ("Admin
// privileges required").
export const setAiFeatureFlag = async (enabled: boolean): Promise<AiFeatureFlagState> => {
  try {
    const response = await axios.post<AiFeatureFlagState>(ADMIN_FEATURE_FLAG_URL, { enabled });
    return response.data;
  } catch (error) {
    console.error("API Error: Failed to toggle AI feature flag:", error);
    const detail = (error as { response?: { data?: { detail?: string } } })?.response?.data?.detail;
    throw new Error(detail || "Failed to toggle AI feature flag");
  }
};

/** Whether the server lets AI features send data values (FLOWFILE_AI_SEND_DATA). */
export const fetchAiDataPolicy = async (): Promise<boolean> => {
  const response = await axios.get<{ send_data_allowed: boolean }>("/ai/data_policy");
  return response.data.send_data_allowed !== false;
};

const detailOf = (error: unknown, fallback: string): string => {
  const detail = (error as { response?: { data?: { detail?: unknown } } })?.response?.data?.detail;
  return typeof detail === "string" && detail ? detail : fallback;
};

/** The server's AI policy as the caller is held to it; a desktop answers `applies: false`. */
export const fetchMyAiPolicy = async (): Promise<MyAiPolicy> => {
  const { data } = await axios.get("/ai/policy");
  return {
    applies: data.applies === true,
    mayUse: data.may_use !== false,
    personalKeys: data.personal_keys !== false,
    sendValues: data.send_values !== false,
    providers: data.providers ?? null,
    models: data.models ?? {},
    setBy: data.set_by ?? null,
    note: data.note ?? null,
  };
};

/** The rules of this server's AI policy, for an administrator. */
export const fetchServerAiPolicy = async (): Promise<ServerAiPolicy> => {
  const { data } = await axios.get("/system/ai_policy");
  return { policy: data.policy, setBy: data.set_by ?? null, note: data.note ?? null };
};

export const saveServerAiPolicy = async (rules: AiPolicyRules): Promise<ServerAiPolicy> => {
  try {
    const { data } = await axios.put("/system/ai_policy", rules);
    return { policy: data.policy, setBy: data.set_by ?? null, note: data.note ?? null };
  } catch (error) {
    throw new Error(detailOf(error, "The policy could not be saved."));
  }
};

/** What AI read on this server, newest first, for an administrator. */
export const fetchAiActivity = async (
  limit: number,
  before?: string,
): Promise<{ requests: AiActivityLine[]; more: boolean; total: number }> => {
  const { data } = await axios.get("/system/ai_activity", {
    params: { limit, ...(before ? { before } : {}) },
  });
  return {
    requests: data.requests ?? [],
    more: data.more === true,
    total: typeof data.total === "number" ? data.total : 0,
  };
};

export { AI_DISABLED_DETAIL };
