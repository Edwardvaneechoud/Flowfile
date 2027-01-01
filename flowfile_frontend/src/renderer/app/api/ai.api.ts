// Frontend API surface for the AI subsystem.

import axios from "../services/axios.config";
import { fetchAiProviders } from "../views/AiSettingsView/api";
import { AiDisabledError, AI_DISABLED_DETAIL } from "../views/AiSettingsView/api";
import type { ChartRequest } from "../views/CatalogView/chartRequest";
import type { DesignerState } from "../pages/nodeDesigner/designerState";
import { isSent, type Sent } from "../features/ai/frame/sentLine";
import { isAiOff } from "../features/ai/frame/aiError";
import type { AgentChatTurn } from "../services/aiStreamClient";
import {
  routeMessage,
  streamChat,
  streamGenerateDocumentation,
  streamInlineAction,
  streamLineageQuestion,
  streamRunFailureExplanation,
} from "../services/aiStreamClient";

export type {
  ChatMessageBody,
  ChatStreamRequest,
  ChatStreamHandlers,
  ExplainRunFailureRequest,
  GenerateDocumentationRequest,
  InlineActionRequest,
  InlineActionType,
  LineageQuestionRequest,
  RouteHistoryEntry,
  RouteKind,
  RoutedRun,
  RouteRequestBody as RouteRequest,
  RouteResponseBody as RouteResponse,
  RouteVerdict,
} from "../services/aiStreamClient";
export { AiStreamHttpError } from "../services/aiStreamClient";
export {
  routeMessage,
  streamChat,
  streamGenerateDocumentation,
  streamInlineAction,
  streamLineageQuestion,
  streamRunFailureExplanation,
  fetchAiProviders,
};
export { AiDisabledError, AI_DISABLED_DETAIL };

// Settings autocomplete — non-streaming JSON wrapper around
// /ai/autocomplete/join_keys.

export interface JoinKeyPair {
  leftCol: string;
  rightCol: string;
  confidence: number;
  rationale: string | null;
}

/** An answer's AI record and what it says was sent, when core keeps them; null from an older core. */
export interface AnswerRecord {
  recordId: string | null;
  sent: Sent | null;
}

/** Read `record_id` and `sent` off a JSON answer. */
export const recordOf = (data: unknown): AnswerRecord => {
  const raw = (data ?? {}) as { record_id?: unknown; sent?: unknown };
  return {
    recordId: typeof raw.record_id === "string" ? raw.record_id : null,
    sent: isSent(raw.sent) ? raw.sent : null,
  };
};

export interface JoinKeySuggestionsResponse extends Partial<AnswerRecord> {
  keyPairs: JoinKeyPair[];
  degraded: boolean;
  reason: string | null;
}

export interface JoinKeyAutocompleteRequest {
  flowId: number;
  leftNodeId: number | string;
  rightNodeId: number | string;
  how?: string;
  provider?: string;
  model?: string | null;
  maxPairs?: number;
  timeout?: number;
  /** The person's data switch. */
  sendValues?: boolean;
}

interface PyJoinKeyPair {
  left_col: string;
  right_col: string;
  confidence: number;
  rationale: string | null;
}

interface PyJoinKeySuggestionsResponse {
  key_pairs: PyJoinKeyPair[];
  degraded: boolean;
  reason: string | null;
}

const fromPyJoinKeyPair = (raw: PyJoinKeyPair): JoinKeyPair => ({
  leftCol: raw.left_col,
  rightCol: raw.right_col,
  confidence: raw.confidence,
  rationale: raw.rationale,
});

// 503 with the disabled-detail marker becomes AiDisabledError, so callers need no axios shapes.
export const isAiDisabledError = isAiOff;

export type AiVerdict = "right" | "not_right";

/**
 * Keep Right or Not right, and why, on one AI record of the caller's, or take the verdict back with
 * `null`: `POST /ai/records/{id}/verdict`.
 */
export const judgeRecord = async (
  recordId: string,
  verdict: AiVerdict | null,
  note: string | null,
): Promise<void> => {
  try {
    const body: { verdict: AiVerdict | null; note?: string } = { verdict };
    if (verdict && note) body.note = note;
    await axios.post(`/ai/records/${encodeURIComponent(recordId)}/verdict`, body);
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

/** Delete one AI record of the caller's, with what it kept: `DELETE /ai/records/{id}`. */
export const forgetRecord = async (recordId: string): Promise<void> => {
  try {
    await axios.delete(`/ai/records/${encodeURIComponent(recordId)}`);
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

/** The steps a flow change added, by their node type's name, and how many it changed and removed. */
export interface RecordSteps {
  added: string[];
  changed: number;
  removed: number;
}

/** One of the caller's records as History lists it (core's `GET /ai/records`). */
export interface RecordLine {
  id: string;
  kind: string;
  status: "queued" | "running" | "done" | "failed";
  outcome: string | null;
  /** The person's own words. */
  question: string | null;
  /** An answer's sentence, or why it gave none; null for other kinds. */
  sentence: string | null;
  message: string | null;
  flow_id: number | null;
  flow_name: string | null;
  /** How many operations a flow change staged; null where it does not apply. */
  op_count: number | null;
  steps: RecordSteps | null;
  change: { action: "accepted" | "rejected"; at: string } | null;
  verdict: { verdict: AiVerdict; note: string | null; at: string } | null;
  provider: string | null;
  model: string | null;
  created_at: string | null;
}

/** One record as its owner reads it (core's `GET /ai/records/{id}`). */
export interface RecordDetail extends RecordLine {
  sent: Sent | null;
  usage: Record<string, number> | null;
  diff_id: string | null;
  error_code: string | null;
  error_message: string | null;
  finished_at: string | null;
}

/** The caller's records newest first, older than `before` when given, and whether older ones exist. */
export const listRecords = async (
  opts: { limit?: number; before?: string | null } = {},
): Promise<{ records: RecordLine[]; more: boolean }> => {
  const params: Record<string, string | number> = {};
  if (opts.limit !== undefined) params.limit = opts.limit;
  if (opts.before) params.before = opts.before;
  try {
    const { data } = await axios.get<{ records?: RecordLine[]; more?: boolean }>("/ai/records", {
      params,
    });
    return { records: Array.isArray(data?.records) ? data.records : [], more: data?.more === true };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

/** One record of the caller's; 404 for a missing one or another person's. */
export const readRecord = async (recordId: string): Promise<RecordDetail> => {
  try {
    const { data } = await axios.get<RecordDetail>(`/ai/records/${encodeURIComponent(recordId)}`);
    return { ...data, sent: isSent(data.sent) ? data.sent : null };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

export const fetchJoinKeySuggestions = async (
  body: JoinKeyAutocompleteRequest,
  signal?: AbortSignal,
): Promise<JoinKeySuggestionsResponse> => {
  const payload: Record<string, unknown> = {
    flow_id: body.flowId,
    left_node_id: body.leftNodeId,
    right_node_id: body.rightNodeId,
  };
  if (body.how !== undefined) payload.how = body.how;
  if (body.provider !== undefined) payload.provider = body.provider;
  if (body.model !== undefined && body.model !== null) payload.model = body.model;
  if (body.maxPairs !== undefined) payload.max_pairs = body.maxPairs;
  if (body.timeout !== undefined) payload.timeout = body.timeout;
  if (body.sendValues !== undefined) payload.send_values = body.sendValues;

  try {
    const response = await axios.post<PyJoinKeySuggestionsResponse>(
      "/ai/autocomplete/join_keys",
      payload,
      { signal },
    );
    return {
      keyPairs: response.data.key_pairs.map(fromPyJoinKeyPair),
      degraded: response.data.degraded,
      reason: response.data.reason,
      ...recordOf(response.data),
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// Cron generation — POST /ai/generate_cron. Plain-English → validated cron.

export interface GenerateCronRequest {
  description: string;
  provider?: string;
  model?: string | null;
  timeout?: number;
  sendValues?: boolean;
}

export interface CronGenerationResponse extends Partial<AnswerRecord> {
  cronExpression: string | null;
  explanation: string | null;
  degraded: boolean;
  reason: string | null;
}

interface PyCronGenerationResponse {
  cron_expression: string | null;
  explanation: string | null;
  degraded: boolean;
  reason: string | null;
}

export const generateCronExpression = async (
  body: GenerateCronRequest,
  signal?: AbortSignal,
): Promise<CronGenerationResponse> => {
  const payload: Record<string, unknown> = {
    description: body.description,
  };
  if (body.provider !== undefined) payload.provider = body.provider;
  if (body.model !== undefined && body.model !== null) payload.model = body.model;
  if (body.timeout !== undefined) payload.timeout = body.timeout;
  if (body.sendValues !== undefined) payload.send_values = body.sendValues;

  try {
    const response = await axios.post<PyCronGenerationResponse>("/ai/generate_cron", payload, {
      signal,
    });
    return {
      cronExpression: response.data.cron_expression,
      explanation: response.data.explanation,
      degraded: response.data.degraded,
      reason: response.data.reason,
      ...recordOf(response.data),
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// AI help in a code editor: POST /ai/code_help writes, fixes or explains the code of a step or a cell.

export type CodeHelpPlace =
  | "polars_code"
  | "sql_query"
  | "python_script"
  | "flow_notebook"
  | "notebook";
export type CodeHelpAction = "write" | "fix" | "explain";

/** A frame a kernel holds, with its columns and their types. */
export interface CodeHelpFrame {
  name: string;
  columns: [string, string][];
}

export interface CodeHelpRequest {
  place: CodeHelpPlace;
  action: CodeHelpAction;
  prompt: string;
  code: string;
  error?: string | null;
  flowId?: number;
  nodeId?: number;
  cells?: { id: string; code: string }[];
  cellId?: string;
  kernel?: boolean;
  frames?: CodeHelpFrame[];
  /** The kernel the code runs on, whose packages the model is told. */
  kernelId?: string | null;
  provider?: string | null;
  model?: string | null;
  sendValues?: boolean;
}

export interface CodeHelpAnswer extends AnswerRecord {
  /** The whole text for the editor; null when there is nothing to put there. */
  code: string | null;
  explanation: string | null;
  checked: "ok" | "problem" | "not_checked";
  problem: string | null;
  line: number | null;
  columns: { name: string; data_type: string }[];
  reason: string | null;
  provider: string | null;
  model: string | null;
}

export const codeHelp = async (
  body: CodeHelpRequest,
  signal?: AbortSignal,
): Promise<CodeHelpAnswer> => {
  try {
    const { data } = await axios.post<Omit<CodeHelpAnswer, keyof AnswerRecord>>(
      "/ai/code_help",
      {
        place: body.place,
        action: body.action,
        prompt: body.prompt,
        code: body.code,
        error: body.error ?? null,
        flow_id: body.flowId ?? null,
        node_id: body.nodeId ?? null,
        cells: body.cells ?? [],
        cell_id: body.cellId ?? null,
        kernel: body.kernel ?? false,
        frames: body.frames ?? [],
        kernel_id: body.kernelId ?? null,
        provider: body.provider ?? null,
        model: body.model ?? null,
        send_values: body.sendValues ?? null,
      },
      { signal },
    );
    return { ...data, ...recordOf(data) };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// A flow's description: POST /ai/flow_description drafts it from the flow's steps; core stores nothing.

/** `surface` in the AI settings, and core's record kind. */
export const FLOW_DESCRIPTION_SURFACE = "flow_description";

/** The flow a draft is written from: one open in the designer, or a registration's saved file. */
export type DraftSource = { flowId: number } | { registrationId: number };

export const draftFlowDescription = async (
  body: { from: DraftSource; provider?: string | null; model?: string | null },
  signal?: AbortSignal,
): Promise<string> => {
  try {
    const { data } = await axios.post<{ description: string }>(
      "/ai/flow_description",
      {
        ...("flowId" in body.from
          ? { flow_id: body.from.flowId }
          : { registration_id: body.from.registrationId }),
        provider: body.provider ?? null,
        model: body.model ?? null,
      },
      { signal },
    );
    return data.description;
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// Chart generation: POST /ai/generate_chart, a prompt for a catalog table → a chart request.

/** The provider and model a route reports it answered with, when it reports them. */
const answeredBy = (data: { provider?: string | null; model?: string | null }) => ({
  ...(typeof data.provider === "string" ? { provider: data.provider } : {}),
  ...(typeof data.model === "string" ? { model: data.model } : {}),
  ...recordOf(data),
});

/** Every `reason` a degraded chart answer can carry (core's `chart_request.REASONS`). */
export type ChartGenerationReason =
  | "empty_prompt"
  | "no_columns"
  | "timeout"
  | "provider_error"
  | "empty_response"
  | "parse_error"
  | "validation_error"
  | "no_chart"
  | "invalid_chart";

export interface GenerateChartRequest {
  tableId: number;
  prompt: string;
  currentChart?: ChartRequest | null;
  /** False sends names and types only; the server can withhold values regardless. */
  sendValues?: boolean;
  provider?: string | null;
  model?: string | null;
  timeout?: number;
}

export interface ChartGenerationResponse {
  chart: ChartRequest | null;
  title: string | null;
  explanation: string | null;
  warnings: string[];
  degraded: boolean;
  reason: ChartGenerationReason | null;
  message: string | null;
  /** Model calls this answer took (2 when the correction round ran); absent from an older core. */
  attempts?: number;
  /** Codes of the silent repairs core applied (`chart_request.REPAIRS`); absent from an older core. */
  repairs?: string[];
  /** The provider and model that answered; absent from an older core. */
  provider?: string | null;
  model?: string | null;
  /** The answer's AI record and what was sent; null from an older core. */
  recordId?: string | null;
  sent?: Sent | null;
}

/**
 * The route waits up to 90 s for the model plus up to 8 s for the table profile; the client
 * waits longer so the server's own timeout answer is the one the user sees.
 */
export const GENERATE_CHART_CLIENT_TIMEOUT_MS = 110_000;

export const generateChart = async (
  body: GenerateChartRequest,
  signal?: AbortSignal,
): Promise<ChartGenerationResponse> => {
  const payload: Record<string, unknown> = { table_id: body.tableId, prompt: body.prompt };
  if (body.currentChart) payload.current_chart = body.currentChart;
  if (body.sendValues !== undefined) payload.send_values = body.sendValues;
  if (body.provider) payload.provider = body.provider;
  if (body.model) payload.model = body.model;
  if (body.timeout !== undefined) payload.timeout = body.timeout;

  try {
    const response = await axios.post<ChartGenerationResponse>("/ai/generate_chart", payload, {
      signal,
      timeout: GENERATE_CHART_CLIENT_TIMEOUT_MS,
    });
    const data = response.data;
    return {
      chart: data.chart ?? null,
      title: data.title ?? null,
      explanation: data.explanation ?? null,
      warnings: data.warnings ?? [],
      degraded: Boolean(data.degraded),
      reason: data.reason ?? null,
      message: data.message ?? null,
      ...(typeof data.attempts === "number" ? { attempts: data.attempts } : {}),
      ...(Array.isArray(data.repairs) ? { repairs: data.repairs } : {}),
      ...answeredBy(data),
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// Dashboard building — POST /ai/plan_dashboard, then /ai/generate_chart per planned chart,
// then POST /ai/dashboard_story. The plan says which charts to build and what each tests;
// the story is written from what the built charts returned.

export interface PlannedRelation {
  x: string;
  y: string;
}

export interface PlannedKpi {
  id: string;
  table_id: number;
  label: string;
  field: string | null;
  agg: "sum" | "mean" | "median" | "min" | "max" | "count" | "distinctCount";
}

export interface PlannedCheck {
  id: string;
  table_id: number;
  title: string;
  /** The prompt the chart model gets for this chart. */
  brief: string;
  /** What the chart is there to find out. */
  purpose: string;
  relation: PlannedRelation | null;
}

/** A dashboard filter the plan asks for, on one column of a source. */
export interface PlannedFilter {
  id: string;
  table_id: number;
  field: string;
  kind: "categorical" | "date_range" | "numeric_range";
  label: string | null;
}

export interface DashboardPlan {
  title: string;
  kpis: PlannedKpi[];
  checks: PlannedCheck[];
  /** Absent from a core that plans no filters. */
  filters?: PlannedFilter[];
}

/** Every `reason` a degraded plan can carry (core's `dashboard_plan.REASONS`). */
export type DashboardPlanReason =
  | "empty_prompt"
  | "no_columns"
  | "timeout"
  | "provider_error"
  | "empty_response"
  | "parse_error"
  | "validation_error"
  | "no_plan"
  | "invalid_plan";

export interface DashboardPlanResponse {
  plan: DashboardPlan | null;
  explanation: string | null;
  warnings: string[];
  degraded: boolean;
  reason: DashboardPlanReason | null;
  message: string | null;
  attempts: number;
  /** The provider and model that answered; absent from an older core. */
  provider?: string | null;
  model?: string | null;
  /** The answer's AI record and what was sent; null from an older core. */
  recordId?: string | null;
  sent?: Sent | null;
}

export interface PlanDashboardRequest {
  tableIds: number[];
  prompt: string;
  sendValues?: boolean;
  provider?: string | null;
  model?: string | null;
}

/** A built chart as the story route takes it; `payload` is the query its tile runs. */
export interface StoryChartBody {
  id: string;
  table_id: number;
  title: string;
  purpose?: string | null;
  chart: ChartRequest;
  payload?: Record<string, unknown> | null;
  relation?: PlannedRelation | null;
}

export interface StoryFailureBody {
  id: string;
  title: string;
  reason: string;
}

export interface StoryChartOut {
  id: string;
  title: string;
  finding: string | null;
  width: "half" | "full";
}

export interface DashboardStory {
  title: string;
  summary_md: string;
  charts: StoryChartOut[];
  left_out: { id: string; reason: string }[];
}

export interface EvidenceNote {
  id: string;
  kind: "kpi" | "chart" | "relation";
  status: "measured" | "not_measured" | "withheld";
  detail: string | null;
}

/** Every `reason` a degraded story can carry (core's `dashboard_story.REASONS`). */
export type DashboardStoryReason =
  | "empty_prompt"
  | "no_charts"
  | "timeout"
  | "provider_error"
  | "empty_response"
  | "parse_error"
  | "validation_error"
  | "invalid_story";

export interface DashboardStoryResponse {
  story: DashboardStory | null;
  /** True when the text rests on numbers read from the data. */
  grounded: boolean;
  evidence: EvidenceNote[];
  warnings: string[];
  degraded: boolean;
  reason: DashboardStoryReason | null;
  message: string | null;
  attempts: number;
  /** The provider and model that answered; absent from an older core. */
  provider?: string | null;
  model?: string | null;
  /** The answer's AI record and what was sent; null from an older core. */
  recordId?: string | null;
  sent?: Sent | null;
}

export interface DashboardStoryRequest {
  tableIds: number[];
  prompt: string;
  title?: string | null;
  kpis: PlannedKpi[];
  charts: StoryChartBody[];
  failed: StoryFailureBody[];
  sendValues?: boolean;
  provider?: string | null;
  model?: string | null;
}

/**
 * Each route waits up to 120 s for the model, plus the table profiles (plan) or the evidence
 * queries (story); the client waits longer so the server's own answer is the one shown.
 */
export const DASHBOARD_CLIENT_TIMEOUT_MS = 150_000;

const dashboardTarget = (body: {
  sendValues?: boolean;
  provider?: string | null;
  model?: string | null;
}): Record<string, unknown> => {
  const target: Record<string, unknown> = {};
  if (body.sendValues !== undefined) target.send_values = body.sendValues;
  if (body.provider) target.provider = body.provider;
  if (body.model) target.model = body.model;
  return target;
};

export const planDashboard = async (
  body: PlanDashboardRequest,
  signal?: AbortSignal,
): Promise<DashboardPlanResponse> => {
  const payload = { table_ids: body.tableIds, prompt: body.prompt, ...dashboardTarget(body) };
  try {
    const { data } = await axios.post<DashboardPlanResponse>("/ai/plan_dashboard", payload, {
      signal,
      timeout: DASHBOARD_CLIENT_TIMEOUT_MS,
    });
    return {
      plan: data.plan ?? null,
      explanation: data.explanation ?? null,
      warnings: data.warnings ?? [],
      degraded: Boolean(data.degraded),
      reason: data.reason ?? null,
      message: data.message ?? null,
      attempts: data.attempts ?? 0,
      ...answeredBy(data),
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

export const writeDashboardStory = async (
  body: DashboardStoryRequest,
  signal?: AbortSignal,
): Promise<DashboardStoryResponse> => {
  const payload = {
    table_ids: body.tableIds,
    prompt: body.prompt,
    title: body.title ?? null,
    kpis: body.kpis,
    charts: body.charts,
    failed: body.failed,
    ...dashboardTarget(body),
  };
  try {
    const { data } = await axios.post<DashboardStoryResponse>("/ai/dashboard_story", payload, {
      signal,
      timeout: DASHBOARD_CLIENT_TIMEOUT_MS,
    });
    return {
      story: data.story ?? null,
      grounded: Boolean(data.grounded),
      evidence: data.evidence ?? [],
      warnings: data.warnings ?? [],
      degraded: Boolean(data.degraded),
      reason: data.reason ?? null,
      message: data.message ?? null,
      attempts: data.attempts ?? 0,
      ...answeredBy(data),
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// Edge ghost-node suggestions — non-streaming JSON wrapper around
// /ai/suggest_next_node.

export interface SchemaColumn {
  name: string;
  dataType: string | null;
  nullable: boolean | null;
}

export interface NextNodeSuggestion {
  nodeType: string;
  settings: Record<string, unknown>;
  label: string;
  description: string | null;
  predictedOutputSchema: SchemaColumn[] | null;
  rationale: string | null;
}

export interface NextNodeSuggestionsResponse extends Partial<AnswerRecord> {
  suggestions: NextNodeSuggestion[];
  degraded: boolean;
  reason: string | null;
}

export interface SuggestNextNodeRequest {
  flowId: number;
  upstreamNodeId: number | string;
  provider?: string;
  model?: string | null;
  intent?: string | null;
  maxSuggestions?: number;
  timeout?: number;
  sendValues?: boolean;
}

interface PySchemaColumn {
  name: string;
  data_type: string | null;
  nullable: boolean | null;
}

interface PyNextNodeSuggestion {
  node_type: string;
  settings: Record<string, unknown>;
  label: string;
  description: string | null;
  predicted_output_schema: PySchemaColumn[] | null;
  rationale: string | null;
}

interface PyNextNodeSuggestionsResponse {
  suggestions: PyNextNodeSuggestion[];
  degraded: boolean;
  reason: string | null;
}

const fromPySchemaColumn = (raw: PySchemaColumn): SchemaColumn => ({
  name: raw.name,
  dataType: raw.data_type,
  nullable: raw.nullable,
});

const fromPyNextNodeSuggestion = (raw: PyNextNodeSuggestion): NextNodeSuggestion => ({
  nodeType: raw.node_type,
  settings: raw.settings,
  label: raw.label,
  description: raw.description,
  predictedOutputSchema: raw.predicted_output_schema
    ? raw.predicted_output_schema.map(fromPySchemaColumn)
    : null,
  rationale: raw.rationale,
});

export const fetchNextNodeSuggestions = async (
  body: SuggestNextNodeRequest,
  signal?: AbortSignal,
): Promise<NextNodeSuggestionsResponse> => {
  const payload: Record<string, unknown> = {
    flow_id: body.flowId,
    upstream_node_id: body.upstreamNodeId,
  };
  if (body.provider !== undefined) payload.provider = body.provider;
  if (body.model !== undefined && body.model !== null) payload.model = body.model;
  if (body.intent !== undefined && body.intent !== null) payload.intent = body.intent;
  if (body.maxSuggestions !== undefined) payload.max_suggestions = body.maxSuggestions;
  if (body.timeout !== undefined) payload.timeout = body.timeout;
  if (body.sendValues !== undefined) payload.send_values = body.sendValues;

  try {
    const response = await axios.post<PyNextNodeSuggestionsResponse>(
      "/ai/suggest_next_node",
      payload,
      { signal },
    );
    return {
      suggestions: response.data.suggestions.map(fromPyNextNodeSuggestion),
      degraded: response.data.degraded,
      reason: response.data.reason,
      ...recordOf(response.data),
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// Cmd+K command palette — non-streaming JSON wrapper around
// /ai/command_palette. Returns the staged GraphDiff in the same shape
// `useAiDiffStore.setCurrentDiff(...)` expects, so the frontend
// composes the existing diff panel without a follow-up GET.

import type { GraphDiffPayload } from "../features/ai/aiDiffTypes";

export interface CommandPaletteInsertionContext {
  upstreamNodeIds: number[];
  rightInputNodeId?: number | null;
  posX?: number;
  posY?: number;
}

export interface CommandPaletteRequest {
  flowId: number;
  prompt: string;
  provider: string;
  model?: string | null;
  selectedNodeIds?: number[];
  insertionContext?: CommandPaletteInsertionContext | null;
  maxTokens?: number;
  sessionId?: string;
  timeout?: number;
  sendValues?: boolean;
}

export interface CommandPaletteRefusal {
  toolName: string;
  refusalReason: string | null;
  refusalDetail: string | null;
  warnings: string[];
}

export type CommandPaletteDegradedReason =
  | "timeout"
  | "no_tool_calls"
  | "provider_error"
  | "all_refused"
  | "empty_catalog";

export interface CommandPaletteResponse {
  diffId: string | null;
  opCount: number;
  rationale: string | null;
  degraded: boolean;
  reason: CommandPaletteDegradedReason | null;
  diff: GraphDiffPayload | null;
  refused: CommandPaletteRefusal[];
}

interface PyCommandPaletteRefusal {
  tool_name: string;
  refusal_reason: string | null;
  refusal_detail: string | null;
  warnings: string[];
}

interface PyCommandPaletteResponse {
  diff_id: string | null;
  op_count: number;
  rationale: string | null;
  degraded: boolean;
  reason: CommandPaletteDegradedReason | null;
  diff: GraphDiffPayload | null;
  refused: PyCommandPaletteRefusal[];
}

const fromPyRefusal = (raw: PyCommandPaletteRefusal): CommandPaletteRefusal => ({
  toolName: raw.tool_name,
  refusalReason: raw.refusal_reason,
  refusalDetail: raw.refusal_detail,
  warnings: raw.warnings ?? [],
});

export const submitCommandPalette = async (
  body: CommandPaletteRequest,
  signal?: AbortSignal,
): Promise<CommandPaletteResponse> => {
  const payload: Record<string, unknown> = {
    flow_id: body.flowId,
    prompt: body.prompt,
    provider: body.provider,
  };
  if (body.model !== undefined && body.model !== null) payload.model = body.model;
  if (body.selectedNodeIds !== undefined) payload.selected_node_ids = body.selectedNodeIds;
  if (body.insertionContext !== undefined && body.insertionContext !== null) {
    payload.insertion_context = {
      upstream_node_ids: body.insertionContext.upstreamNodeIds,
      right_input_node_id: body.insertionContext.rightInputNodeId ?? null,
      pos_x: body.insertionContext.posX ?? 0.0,
      pos_y: body.insertionContext.posY ?? 0.0,
    };
  }
  if (body.maxTokens !== undefined) payload.max_tokens = body.maxTokens;
  if (body.sessionId !== undefined) payload.session_id = body.sessionId;
  if (body.timeout !== undefined) payload.timeout = body.timeout;
  if (body.sendValues !== undefined) payload.send_values = body.sendValues;

  try {
    const response = await axios.post<PyCommandPaletteResponse>("/ai/command_palette", payload, {
      signal,
    });
    const data = response.data;
    return {
      diffId: data.diff_id,
      opCount: data.op_count,
      rationale: data.rationale,
      degraded: data.degraded,
      reason: data.reason,
      diff: data.diff,
      refused: (data.refused ?? []).map(fromPyRefusal),
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// Multi-turn planner agent — non-streaming sibling endpoints. The SSE
// start + resume-continue paths live in services/aiStreamClient.ts;
// this file owns the JSON-only abort / discard-resume / status-snapshot
// fetches.

export interface AgentDriftDetail {
  missingNodeIds: number[];
  externalAddedNodeIds: number[];
  /** Snapshot-time ``node_type`` for each id appearing in either
   * bucket. Frontend renders typed messages — *"Filter node 6 was
   * deleted"*. Optional: falls back to bare ids when an id is
   * missing. */
  nodeTypes: Record<number, string>;
}

export type AgentSurface = "agent_complex" | "agent_staged" | "agent_live";

export type AgentStage =
  | "classify"
  | "pick_type"
  | "pick_upstream"
  | "fill_settings"
  | "single_stage_op";

export type AgentOpKind = "add" | "modify" | "delete" | "connect" | "disconnect" | "other";

export interface AgentSessionState {
  sessionId: string;
  flowId: number;
  status:
    | "running"
    | "paused_drift"
    | "paused_user_action"
    | "awaiting_user"
    | "awaiting_user_input"
    | "completed"
    | "aborted"
    | "failed";
  surface: AgentSurface;
  samplesMode: "off" | "regex";
  stepCount: number;
  maxSteps: number;
  stagedCount: number;
  diffId: string | null;
  rationale: string | null;
  pauseReason: string | null;
  driftDetail: AgentDriftDetail | null;
  // agent_staged state-machine fields. Always present on the wire
  // (Pydantic defaults stage="classify"); legacy surfaces stay at
  // "classify" + null and the UI hides the stage badge.
  stage: AgentStage;
  pickedOpKind: AgentOpKind | null;
  pickedNodeType: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface AgentAbortResponse {
  status: "aborted";
  sessionId: string;
  partialDiffId: string | null;
}

export interface AgentDiscardResponse {
  status: "discarded";
  sessionId: string;
}

interface PyAgentDriftDetail {
  missing_node_ids: number[];
  external_added_node_ids: number[];
  /** Server-side dict[int, str] serialises with string keys in JSON; coerce in mapper. */
  node_types?: Record<string, string> | null;
}

interface PyAgentSessionState {
  session_id: string;
  flow_id: number;
  status: AgentSessionState["status"];
  surface: AgentSessionState["surface"];
  samples_mode: AgentSessionState["samplesMode"];
  step_count: number;
  max_steps: number;
  staged_count: number;
  diff_id: string | null;
  rationale: string | null;
  pause_reason: string | null;
  drift_detail: PyAgentDriftDetail | null;
  stage: AgentStage;
  picked_op_kind: AgentOpKind | null;
  picked_node_type: string | null;
  created_at: string;
  updated_at: string;
}

const fromPyDriftDetail = (raw: PyAgentDriftDetail): AgentDriftDetail => {
  const nodeTypes: Record<number, string> = {};
  if (raw.node_types) {
    for (const [k, v] of Object.entries(raw.node_types)) {
      const id = Number(k);
      if (Number.isFinite(id) && typeof v === "string") {
        nodeTypes[id] = v;
      }
    }
  }
  return {
    missingNodeIds: raw.missing_node_ids,
    externalAddedNodeIds: raw.external_added_node_ids,
    nodeTypes,
  };
};

export const getAgentSession = async (
  sessionId: string,
  signal?: AbortSignal,
): Promise<AgentSessionState> => {
  try {
    const response = await axios.get<PyAgentSessionState>(
      `/ai/agent/${encodeURIComponent(sessionId)}`,
      { signal },
    );
    const data = response.data;
    return {
      sessionId: data.session_id,
      flowId: data.flow_id,
      status: data.status,
      surface: data.surface,
      samplesMode: data.samples_mode,
      stepCount: data.step_count,
      maxSteps: data.max_steps,
      stagedCount: data.staged_count,
      diffId: data.diff_id,
      rationale: data.rationale,
      pauseReason: data.pause_reason,
      driftDetail: data.drift_detail ? fromPyDriftDetail(data.drift_detail) : null,
      stage: data.stage,
      pickedOpKind: data.picked_op_kind,
      pickedNodeType: data.picked_node_type,
      createdAt: data.created_at,
      updatedAt: data.updated_at,
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

export const abortAgentSession = async (
  sessionId: string,
  signal?: AbortSignal,
): Promise<AgentAbortResponse> => {
  try {
    const response = await axios.post<{
      status: "aborted";
      session_id: string;
      partial_diff_id: string | null;
    }>(`/ai/agent/${encodeURIComponent(sessionId)}/abort`, {}, { signal });
    return {
      status: response.data.status,
      sessionId: response.data.session_id,
      partialDiffId: response.data.partial_diff_id,
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

export const discardAgentSession = async (
  sessionId: string,
  signal?: AbortSignal,
): Promise<AgentDiscardResponse> => {
  try {
    const response = await axios.post<{ status: "discarded"; session_id: string }>(
      `/ai/agent/${encodeURIComponent(sessionId)}/resume`,
      { action: "discard" },
      { signal },
    );
    return {
      status: response.data.status,
      sessionId: response.data.session_id,
    };
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};

// Build with AI in the Node Designer: POST /ai/node_designer/turn, one checked turn on the open draft.

export interface NodeDesignQuestionOption {
  id: string;
  label: string;
  default: boolean;
}

export interface NodeDesignQuestion {
  id: string;
  text: string;
  type: "single" | "multi";
  options: NodeDesignQuestionOption[];
  free_text: {
    label: string;
    when_option: string | null;
    default: string | null;
    placeholder: string | null;
  } | null;
  destructive: boolean;
}

export interface NodeDesignMatch {
  id: string;
  kind: "custom" | "builtin";
  name: string;
  intro: string;
  inputs: number;
  outputs: number;
  file_name: string | null;
  read_only: boolean;
  community: boolean;
  place: string | null;
  reason: string;
}

export interface NodeDesignFormChange {
  kind: "added" | "removed" | "changed";
  target: "node" | "ports" | "section" | "control" | "imports";
  section: string | null;
  control: string | null;
  label: string;
  details: string[];
}

export interface NodeDesignCodeLine {
  kind: "@" | " " | "+" | "-";
  text: string;
}

export interface NodeDesignProposal {
  candidate: DesignerState;
  summary: string;
  warnings: string[];
  capabilities: { capability: string; message: string; line: number }[];
  review: {
    form: NodeDesignFormChange[];
    code: NodeDesignCodeLine[];
    process_lines: number[];
    controls: { section: string; control: string }[];
  };
  operations: number;
}

export type NodeDesignKind =
  | "question"
  | "match"
  | "proposal"
  | "answer"
  | "new_node"
  | "stale"
  | "error";

export interface NodeDesignTurnBody {
  request_id: string;
  draft_id: string;
  revision: number;
  design: DesignerState;
  file_name: string | null;
  unsaved: boolean;
  prompt: string;
  answers: { question: string; choices: string[]; text: string | null }[];
  decisions: string[];
  selection: { section: string | null; control: string | null } | null;
  turns: AgentChatTurn[];
  pending: { candidate: DesignerState; base_fingerprint: string; summary: string } | null;
  /** The first node turn for the draft on screen: only then may core offer nodes that exist. */
  offer_matches: boolean;
  /** Draft fields (`intro`) and controls (`section.control`) the person changed by hand since the last proposal. */
  hand_edits: string[];
  /** Asked again on the latest draft: core keeps the node fields named in `hand_edits`. */
  rework: boolean;
  /** The person chose to change the open node into what they ask rather than start a new one. */
  change_this?: boolean;
  /** The 0-based inputs whose Test table is the starter grid, empty, or the AI's own untouched sample,
   * which a proposal may fill with sample data. */
  replaceable_test_inputs: number[];
  /** The controls (`section.control`) whose test value is still the default or the AI's own untouched one,
   * which a proposal may set with `set_test_settings`; every other control keeps the person's value. */
  replaceable_test_settings: string[];
  /** What the last Run test of this draft failed with, at most 4,000 characters. */
  test_error?: string | null;
  provider: string | null;
  model: string | null;
  send_values: boolean;
}

export interface NodeDesignTurnResponse {
  request_id: string;
  draft_id: string;
  revision: number;
  kind: NodeDesignKind;
  message: string;
  questions: NodeDesignQuestion[];
  matches: NodeDesignMatch[];
  proposal: NodeDesignProposal | null;
  base_fingerprint: string;
  reason: string | null;
  record_id: string | null;
  provider: string | null;
  model: string | null;
  sent: Sent | null;
}

export const nodeDesignTurn = async (
  body: NodeDesignTurnBody,
  signal?: AbortSignal,
): Promise<NodeDesignTurnResponse> => {
  try {
    const response = await axios.post<NodeDesignTurnResponse>("/ai/node_designer/turn", body, {
      signal,
    });
    return response.data;
  } catch (error) {
    if (isAiDisabledError(error)) throw new AiDisabledError();
    throw error;
  }
};
