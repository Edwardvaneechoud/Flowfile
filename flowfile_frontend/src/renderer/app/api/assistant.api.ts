// The assistant's routes under /ai/assistant (core's assistant/routes.py and build_routes.py): ask
// about files and catalog tables, profile one, read a task, list one's own, open the flow behind an
// answer, run it again, judge it; explain and fix a failed run; turn a paste into a staged flow.
import type { GraphDiffPayload } from "../features/ai/aiDiffTypes";
import axios from "../services/axios.config";
import type { AgentStartRequest } from "../services/aiStreamClient";
import { AI_DISABLED_DETAIL, AiDisabledError } from "./ai.api";

export type TaskStatus = "queued" | "running" | "done" | "failed";
export type TaskOutcome = "answer" | "abstain" | "refused";
export type Verdict = "right" | "not_right";

export interface AnswerFact {
  kind: "cell" | "count" | "difference";
  text: string;
  row: number | null;
  column: string | null;
  node: number | null;
}

/** Text a model wrote: shown as such, as plain text. */
export interface ModelText {
  text: string;
  model_written: true;
}

export interface ResultTable {
  columns: string[];
  types: string[];
  rows: unknown[][];
  truncated: boolean;
}

export interface SentSource {
  name: string;
  columns: string[];
  rows_sampled: number;
  columns_kept_back: number;
  facts: number;
}

/** One column of a profile, as code computed it from every row. */
export interface ProfileColumn {
  name: string;
  type: string;
  kept_back: boolean;
  profiled: boolean;
  empty?: number;
  distinct?: number | null;
  min?: unknown;
  max?: unknown;
  top?: { value: unknown; count: number }[];
}

export interface TableProfile {
  rows: number;
  columns: ProfileColumn[];
}

/** Something code found that looks off in a column. */
export interface ProfileFlag {
  kind: "mostly_empty" | "one_value" | "mixed_dates" | "key_repeats";
  column: string;
  text: string;
}

export interface TaskVerdict {
  verdict: Verdict;
  note: string | null;
  at: string;
}

export interface AssistantTask {
  id: string;
  kind: string;
  status: TaskStatus;
  outcome: TaskOutcome | null;
  question: string | null;
  sentence: string | null;
  shape: string | null;
  facts: AnswerFact[];
  label: string | null;
  assumptions: ModelText[];
  table: ResultTable | null;
  code: string | null;
  tables: { path?: string; table_id?: number; name?: string | null }[];
  sent: {
    sources?: SentSource[];
    values?: boolean;
    columns?: string[];
    columns_kept_back?: number;
  } | null;
  reason: string | null;
  message: string | null;
  next_step: string | null;
  model_said: ModelText | null;
  detail: string | null;
  provider: string | null;
  model: string | null;
  usage: { calls?: number } | null;
  error_code: string | null;
  error_message: string | null;
  verdict: TaskVerdict | null;
  // A follow-up's: the answer it changed, and what changed in words code wrote.
  follows?: string | null;
  changed?: string | null;
  created_at: string | null;
  // A profile's: the values for 24 hours, the model's summary and questions, the flags.
  profile?: TableProfile | null;
  summary?: ModelText | null;
  questions?: ModelText[];
  flags?: ProfileFlag[];
}

export interface TaskSummary {
  id: string;
  kind: string;
  status: TaskStatus;
  outcome: TaskOutcome | null;
  question: string | null;
  sentence: string | null;
  message: string | null;
  verdict: TaskVerdict | null;
  created_at: string | null;
}

export interface AskBody {
  question: string;
  files: string[];
  table_ids: number[];
  send_values: boolean;
  provider: string;
  model: string | null;
  // The earlier answer this question changes.
  follows?: string | null;
}

/** One file or one catalog table to profile. */
export interface ProfileBody {
  file: string | null;
  table_id: number | null;
  send_values: boolean;
  provider: string;
  model: string | null;
}

export interface FixRunBody {
  flow_id: number;
  node_id: number | null;
  provider: string;
  model: string | null;
}

/** What `POST /ai/agent/start` takes for the fix, besides the flow and the provider. */
export type FixRunAgent = Pick<AgentStartRequest, "prompt" | "selected_node_ids" | "skip_plan"> & {
  surface: "agent_staged";
};

export interface FixRunResult {
  task: AssistantTask;
  agent: FixRunAgent | null;
}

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
  diff: GraphDiffPayload | null;
  /** What did not become a node of its own, in plain words. */
  not_translated: string[];
}

const BASE = "/ai/assistant";

const taskUrl = (id: string, action = ""): string =>
  `${BASE}/tasks/${encodeURIComponent(id)}${action}`;

// Core's 503 "AI features are disabled" becomes AiDisabledError, as on the other AI routes.
async function call<T>(request: () => Promise<{ data: T }>): Promise<T> {
  try {
    return (await request()).data;
  } catch (error) {
    const response = (error as { response?: { status?: number; data?: { detail?: unknown } } })
      ?.response;
    if (response?.status === 503 && response.data?.detail === AI_DISABLED_DETAIL) {
      throw new AiDisabledError();
    }
    throw error;
  }
}

export class AssistantApi {
  static ask(body: AskBody): Promise<{ id: string; status: TaskStatus }> {
    return call(() => axios.post(`${BASE}/ask`, body));
  }

  static profile(body: ProfileBody): Promise<{ id: string; status: TaskStatus }> {
    return call(() => axios.post(`${BASE}/profile`, body));
  }

  static task(id: string): Promise<AssistantTask> {
    return call(() => axios.get<AssistantTask>(taskUrl(id)));
  }

  static tasks(): Promise<TaskSummary[]> {
    return call(() => axios.get<TaskSummary[]>(`${BASE}/tasks`));
  }

  static async openFlow(id: string): Promise<number> {
    return (await call(() => axios.post<{ flow_id: number }>(taskUrl(id, "/open")))).flow_id;
  }

  static rerun(id: string): Promise<AssistantTask> {
    return call(() => axios.post<AssistantTask>(taskUrl(id, "/rerun")));
  }

  static verdict(id: string, verdict: Verdict, note: string | null): Promise<AssistantTask> {
    return call(() => axios.post<AssistantTask>(taskUrl(id, "/verdict"), { verdict, note }));
  }

  static fixRun(body: FixRunBody): Promise<FixRunResult> {
    return call(() => axios.post<FixRunResult>(`${BASE}/fix_run`, body));
  }

  static pasteFlow(body: PasteFlowBody): Promise<PasteFlowResult> {
    return call(() => axios.post<PasteFlowResult>(`${BASE}/paste_flow`, body));
  }
}
