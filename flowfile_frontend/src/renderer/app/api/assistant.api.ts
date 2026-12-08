// The assistant's routes under /ai/assistant (core's assistant/routes.py): ask about files and
// catalog tables, profile one, read a task, list one's own, open the flow behind an answer, run it
// again, judge it.
import axios from "../services/axios.config";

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

const BASE = "/ai/assistant";

export class AssistantApi {
  static async ask(body: AskBody): Promise<{ id: string; status: TaskStatus }> {
    return (await axios.post(`${BASE}/ask`, body)).data;
  }

  static async profile(body: ProfileBody): Promise<{ id: string; status: TaskStatus }> {
    return (await axios.post(`${BASE}/profile`, body)).data;
  }

  static async task(id: string): Promise<AssistantTask> {
    return (await axios.get<AssistantTask>(`${BASE}/tasks/${encodeURIComponent(id)}`)).data;
  }

  static async tasks(): Promise<TaskSummary[]> {
    return (await axios.get<TaskSummary[]>(`${BASE}/tasks`)).data;
  }

  static async openFlow(id: string): Promise<number> {
    return (await axios.post<{ flow_id: number }>(`${BASE}/tasks/${encodeURIComponent(id)}/open`))
      .data.flow_id;
  }

  static async rerun(id: string): Promise<AssistantTask> {
    return (await axios.post<AssistantTask>(`${BASE}/tasks/${encodeURIComponent(id)}/rerun`)).data;
  }

  static async verdict(id: string, verdict: Verdict, note: string | null): Promise<AssistantTask> {
    const url = `${BASE}/tasks/${encodeURIComponent(id)}/verdict`;
    return (await axios.post<AssistantTask>(url, { verdict, note })).data;
  }
}

/** The sentence core answered a refused request with, or `fallback`. */
export function refusalText(err: unknown, fallback: string): string {
  const detail = (err as { response?: { data?: { detail?: unknown } } })?.response?.data?.detail;
  return typeof detail === "string" && detail.trim() ? detail : fallback;
}
