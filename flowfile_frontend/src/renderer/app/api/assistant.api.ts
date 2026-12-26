// The assistant's routes under /ai/assistant (core's assistant/*routes.py).
import type { GraphDiffPayload } from "../features/ai/aiDiffTypes";
import axios from "../services/axios.config";
import type { AgentChatTurn, AgentStartRequest } from "../services/aiStreamClient";
import type { SentFacts } from "../features/ai/frame/sentLine";
import { AiDisabledError, isAiDisabledError, type AiVerdict } from "./ai.api";

export type TaskStatus = "queued" | "running" | "done" | "failed";
// "explanation": words with no rows, such as an ask the names and types of its sources answered.
export type TaskOutcome = "answer" | "abstain" | "refused" | "explanation";
export type Verdict = AiVerdict;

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
  /** How many rows the whole result has, when core counted them; absent from an older core. */
  total_rows?: number | null;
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

export interface AnswerMetric {
  name: string;
  version: number | string | null;
}

/** A line code wrote about what an answer's code chose: the rows it covers, the join, a retry. */
export interface CodeNote {
  kind: string;
  text: string;
}

/** A join an answer's code made between catalog tables; `known` when the model holds it already. */
export interface KnowledgeJoin {
  index: number;
  label: string;
  known: boolean;
}

/** Where a fact about an answer can go: a column's or a table's facts, or a schema's instructions. */
export interface KnowledgePlace {
  kind: "column" | "table" | "schema";
  table_id: number;
  column: string | null;
  label: string;
  /** The texts kept there already: the facts, newest first, or the instructions' lines; absent from an older core. */
  kept?: string[];
}

export type MeasureAggregate = "sum" | "mean" | "min" | "max" | "count" | "n_unique";

/** One aggregate of one column of a table an answer's code worked out, which can be kept as a metric. */
export interface KnowledgeMeasure {
  table_id: number;
  /** The table's name. */
  table: string;
  column: string;
  aggregate: MeasureAggregate;
  /** The name the code gave it. */
  name: string;
  /** In words: "sum of amount". */
  label: string;
  /** What the semantic model would hold for it. */
  expression: string;
  /** The model's metric that holds it already, else null. */
  known: string | null;
  /** That metric's description, else null. */
  known_description: string | null;
  /** The names the metrics of the table's schema have. */
  taken: string[];
}

/** What of an answer can be kept as knowledge, or the sentence why nothing can. */
export interface TaskKnowledge {
  can_save: boolean;
  why_not: string | null;
  joins: KnowledgeJoin[];
  /** Absent from an older core. */
  measures?: KnowledgeMeasure[];
  places: KnowledgePlace[];
}

/** One of the answer's measures to keep as a metric: core takes the definition from what it offered. */
export interface MetricBody {
  table_id: number;
  column: string;
  aggregate: MeasureAggregate;
  name: string;
  description: string | null;
}

/** A measure kept as a metric: counted at once, waiting for review, or held by an accepted metric already. */
export interface SavedMetric {
  status: "accepted" | "waiting" | "kept";
  /** The metric that holds it. */
  name: string;
  /** That metric's description. */
  description: string | null;
  /** What the form says. */
  line: string;
}

export interface FactDraftBody {
  reason: string;
  provider: string | null;
  model: string | null;
}

/** A fact's wording and place drafted from the person's reason; nulls when AI is not set up. */
export interface FactDraft {
  place_index: number | null;
  text: string | null;
}

export interface FactBody {
  kind: KnowledgePlace["kind"];
  table_id: number;
  column: string | null;
  text: string;
  /** The words are the model's draft, saved unchanged. */
  drafted?: boolean;
}

/** A fact or a join kept in the semantic model: counted at once, waiting for review, or a fact kept already. */
export interface SavedFact {
  status: "accepted" | "waiting" | "kept";
  label: string;
  // The assistant reads less of the fact than is there.
  too_long?: boolean;
}

/** A catalog table the assistant chose for a question, by its full name. */
export interface PickedTable {
  table_id: number;
  name: string;
}

/** An earlier answer to the same question that the person checked, offered to run again. */
export interface CheckedBefore {
  task_id: string;
  judged_at: string;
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
  tables: {
    path?: string;
    table_id?: number;
    name?: string | null;
    flow_id?: number;
    node_id?: number;
  }[];
  calculation_steps?: number;
  added_node_ids?: number[];
  sent: {
    sources?: SentSource[];
    facts?: SentFacts;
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
  // The approved metrics code confirmed an answer's code follows, by name.
  uses?: string[] | null;
  // The approved metrics the model says it used and code could not confirm, by name.
  claims?: string[] | null;
  // Lines code wrote about what the answer's code chose.
  notes?: CodeNote[] | null;
  // The verdict was given before the last Run again.
  judged_before_rerun?: boolean;
  // An answer that came from one approved metric, with no model-written code.
  metric?: AnswerMetric | null;
  // An answer to the same question the person checked before, offered to run again.
  checked_before?: CheckedBefore | null;
  // Readings of the question the model offered, in its words; absent or empty when it offered none.
  options?: string[];
  // How many of the person's checked answers went to the model as examples.
  examples_used?: number;
  // The catalog tables the assistant chose for the question; absent when the person named the sources.
  picked?: PickedTable[] | null;
  // A profile's: the values for 24 hours, the model's summary and questions, the flags.
  profile?: TableProfile | null;
  summary?: ModelText | null;
  questions?: ModelText[];
  flags?: ProfileFlag[];
}

export interface AskBody {
  flow_output?: { flow_id: number; node_id?: number };
  question: string;
  files: string[];
  table_ids: number[];
  // The name kept with a remote catalog's table id sent again; core answers 404 when it names another table now.
  table_names?: Record<number, string>;
  send_values: boolean;
  provider: string;
  model: string | null;
  // The earlier answer this question changes.
  follows?: string | null;
  // With no file and no table named: the assistant looks for the tables in the catalog.
  find_tables?: boolean;
  // Where it looks first: the schema or the dashboard on the page, or the flow open in the Designer.
  near?: { namespace_id: number | null; dashboard_id: number | null; flow_id?: number | null };
  // The chat's earlier turns, oldest first, as the chat would send that model; never the question.
  turns?: AgentChatTurn[];
}

/** One file or one catalog table to profile; `table_name` as an ask's `table_names`. */
export interface ProfileBody {
  file: string | null;
  table_id: number | null;
  table_name?: string;
  send_values: boolean;
  provider: string;
  model: string | null;
}

/** What a profile reads, without the settings it is sent with. */
export type ProfileSource = Pick<ProfileBody, "file" | "table_id" | "table_name">;

export interface FixRunBody {
  flow_id: number;
  node_id: number | null;
  provider: string;
  model: string | null;
  /** The person's data switch: without it the error's text, which can quote values, is not sent. */
  send_values: boolean;
  /** The chat so far, oldest first, and the absolute paths of the files added to it. */
  history?: AgentChatTurn[];
  files?: string[];
}

/** What `POST /ai/agent/start` takes for the fix, besides the flow and the provider. */
export type FixRunAgent = Pick<
  AgentStartRequest,
  "prompt" | "history" | "selected_node_ids" | "skip_plan"
> & {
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
  send_values: boolean;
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
    if (isAiDisabledError(error)) throw new AiDisabledError();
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

  static addCalculation(id: string, flowId: number): Promise<{ node_ids: number[] }> {
    return call(() => axios.post(taskUrl(id, "/add"), { flow_id: flowId }));
  }

  static async openFlow(id: string): Promise<number> {
    return (await call(() => axios.post<{ flow_id: number }>(taskUrl(id, "/open")))).flow_id;
  }

  static rerun(id: string): Promise<AssistantTask> {
    return call(() => axios.post<AssistantTask>(taskUrl(id, "/rerun")));
  }

  static knowledge(id: string): Promise<TaskKnowledge> {
    return call(() => axios.get<TaskKnowledge>(taskUrl(id, "/knowledge")));
  }

  static draftFact(id: string, body: FactDraftBody): Promise<FactDraft> {
    return call(() => axios.post<FactDraft>(taskUrl(id, "/fact/draft"), body));
  }

  static saveFact(id: string, body: FactBody): Promise<SavedFact> {
    return call(() => axios.post<SavedFact>(taskUrl(id, "/fact"), body));
  }

  static rememberJoin(id: string, index: number): Promise<SavedFact> {
    return call(() => axios.post<SavedFact>(taskUrl(id, "/remember"), { index }));
  }

  static saveMetric(id: string, body: MetricBody): Promise<SavedMetric> {
    return call(() => axios.post<SavedMetric>(taskUrl(id, "/metric"), body));
  }

  static fixRun(body: FixRunBody): Promise<FixRunResult> {
    return call(() => axios.post<FixRunResult>(`${BASE}/fix_run`, body));
  }

  static pasteFlow(body: PasteFlowBody): Promise<PasteFlowResult> {
    return call(() => axios.post<PasteFlowResult>(`${BASE}/paste_flow`, body));
  }
}
