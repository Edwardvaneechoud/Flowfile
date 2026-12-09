// The assistant's tasks followed by id, each until it ends, so cards anywhere can show them; the
// one answer or profile the Ask tab's card shows; and the files dropped on the dock and the catalog
// tables picked there as the question's sources. Kept outside the dock so closing it loses none
// of them.
import { defineStore } from "pinia";
import { computed, ref } from "vue";
import {
  AssistantApi,
  type AskBody,
  type AssistantTask,
  type ProfileBody,
} from "../api/assistant.api";
import { FileManagerApi } from "../api/fileManager.api";
import { sourcesOf } from "../features/assistant/answerCard";
import { failureLine } from "./assistant-requests";

export interface AskFile {
  name: string;
  path: string;
}

/** A catalog table in the dock's context, as the ask sends it. */
export interface AskTable {
  key: string;
  id: number;
  label: string;
}

// The files an ask reads (core's assistant/ask.py FILE_SUFFIXES).
export const ASK_SUFFIXES = [".csv", ".xlsx", ".xls", ".parquet"];

// The files and tables one question may read (core's assistant/ask.py MAX_SOURCES).
export const ASK_MAX_SOURCES = 6;

/** The tables a question reads: the page's own, then those picked in the dock, each once. */
export const askTablesWith = (page: AskTable[], picked: AskTable[]): AskTable[] => [
  ...page,
  ...picked.filter((table) => !page.some((t) => t.id === table.id)),
];

/** The sources a question names, as the ask sends them. */
export interface AskSources {
  files: string[];
  table_ids: number[];
}

const sameSet = <T>(a: T[], b: T[]): boolean => {
  const left = new Set(a);
  const right = new Set(b);
  return left.size === right.size && [...left].every((item) => right.has(item));
};

/**
 * Whether a new question changes the finished answer on the card: only while the sources chosen in
 * the dock are that answer's own, or none are chosen. A source added since makes it a new question.
 */
export function followsAnswer(task: AssistantTask | null, chosen: AskSources): boolean {
  if (!task || task.kind !== "ask" || task.status !== "done" || task.tables.length === 0) {
    return false;
  }
  if (chosen.files.length === 0 && chosen.table_ids.length === 0) return true;
  const own = sourcesOf(task);
  return sameSet(own.files, chosen.files) && sameSet(own.table_ids, chosen.table_ids);
}

const POLL_MS = 1000;
// Past the ask's own wall clock on the on-device model (300 s).
const GIVE_UP_MS = 330_000;

const ended = (t: AssistantTask | null): boolean =>
  t !== null && (t.status === "done" || t.status === "failed");

export const useAssistantAskStore = defineStore("assistant-ask", () => {
  // Every task followed, by id, with its latest read; a card anywhere shows one of these.
  const tasks = ref<Record<string, AssistantTask>>({});
  // One token per id: following an id again, or unfollow, ends the poll before.
  const tokens = new Map<string, number>();
  let lastToken = 0;

  /** Keeps a task's latest read, so every card showing it shows the same. */
  const putTask = (next: AssistantTask): void => {
    tasks.value = { ...tasks.value, [next.id]: next };
  };

  /** Stops following a task; its last read stays. */
  const unfollow = (id: string): void => {
    tokens.delete(id);
  };

  /**
   * Follows a task by id until it ends, keeping each read in `tasks`. Resolves once it ends or is no
   * longer followed, with the line to show when it could not be read or took too long, else null.
   */
  const followTask = async (id: string): Promise<string | null> => {
    const token = ++lastToken;
    tokens.set(id, token);
    const mine = (): boolean => tokens.get(id) === token;
    const startedAt = Date.now();
    while (mine()) {
      try {
        const next = await AssistantApi.task(id);
        if (!mine()) return null;
        putTask(next);
        if (ended(next)) {
          unfollow(id);
          return null;
        }
      } catch (err) {
        if (!mine()) return null;
        unfollow(id);
        return failureLine(err, "The answer could not be read.");
      }
      if (Date.now() - startedAt > GIVE_UP_MS) {
        unfollow(id);
        return "The answer is taking longer than expected. Open My answers later to see it.";
      }
      await new Promise((resolve) => setTimeout(resolve, POLL_MS));
    }
    return null;
  };

  // The Ask tab's card: one task of the map, by id.
  const shownId = ref<string | null>(null);
  const task = computed(() => (shownId.value ? (tasks.value[shownId.value] ?? null) : null));
  // The answer the person checked before, run again from the card shown, as a card of its own.
  const checked = ref<AssistantTask | null>(null);
  const error = ref<string | null>(null);
  const sending = ref(false);
  const files = ref<AskFile[]>([]);
  // Moves on every new task shown, so a late start for the one before is dropped.
  let turn = 0;

  const waiting = computed(() => sending.value || (task.value !== null && !ended(task.value)));

  const stopShown = (): void => {
    if (shownId.value) unfollow(shownId.value);
    shownId.value = null;
  };

  const showFollowed = async (id: string, mine: number): Promise<void> => {
    shownId.value = id;
    const failed = await followTask(id);
    if (mine === turn && failed) error.value = failed;
  };

  const begin = async (send: () => Promise<{ id: string }>, failure: string): Promise<void> => {
    const mine = ++turn;
    stopShown();
    error.value = null;
    checked.value = null;
    sending.value = true;
    try {
      const started = await send();
      if (mine !== turn) return;
      sending.value = false;
      await showFollowed(started.id, mine);
    } catch (err) {
      if (mine === turn) error.value = failureLine(err, failure);
    } finally {
      if (mine === turn) sending.value = false;
    }
  };

  const ask = (body: AskBody): Promise<void> =>
    begin(() => AssistantApi.ask(body), "The question could not be sent.");

  /** "What's in this table?": a profile of one file or table, followed like an answer. */
  const profile = (body: ProfileBody): Promise<void> =>
    begin(() => AssistantApi.profile(body), "The profile could not be started.");

  const show = async (id: string): Promise<void> => {
    const mine = ++turn;
    if (shownId.value !== id) stopShown();
    error.value = null;
    sending.value = false;
    checked.value = null;
    await showFollowed(id, mine);
  };

  const clear = (): void => {
    turn++;
    stopShown();
    checked.value = null;
    error.value = null;
    sending.value = false;
  };

  /** A forgotten answer leaves every card; the other card, if one is shown, stays. */
  const forgot = (id: string): void => {
    unfollow(id);
    const rest = { ...tasks.value };
    delete rest[id];
    tasks.value = rest;
    if (checked.value?.id === id) checked.value = null;
    if (shownId.value === id) {
      turn++;
      shownId.value = null;
      error.value = null;
      sending.value = false;
    }
  };

  const uploading = ref(0);

  /**
   * Upload a file dropped or picked on the dock and offer it as a source of the question. Answers
   * the line it left in `error` when the file could not be added, else null.
   */
  const upload = async (file: File): Promise<string | null> => {
    if (!ASK_SUFFIXES.some((suffix) => file.name.toLowerCase().endsWith(suffix))) {
      error.value = `${file.name} is not a CSV, Excel or Parquet file.`;
      return error.value;
    }
    uploading.value++;
    try {
      const saved = await FileManagerApi.uploadFile(file, undefined, { unique: true });
      if (!files.value.some((f) => f.path === saved.filepath)) {
        files.value = [...files.value, { name: saved.filename, path: saved.filepath }];
      }
      return null;
    } catch (err) {
      error.value = failureLine(err, `${file.name} could not be uploaded.`);
      return error.value;
    } finally {
      uploading.value--;
    }
  };

  const removeFile = (path: string): void => {
    files.value = files.value.filter((f) => f.path !== path);
  };

  // Catalog tables picked in the dock, from any page, beside the page's own.
  const pickedTables = ref<AskTable[]>([]);

  const addTable = (table: AskTable): void => {
    if (pickedTables.value.some((t) => t.id === table.id)) return;
    pickedTables.value = [...pickedTables.value, table];
  };

  const removeTable = (key: string): void => {
    pickedTables.value = pickedTables.value.filter((t) => t.key !== key);
  };

  /** A new question's sources: the dropped files, the page's tables and the picked ones, each once. */
  const sourcesWith = (pageTables: AskTable[]): AskSources => ({
    files: files.value.map((f) => f.path),
    table_ids: askTablesWith(pageTables, pickedTables.value).map((t) => t.id),
  });

  return {
    tasks,
    putTask,
    followTask,
    unfollow,
    task,
    checked,
    error,
    sending,
    waiting,
    files,
    uploading,
    pickedTables,
    ask,
    profile,
    show,
    clear,
    forgot,
    upload,
    removeFile,
    addTable,
    removeTable,
    sourcesWith,
  };
});
