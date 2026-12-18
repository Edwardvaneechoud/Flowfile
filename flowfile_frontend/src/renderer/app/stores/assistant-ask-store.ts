// The assistant's tasks followed by id, and the files and tables added to the page's sources.
import { defineStore } from "pinia";
import { ref } from "vue";
import { AssistantApi, type AssistantTask } from "../api/assistant.api";
import { FileManagerApi } from "../api/fileManager.api";
import { sourcesOf } from "../features/assistant/answerCard";
import { isAssistantParked, onAssistantParking } from "../features/assistant/assistantParking";
import { failureLine } from "./assistant-requests";
import { onSessionEnd } from "./sessionScoped";
import { isPlainObject, isStringList } from "./stateGuards";
import { toPlainJson } from "../utils/structuredClone";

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

/**
 * Whether a new question changes the finished answer on the card: only while every source chosen in
 * the dock is one that answer read, or none is chosen, as with the page's own table under an answer
 * asked again with a picked one. A source added since that it did not read makes it a new question.
 */
export function followsAnswer(task: AssistantTask | null, chosen: AskSources): boolean {
  if (!task || task.kind !== "ask" || task.status !== "done" || task.tables.length === 0) {
    return false;
  }
  const own = sourcesOf(task);
  return (
    chosen.files.every((path) => own.files.includes(path)) &&
    chosen.table_ids.every((id) => own.table_ids.includes(id))
  );
}

const POLL_MS = 1000;
// Past the ask's own wall clock on the on-device model (300 s).
export const GIVE_UP_MS = 330_000;
export const TAKING_LONG =
  "The answer is taking longer than expected. Open History later to see it.";

const ended = (t: AssistantTask | null): boolean =>
  t !== null && (t.status === "done" || t.status === "failed");

/** What the ask store hands another window: every task's latest read, the answers forgotten, and
 * the files and tables added to the sources row. */
export interface AskState {
  tasks: Record<string, AssistantTask>;
  forgotten: string[];
  files: AskFile[];
  pickedTables: AskTable[];
}

const isTask = (id: string, raw: unknown): raw is AssistantTask =>
  isPlainObject(raw) &&
  raw.id === id &&
  typeof raw.kind === "string" &&
  typeof raw.status === "string" &&
  Array.isArray(raw.tables);

/** Reads another window's `AskState`, or null when any part of it is malformed. */
export const parseAskState = (raw: unknown): AskState | null => {
  if (!isPlainObject(raw)) return null;
  const { tasks, forgotten, files, pickedTables } = raw;
  const valid =
    isPlainObject(tasks) &&
    Object.entries(tasks).every(([id, task]) => isTask(id, task)) &&
    isStringList(forgotten) &&
    Array.isArray(files) &&
    files.every(
      (f) => isPlainObject(f) && typeof f.name === "string" && typeof f.path === "string",
    ) &&
    Array.isArray(pickedTables) &&
    pickedTables.every(
      (t) =>
        isPlainObject(t) &&
        typeof t.key === "string" &&
        typeof t.id === "number" &&
        typeof t.label === "string",
    );
  if (!valid) return null;
  return {
    tasks: tasks as Record<string, AssistantTask>,
    forgotten,
    files: (files as AskFile[]).map((f) => ({ name: f.name, path: f.path })),
    pickedTables: (pickedTables as AskTable[]).map((t) => ({
      key: t.key,
      id: t.id,
      label: t.label,
    })),
  };
};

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

  // A parked window mirrors another that follows the tasks; its own polls end.
  onAssistantParking((parking) => {
    if (parking) tokens.clear();
  });

  /**
   * Follows a task by id until it ends, keeping each read in `tasks`. Resolves once it ends or is no
   * longer followed, with the line to show when it could not be read or took too long, else null.
   * A parked window follows nothing.
   */
  const followTask = async (id: string): Promise<string | null> => {
    if (isAssistantParked()) return null;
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
        return TAKING_LONG;
      }
      await new Promise((resolve) => setTimeout(resolve, POLL_MS));
    }
    return null;
  };

  /** The answers forgotten in this window, which History leaves out of its list. */
  const forgotten = ref<string[]>([]);

  /** A forgotten answer leaves every card. */
  const forgot = (id: string): void => {
    unfollow(id);
    if (!forgotten.value.includes(id)) forgotten.value = [...forgotten.value, id];
    const rest = { ...tasks.value };
    delete rest[id];
    tasks.value = rest;
  };

  const files = ref<AskFile[]>([]);
  const uploading = ref(0);
  // Moves on each page change, so an upload that ends on another page adds nothing there.
  let page = 0;

  /**
   * Upload a file dropped or picked on the dock and offer it as a source of the question. Answers
   * the line to show when the file could not be added, else null.
   */
  const upload = async (file: File): Promise<string | null> => {
    if (!ASK_SUFFIXES.some((suffix) => file.name.toLowerCase().endsWith(suffix))) {
      return `${file.name} is not a CSV, Excel or Parquet file.`;
    }
    const addedOn = page;
    uploading.value++;
    try {
      const saved = await FileManagerApi.uploadFile(file, undefined, { unique: true });
      if (addedOn === page && !files.value.some((f) => f.path === saved.filepath)) {
        files.value = [...files.value, { name: saved.filename, path: saved.filepath }];
      }
      return null;
    } catch (err) {
      return failureLine(err, `${file.name} could not be uploaded.`);
    } finally {
      uploading.value--;
    }
  };

  const removeFile = (path: string): void => {
    files.value = files.value.filter((f) => f.path !== path);
  };

  // Catalog tables picked in the dock, from any page, beside the page's own. Each is for the next
  // question: the chat takes it out of the row once a send has read it (AiAssistant's handleSend).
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

  /** The files and tables added by hand belong to the page they were added on: a page change clears them. */
  const clearAdded = (): void => {
    page++;
    files.value = [];
    pickedTables.value = [];
  };

  /** The user changed: no task, answer or source of the one before stays. */
  const reset = (): void => {
    tokens.clear();
    tasks.value = {};
    forgotten.value = [];
    clearAdded();
  };
  onSessionEnd(reset);

  /** Every task's latest read and the row's files and tables, as plain JSON for another window. A
   * poll, an upload in flight and its File do not travel: a card follows its task again by id. */
  const exportState = (): AskState =>
    toPlainJson({
      tasks: tasks.value,
      forgotten: forgotten.value,
      files: files.value,
      pickedTables: pickedTables.value,
    });

  /** Takes another window's `exportState()` in place of what this one held, ending this one's polls;
   * false, and nothing changed, when it is malformed. */
  const importState = (value: unknown): boolean => {
    const next = parseAskState(value);
    if (next === null) return false;
    reset();
    tasks.value = next.tasks;
    forgotten.value = next.forgotten;
    files.value = next.files;
    pickedTables.value = next.pickedTables;
    return true;
  };

  return {
    exportState,
    importState,
    tasks,
    putTask,
    followTask,
    unfollow,
    files,
    uploading,
    pickedTables,
    forgot,
    forgotten,
    upload,
    removeFile,
    addTable,
    removeTable,
    sourcesWith,
    clearAdded,
  };
});
