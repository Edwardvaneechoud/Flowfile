// The assistant's tasks followed by id, and the files and tables added to the page's sources.
import { defineStore } from "pinia";
import { ref } from "vue";
import { AssistantApi, type AssistantTask } from "../api/assistant.api";
import { FileManagerApi } from "../api/fileManager.api";
import { sourcesOf } from "../features/assistant/answerCard";
import { isAssistantParked, onAssistantParking } from "../features/assistant/assistantParking";
import {
  isAskFile,
  isAskTable,
  plainFile,
  plainTable,
  type AskFile,
  type AskTable,
  type Attachments,
} from "./ask-attachments";
import { failureLine } from "./assistant-requests";
import { onSessionEnd } from "./sessionScoped";
import { isPlainObject, isStringList } from "./stateGuards";
import { toPlainJson } from "../utils/structuredClone";

export type { AskFile, AskTable } from "./ask-attachments";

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
  // The name kept with a remote catalog's table id: a picked one's, or one sent again from an answer.
  table_names?: Record<number, string>;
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

/** For another window: latest task reads, forgotten answers, and the row's files and tables. */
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
    files.every(isAskFile) &&
    Array.isArray(pickedTables) &&
    pickedTables.every(isAskTable);
  if (!valid) return null;
  return {
    tasks: tasks as Record<string, AssistantTask>,
    forgotten,
    files: (files as AskFile[]).map(plainFile),
    pickedTables: (pickedTables as AskTable[]).map(plainTable),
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

  /** Follows a task until it ends or is dropped, resolving to the line to show when it could not be
   * read or took too long, else null. A parked window follows nothing. */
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
  // Moves when the row is emptied, so an upload that ends after that adds nothing.
  let emptied = 0;
  // Files brought back from storage and not looked up since, by path.
  const unchecked = new Set<string>();

  /**
   * Upload a file dropped or picked on the dock and offer it as a source of the question. Answers
   * the line to show when the file could not be added, else null.
   */
  const upload = async (file: File): Promise<string | null> => {
    if (!ASK_SUFFIXES.some((suffix) => file.name.toLowerCase().endsWith(suffix))) {
      return `${file.name} is not a CSV, Excel or Parquet file.`;
    }
    const addedAt = emptied;
    uploading.value++;
    try {
      const saved = await FileManagerApi.uploadFile(file, undefined, { unique: true });
      if (addedAt === emptied && !files.value.some((f) => f.path === saved.filepath)) {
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

  /**
   * A new question's sources: the dropped files, the page's tables and the picked ones, each once. A
   * picked table of a remote catalog goes with its name, since a pick outlives the sign-in its id is of.
   */
  const sourcesWith = (pageTables: AskTable[]): AskSources => {
    const tables = askTablesWith(pageTables, pickedTables.value);
    const kept = tables.slice(pageTables.length).filter((t) => t.id < 0);
    return {
      files: files.value.map((f) => f.path),
      table_ids: tables.map((t) => t.id),
      ...(kept.length > 0
        ? { table_names: Object.fromEntries(kept.map((t) => [t.id, t.label])) }
        : {}),
    };
  };

  /** The files and tables added by hand belong to the chat: a new chat or another user empties them. */
  const clearAdded = (): void => {
    emptied++;
    unchecked.clear();
    files.value = [];
    pickedTables.value = [];
  };

  /** Puts back what the stored chat was given, in place of what the row holds. */
  const restoreAdded = (kept: Attachments | null | undefined): void => {
    clearAdded();
    if (!kept) return;
    files.value = kept.files;
    pickedTables.value = kept.tables;
    for (const file of kept.files) unchecked.add(file.path);
  };

  /** Takes out the files brought back from storage that are no longer on disk, once per restore, and
   * answers their names. A folder that cannot be listed says nothing, so its files stay. */
  const dropGoneFiles = async (): Promise<string[]> => {
    const waiting = files.value.filter((f) => unchecked.has(f.path));
    unchecked.clear();
    if (waiting.length === 0) return [];
    // Imported when used: most sends have nothing to look up.
    const { FileApi } = await import("../api/file.api");
    const folders = new Map<string, Promise<Set<string> | null>>();
    const gone: AskFile[] = [];
    for (const file of waiting) {
      const cut = Math.max(file.path.lastIndexOf("/"), file.path.lastIndexOf("\\"));
      if (cut < 0) continue;
      const folder = file.path.slice(0, cut) || "/";
      if (!folders.has(folder)) {
        folders.set(
          folder,
          FileApi.getLocalFiles(folder).then(
            (found) => new Set(found.map((f) => f.name)),
            () => null,
          ),
        );
      }
      const names = await folders.get(folder);
      if (names && !names.has(file.path.slice(cut + 1))) gone.push(file);
    }
    for (const file of gone) removeFile(file.path);
    return gone.map((f) => f.name);
  };

  /** The user changed: no task, answer or source of the one before stays. */
  const reset = (): void => {
    tokens.clear();
    tasks.value = {};
    forgotten.value = [];
    clearAdded();
  };
  onSessionEnd(reset);

  /** Task reads and the row's sources as JSON; polls and uploads stay, a card re-follows by id. */
  const exportState = (): AskState =>
    toPlainJson({
      tasks: tasks.value,
      forgotten: forgotten.value,
      files: files.value,
      pickedTables: pickedTables.value,
    });

  /** Takes another window's export, ending local polls; false, changing nothing, when malformed. */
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
    restoreAdded,
    dropGoneFiles,
  };
});
