// The one answer or profile the dock's card shows, followed until its task ends, and the files
// dropped on the dock and the catalog tables picked there as the question's sources. Kept outside
// the dock so closing it loses none of them.
import { defineStore } from "pinia";
import { computed, ref } from "vue";
import {
  AssistantApi,
  type AskBody,
  type AssistantTask,
  type ProfileBody,
  type Verdict,
} from "../api/assistant.api";
import { FileManagerApi } from "../api/fileManager.api";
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

const POLL_MS = 1000;
// Past the ask's own wall clock on the on-device model (300 s).
const GIVE_UP_MS = 330_000;

export const useAssistantAskStore = defineStore("assistant-ask", () => {
  const task = ref<AssistantTask | null>(null);
  // The answer the person checked before, run again from the card shown, as a card of its own.
  const checked = ref<AssistantTask | null>(null);
  const error = ref<string | null>(null);
  const sending = ref(false);
  const files = ref<AskFile[]>([]);
  // Moves on every new task shown, so a poll for the one before stops.
  let followed = 0;

  const ended = (t: AssistantTask | null): boolean =>
    t !== null && (t.status === "done" || t.status === "failed");
  const waiting = computed(() => sending.value || (task.value !== null && !ended(task.value)));

  const follow = async (id: string, token: number, startedAt: number): Promise<void> => {
    while (token === followed) {
      try {
        const next = await AssistantApi.task(id);
        if (token !== followed) return;
        task.value = next;
        if (ended(next)) return;
      } catch (err) {
        if (token !== followed) return;
        error.value = failureLine(err, "The answer could not be read.");
        return;
      }
      if (Date.now() - startedAt > GIVE_UP_MS) {
        error.value = "The answer is taking longer than expected. Open My answers later to see it.";
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, POLL_MS));
    }
  };

  const begin = async (send: () => Promise<{ id: string }>, failure: string): Promise<void> => {
    const token = ++followed;
    error.value = null;
    task.value = null;
    checked.value = null;
    sending.value = true;
    try {
      const started = await send();
      if (token !== followed) return;
      sending.value = false;
      await follow(started.id, token, Date.now());
    } catch (err) {
      if (token === followed) error.value = failureLine(err, failure);
    } finally {
      if (token === followed) sending.value = false;
    }
  };

  const ask = (body: AskBody): Promise<void> =>
    begin(() => AssistantApi.ask(body), "The question could not be sent.");

  /** "What's in this table?": a profile of one file or table, followed like an answer. */
  const profile = (body: ProfileBody): Promise<void> =>
    begin(() => AssistantApi.profile(body), "The profile could not be started.");

  const show = async (id: string): Promise<void> => {
    const token = ++followed;
    error.value = null;
    sending.value = false;
    checked.value = null;
    await follow(id, token, Date.now());
  };

  const clear = (): void => {
    followed++;
    task.value = null;
    checked.value = null;
    error.value = null;
    sending.value = false;
  };

  /** The verdict core kept on a task shown, or none when it was taken back, so its card keeps it. */
  const judged = (id: string, verdict: Verdict | null, note: string | null): void => {
    const kept = verdict ? { verdict, note, at: new Date().toISOString() } : null;
    if (task.value?.id === id) {
      task.value = { ...task.value, verdict: kept, judged_before_rerun: false };
    }
    if (checked.value?.id === id) {
      checked.value = { ...checked.value, verdict: kept, judged_before_rerun: false };
    }
  };

  /** A forgotten answer leaves the dock; the other card, if one is shown, stays. */
  const forgot = (id: string): void => {
    if (checked.value?.id === id) checked.value = null;
    if (task.value?.id === id) {
      followed++;
      task.value = null;
      error.value = null;
      sending.value = false;
    }
  };

  const rerunning = ref(false);

  const rerun = async (): Promise<void> => {
    const current = task.value;
    if (!current) return;
    error.value = null;
    rerunning.value = true;
    try {
      const fresh = await AssistantApi.rerun(current.id);
      if (task.value?.id === fresh.id) task.value = fresh;
    } catch (err) {
      error.value = failureLine(err, "The flow could not be run again.");
    } finally {
      rerunning.value = false;
    }
  };

  /** The answer the person checked before, run again on today's data and shown as its own card. */
  const rerunChecked = async (id: string): Promise<void> => {
    const shownWith = task.value?.id ?? null;
    error.value = null;
    rerunning.value = true;
    try {
      const fresh = await AssistantApi.rerun(id);
      if ((task.value?.id ?? null) === shownWith) checked.value = fresh;
    } catch (err) {
      error.value = failureLine(err, "The answer you checked could not be run again.");
    } finally {
      rerunning.value = false;
    }
  };

  const uploading = ref(0);

  /** Upload a file dropped or picked on the dock and offer it as a source of the question. */
  const upload = async (file: File): Promise<void> => {
    if (!ASK_SUFFIXES.some((suffix) => file.name.toLowerCase().endsWith(suffix))) {
      error.value = `${file.name} is not a CSV, Excel or Parquet file.`;
      return;
    }
    uploading.value++;
    try {
      const saved = await FileManagerApi.uploadFile(file, undefined, { unique: true });
      if (!files.value.some((f) => f.path === saved.filepath)) {
        files.value = [...files.value, { name: saved.filename, path: saved.filepath }];
      }
    } catch (err) {
      error.value = failureLine(err, `${file.name} could not be uploaded.`);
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
  const sourcesWith = (pageTables: AskTable[]): { files: string[]; table_ids: number[] } => ({
    files: files.value.map((f) => f.path),
    table_ids: askTablesWith(pageTables, pickedTables.value).map((t) => t.id),
  });

  return {
    task,
    checked,
    error,
    sending,
    waiting,
    files,
    uploading,
    rerunning,
    pickedTables,
    ask,
    profile,
    show,
    clear,
    judged,
    forgot,
    rerun,
    rerunChecked,
    upload,
    removeFile,
    addTable,
    removeTable,
    sourcesWith,
  };
});
