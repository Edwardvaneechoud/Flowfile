// The one answer or profile the dock's card shows, followed until its task ends, and the files
// dropped on the dock as the question's sources. Kept outside the dock so closing it loses neither.
import { defineStore } from "pinia";
import { computed, ref } from "vue";
import {
  AssistantApi,
  refusalText,
  type AskBody,
  type AssistantTask,
  type ProfileBody,
  type Verdict,
} from "../api/assistant.api";
import { FileManagerApi } from "../api/fileManager.api";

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

const POLL_MS = 1000;
// Past the ask's own wall clock on the on-device model (300 s).
const GIVE_UP_MS = 330_000;

export const useAssistantAskStore = defineStore("assistant-ask", () => {
  const task = ref<AssistantTask | null>(null);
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
        error.value = refusalText(err, "The answer could not be read.");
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
    sending.value = true;
    try {
      const started = await send();
      if (token !== followed) return;
      sending.value = false;
      await follow(started.id, token, Date.now());
    } catch (err) {
      if (token === followed) error.value = refusalText(err, failure);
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
    await follow(id, token, Date.now());
  };

  const clear = (): void => {
    followed++;
    task.value = null;
    error.value = null;
    sending.value = false;
  };

  const judge = async (verdict: Verdict, note: string | null): Promise<void> => {
    const current = task.value;
    if (!current) return;
    try {
      const judged = await AssistantApi.verdict(current.id, verdict, note);
      if (task.value?.id === judged.id) task.value = judged;
    } catch (err) {
      error.value = refusalText(err, "The verdict could not be kept.");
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
      error.value = refusalText(err, "The flow could not be run again.");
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
      error.value = refusalText(err, `${file.name} could not be uploaded.`);
    } finally {
      uploading.value--;
    }
  };

  const removeFile = (path: string): void => {
    files.value = files.value.filter((f) => f.path !== path);
  };

  return {
    task,
    error,
    sending,
    waiting,
    files,
    uploading,
    rerunning,
    ask,
    profile,
    show,
    clear,
    judge,
    rerun,
    upload,
    removeFile,
  };
});
