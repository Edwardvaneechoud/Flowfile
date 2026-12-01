// Sample datasets and their loads; polling lives here so a load reports after the dialog closes.
import { defineStore } from "pinia";
import { computed, ref } from "vue";
import { ElMessage } from "element-plus";
import { SamplesApi, type SampleJob, type SamplesOverview } from "../api/samples.api";
import { useCatalogStore } from "./catalog-store";

const POLL_MS = 700;
function apiMessage(error: unknown, fallback: string): string {
  const detail = (error as { response?: { data?: { detail?: unknown } } })?.response?.data?.detail;
  return typeof detail === "string" && detail ? detail : fallback;
}

export const useSampleDataStore = defineStore("sample-data", () => {
  const overview = ref<SamplesOverview | null>(null);
  const loading = ref(false);
  const loadError = ref<string | null>(null);
  const dialogOpen = ref(false);
  const jobs = ref<SampleJob[]>([]);
  const busy = ref<Set<string>>(new Set());
  let pollTimer: ReturnType<typeof setTimeout> | null = null;

  const runningJob = computed(() => jobs.value.find((j) => j.status === "running") ?? null);
  const canManage = computed(() => overview.value?.can_manage ?? false);

  async function refresh() {
    loading.value = true;
    try {
      const fresh = await SamplesApi.overview();
      overview.value = fresh;
      loadError.value = null;
      mergeJobs(fresh.jobs);
      if (runningJob.value) schedulePoll();
    } catch (error) {
      loadError.value = apiMessage(error, "Couldn't load the sample datasets.");
    } finally {
      loading.value = false;
    }
  }

  function mergeJobs(incoming: SampleJob[]) {
    const byId = new Map(jobs.value.map((j) => [j.id, j]));
    for (const job of incoming) byId.set(job.id, job);
    jobs.value = [...byId.values()].sort((a, b) => b.started_at - a.started_at);
  }

  function open() {
    dialogOpen.value = true;
    void refresh();
  }

  function schedulePoll() {
    if (pollTimer) return;
    pollTimer = setTimeout(poll, POLL_MS);
  }

  async function poll() {
    pollTimer = null;
    const job = runningJob.value;
    if (!job) return;
    try {
      const fresh = await SamplesApi.job(job.id);
      mergeJobs([fresh]);
      if (fresh.status === "running") {
        schedulePoll();
      } else {
        await finished(fresh);
      }
    } catch {
      schedulePoll();
    }
  }

  async function finished(job: SampleJob) {
    const title =
      overview.value?.datasets.find((d) => d.key === job.dataset)?.title ?? "Sample data";
    const label = job.scale === null ? title : `${title} at scale factor ${job.scale}`;
    const seconds = Math.max(1, Math.round((job.finished_at ?? job.started_at) - job.started_at));
    if (job.status === "done") {
      ElMessage.success(
        `${label} loaded: ${job.tables_done} tables, ${job.rows_written.toLocaleString()} rows in ${seconds}s`,
      );
    } else if (job.status === "failed") {
      ElMessage.error(`${label} could not be loaded: ${job.error ?? "unknown error"}`);
    } else if (job.status === "cancelled") {
      ElMessage.info(`Loading ${label} was cancelled; nothing was kept.`);
    }
    await Promise.all([refresh(), useCatalogStore().initialize(true)]);
  }

  async function load(dataset: string, scale: number | null) {
    const key = `${dataset}:${scale}`;
    busy.value = new Set([...busy.value, key]);
    try {
      const job = await SamplesApi.load(dataset, scale);
      mergeJobs([job]);
      schedulePoll();
    } catch (error) {
      ElMessage.error(apiMessage(error, "Couldn't start loading the sample data."));
    } finally {
      busy.value = new Set([...busy.value].filter((k) => k !== key));
    }
  }

  async function cancel(jobId: string) {
    try {
      mergeJobs([await SamplesApi.cancel(jobId)]);
    } catch (error) {
      ElMessage.error(apiMessage(error, "Couldn't cancel the load."));
    }
  }

  async function remove(dataset: string, scale: number | null) {
    const key = `${dataset}:${scale}`;
    busy.value = new Set([...busy.value, key]);
    try {
      const removed = await SamplesApi.remove(dataset, scale);
      jobs.value = jobs.value.filter((j) => !(j.dataset === dataset && j.scale === scale));
      ElMessage.success(
        removed.tables === 1 ? "Removed 1 table." : `Removed ${removed.tables} tables.`,
      );
      await Promise.all([refresh(), useCatalogStore().initialize(true)]);
    } catch (error) {
      ElMessage.error(apiMessage(error, "Couldn't remove the sample data."));
    } finally {
      busy.value = new Set([...busy.value].filter((k) => k !== key));
    }
  }

  function isBusy(dataset: string, scale: number | null) {
    return busy.value.has(`${dataset}:${scale}`);
  }

  return {
    overview,
    loading,
    loadError,
    dialogOpen,
    jobs,
    runningJob,
    canManage,
    refresh,
    open,
    load,
    cancel,
    remove,
    isBusy,
  };
});
