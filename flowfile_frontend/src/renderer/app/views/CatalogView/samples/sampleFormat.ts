// Pure wording and numbers for the sample-data gallery.
import type {
  InstalledSample,
  SampleDataset,
  SampleJob,
  SampleScale,
} from "../../../api/samples.api";

/** 86_630 → "87K", 8_660_030 → "8.7M", 1_234 → "1.2K", 512 → "512". */
export function compactCount(n: number): string {
  const units: [number, string][] = [
    [1e9, "B"],
    [1e6, "M"],
    [1e3, "K"],
  ];
  for (const [size, suffix] of units) {
    if (n >= size) {
      const value = n / size;
      return `${value >= 10 ? Math.round(value) : Math.round(value * 10) / 10}${suffix}`;
    }
  }
  return String(Math.round(n));
}

/** A disk size as a rounded estimate: "~3 MB", "~290 MB", "~2.9 GB". */
export function approxBytes(bytes: number): string {
  const units: [number, string][] = [
    [1024 ** 4, "TB"],
    [1024 ** 3, "GB"],
    [1024 ** 2, "MB"],
    [1024, "KB"],
  ];
  for (const [size, suffix] of units) {
    if (bytes >= size) {
      const value = bytes / size;
      return `${value >= 10 ? Math.round(value) : Math.round(value * 10) / 10} ${suffix}`;
    }
  }
  return `${bytes} B`;
}

export function scaleName(scale: number | null): string {
  return scale === null ? "" : `SF ${scale >= 1 ? scale : String(scale)}`;
}

/** How far a load is, 0 to 1: rows written against rows expected, a finished load full. */
export function jobProgress(job: SampleJob): number {
  if (job.status === "done") return 1;
  if (job.rows_total <= 0) return 0;
  return Math.min(0.99, job.rows_written / job.rows_total);
}

/** One line under a running load's bar. */
export function jobLine(job: SampleJob): string {
  if (job.status === "running" && job.table) {
    return `${job.step} · table ${job.tables_done + 1} of ${job.tables_total} · ${compactCount(
      job.rows_written,
    )} of ~${compactCount(job.rows_total)} rows`;
  }
  return job.step;
}

/** Seconds since a load started (or until it finished) as "0:07" or "1:12:05". */
export function elapsed(job: SampleJob, nowSeconds: number): string {
  const total = Math.max(0, Math.round((job.finished_at ?? nowSeconds) - job.started_at));
  const hours = Math.floor(total / 3600);
  const minutes = Math.floor((total % 3600) / 60);
  const seconds = String(total % 60).padStart(2, "0");
  return hours > 0
    ? `${hours}:${String(minutes).padStart(2, "0")}:${seconds}`
    : `${minutes}:${seconds}`;
}

/** The installed copy of a dataset at `scale` (retail has one, at `null`). */
export function installedAt(dataset: SampleDataset, scale: number | null): InstalledSample | null {
  return dataset.installed.find((i) => (i.scale ?? null) === scale) ?? null;
}

/** A load for this dataset that is running or ended in the last minutes, newest first. */
export function jobFor(jobs: SampleJob[], dataset: string, scale: number | null): SampleJob | null {
  return jobs.find((j) => j.dataset === dataset && (j.scale ?? null) === scale) ?? null;
}

/** Tables a dataset holds at a scale, largest first, so the chips lead with what matters. */
export function tablesAt(dataset: SampleDataset, scale: SampleScale | null) {
  const tables = scale ? scale.tables : dataset.tables;
  return [...tables].sort((a, b) => b.rows - a.rows);
}

/** Why a scale cannot be loaded here, or null when it can. */
export function scaleRefusal(scale: SampleScale, freeBytes: number | null): string | null {
  if (freeBytes !== null && scale.estimated_bytes * 1.25 > freeBytes) {
    return `Needs about ${approxBytes(scale.estimated_bytes)}; ${approxBytes(freeBytes)} is free.`;
  }
  return null;
}

/** "Loaded · 8 tables · 8.7M rows · 287 MB". */
export function installedSummary(installed: InstalledSample): string {
  return `${installed.tables} tables · ${compactCount(installed.rows)} rows · ${approxBytes(
    installed.size_bytes,
  )}`;
}
