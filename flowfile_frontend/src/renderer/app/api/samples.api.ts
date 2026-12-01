// Sample data API: one function per route of routes/catalog_samples.py (no trailing slashes)
import axios from "../services/axios.config";

export interface SampleTable {
  name: string;
  description: string;
  rows: number;
}

export interface SampleScale {
  scale: number;
  label: string;
  schema_name: string;
  rows: number;
  estimated_bytes: number;
  tables: SampleTable[];
  installed: boolean;
}

export interface InstalledSample {
  schema_name: string;
  scale: number | null;
  namespace_id: number;
  catalog: string;
  tables: number;
  rows: number;
  size_bytes: number;
  legacy: boolean;
}

export type SampleJobStatus = "running" | "done" | "failed" | "cancelled";

export interface SampleJob {
  id: string;
  dataset: string;
  scale: number | null;
  schema_name: string;
  status: SampleJobStatus;
  step: string;
  table: string | null;
  tables_done: number;
  tables_total: number;
  rows_written: number;
  rows_total: number;
  started_at: number;
  finished_at: number | null;
  error: string | null;
  namespace_id: number | null;
}

export interface SampleDataset {
  key: string;
  title: string;
  tagline: string;
  description: string;
  kind: "starter" | "benchmark";
  tables: SampleTable[];
  flows: string[];
  estimated_rows: number;
  estimated_bytes: number;
  scales: SampleScale[];
  default_scale: number | null;
  installed: InstalledSample[];
}

export interface SamplesOverview {
  catalog: string;
  can_manage: boolean;
  free_bytes: number | null;
  datasets: SampleDataset[];
  jobs: SampleJob[];
}

export interface SampleRemoved {
  removed: boolean;
  tables: number;
  flows: number;
  schedules: number;
  namespaces: number;
}

export interface BenchmarkQuery {
  number: number;
  title: string;
  description: string;
  sql: string;
}

export const SamplesApi = {
  async overview(): Promise<SamplesOverview> {
    return (await axios.get<SamplesOverview>("/catalog/samples")).data;
  },
  async load(dataset: string, scale: number | null): Promise<SampleJob> {
    return (await axios.post<SampleJob>(`/catalog/samples/${dataset}/load`, { scale })).data;
  },
  async job(jobId: string): Promise<SampleJob> {
    return (await axios.get<SampleJob>(`/catalog/samples/jobs/${jobId}`)).data;
  },
  async cancel(jobId: string): Promise<SampleJob> {
    return (await axios.post<SampleJob>(`/catalog/samples/jobs/${jobId}/cancel`)).data;
  },
  async remove(dataset: string, scale: number | null): Promise<SampleRemoved> {
    const params = scale === null ? {} : { scale };
    return (await axios.delete<SampleRemoved>(`/catalog/samples/${dataset}`, { params })).data;
  },
  async benchmarkQueries(scale: number): Promise<BenchmarkQuery[]> {
    return (
      await axios.get<BenchmarkQuery[]>("/catalog/samples/tpch/queries", { params: { scale } })
    ).data;
  },
};
