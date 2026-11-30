// Axios wrappers for the /system/* admin endpoints (warm worker pool state +
// runtime resize, catalog DB snapshots). Mirrors the api/*.api.ts pattern:
// TS-side camelCase, snake_case mappers at the boundary. Paths match the
// FastAPI decorators exactly (no trailing slash) to avoid the 307 redirect trap.

import axios from "../services/axios.config";

const WORKER_POOL_URL = "/system/worker_pool";
const DB_BACKUPS_URL = "/system/db_backups";

export interface WorkerPoolMember {
  pid: number;
  state: "idle" | "busy";
  tasksServed: number;
  idleSeconds: number;
  rssMb: number | null;
}

export interface WorkerPoolState {
  enabled: boolean;
  size: number;
  idle: number;
  busy: number;
  activeTasks: number;
  tasksCompleted: number;
  members: WorkerPoolMember[];
  maxTasksPerMember: number;
  idleTtlSeconds: number;
  rssLimitMb: number;
  platformDefaultSize: number;
  envOverride: boolean;
  persisted: boolean;
}

interface PyWorkerPoolMember {
  pid: number;
  state: "idle" | "busy";
  tasks_served: number;
  idle_seconds: number;
  rss_mb: number | null;
}

interface PyWorkerPoolState {
  enabled: boolean;
  size: number;
  idle: number;
  busy: number;
  active_tasks: number;
  tasks_completed: number;
  members: PyWorkerPoolMember[];
  max_tasks_per_member: number;
  idle_ttl_seconds: number;
  rss_limit_mb: number;
  platform_default_size: number;
  env_override: boolean;
  persisted: boolean;
}

const fromPyMember = (raw: PyWorkerPoolMember): WorkerPoolMember => ({
  pid: raw.pid,
  state: raw.state,
  tasksServed: raw.tasks_served,
  idleSeconds: raw.idle_seconds,
  rssMb: raw.rss_mb,
});

const fromPy = (raw: PyWorkerPoolState): WorkerPoolState => ({
  enabled: raw.enabled,
  size: raw.size,
  idle: raw.idle,
  busy: raw.busy,
  activeTasks: raw.active_tasks,
  tasksCompleted: raw.tasks_completed,
  members: raw.members.map(fromPyMember),
  maxTasksPerMember: raw.max_tasks_per_member,
  idleTtlSeconds: raw.idle_ttl_seconds,
  rssLimitMb: raw.rss_limit_mb,
  platformDefaultSize: raw.platform_default_size,
  envOverride: raw.env_override,
  persisted: raw.persisted,
});

export async function getWorkerPool(): Promise<WorkerPoolState> {
  const response = await axios.get<PyWorkerPoolState>(WORKER_POOL_URL);
  return fromPy(response.data);
}

export async function setWorkerPool(size: number): Promise<WorkerPoolState> {
  const response = await axios.post<PyWorkerPoolState>(WORKER_POOL_URL, { size });
  return fromPy(response.data);
}

export type DbBackupKind = "migration" | "pre_update" | "manual" | "pre_apply" | "pre_restore";

export interface DbBackup {
  fileName: string;
  path: string;
  sizeBytes: number;
  createdAt: string;
  kind: DbBackupKind;
  fromRevision: string | null;
  toRevision: string | null;
  appVersion: string | null;
}

export interface PendingRestore {
  fileName: string | null;
  stagedAt: string | null;
}

export interface LastRestore {
  fileName: string | null;
  appliedAt: string | null;
  ok: boolean;
  error: string | null;
  /** The snapshot taken just before the restore, to undo it. */
  preRestore: string | null;
}

export interface DbBackupsStatus {
  directory: string;
  keep: number;
  enabled: boolean;
  backups: DbBackup[];
  restoreAvailable: boolean;
  pendingRestore: PendingRestore | null;
  lastRestore: LastRestore | null;
}

interface PyDbBackup {
  file_name: string;
  path: string;
  size_bytes: number;
  created_at: string;
  kind: DbBackupKind;
  from_revision: string | null;
  to_revision: string | null;
  app_version: string | null;
}

interface PyPendingRestore {
  file_name: string | null;
  staged_at: string | null;
}

interface PyLastRestore {
  file_name: string | null;
  applied_at: string | null;
  ok: boolean;
  error: string | null;
  pre_restore?: string | null;
}

interface PyDbBackupsStatus {
  directory: string;
  keep: number;
  enabled: boolean;
  backups: PyDbBackup[];
  restore_available?: boolean;
  pending_restore?: PyPendingRestore | null;
  last_restore?: PyLastRestore | null;
}

const fromPyBackup = (raw: PyDbBackup): DbBackup => ({
  fileName: raw.file_name,
  path: raw.path,
  sizeBytes: raw.size_bytes,
  createdAt: raw.created_at,
  kind: raw.kind,
  fromRevision: raw.from_revision,
  toRevision: raw.to_revision,
  appVersion: raw.app_version,
});

const fromPyPendingRestore = (raw: PyPendingRestore): PendingRestore => ({
  fileName: raw.file_name,
  stagedAt: raw.staged_at,
});

const fromPyBackups = (raw: PyDbBackupsStatus): DbBackupsStatus => ({
  directory: raw.directory,
  keep: raw.keep,
  enabled: raw.enabled,
  backups: raw.backups.map(fromPyBackup),
  restoreAvailable: raw.restore_available ?? false,
  pendingRestore: raw.pending_restore ? fromPyPendingRestore(raw.pending_restore) : null,
  lastRestore: raw.last_restore
    ? {
        fileName: raw.last_restore.file_name,
        appliedAt: raw.last_restore.applied_at,
        ok: raw.last_restore.ok,
        error: raw.last_restore.error,
        preRestore: raw.last_restore.pre_restore ?? null,
      }
    : null,
});

export async function listDbBackups(): Promise<DbBackupsStatus> {
  const response = await axios.get<PyDbBackupsStatus>(DB_BACKUPS_URL);
  return fromPyBackups(response.data);
}

export async function createDbBackup(reason: "manual" | "pre_update"): Promise<DbBackup> {
  const response = await axios.post<PyDbBackup>(DB_BACKUPS_URL, { reason });
  return fromPyBackup(response.data);
}

/** Stage a snapshot to replace the catalog database when core next starts; the caller restarts. */
export async function stageDbRestore(fileName: string): Promise<PendingRestore> {
  const response = await axios.post<PyPendingRestore>(`${DB_BACKUPS_URL}/restore`, {
    file_name: fileName,
  });
  return fromPyPendingRestore(response.data);
}

export async function cancelDbRestore(): Promise<boolean> {
  const response = await axios.delete<{ cancelled: boolean }>(`${DB_BACKUPS_URL}/restore`);
  return response.data.cancelled;
}

// The exchange store, where results cross between compute backends: `/system/exchange_store` (admin-only).
const EXCHANGE_STORE_URL = "/system/exchange_store";

export interface ExchangeStoreSaved {
  uri: string | null;
  connection: string | null;
  maxRows: number | null;
}

/** The store a run uses now, where it comes from, what is saved, and the S3 connections a store may use. */
export interface ExchangeStoreState {
  uri: string | null;
  connection: string | null;
  maxRows: number | null;
  /** Why the environment's row limit is not a whole number; every crossing is refused until it is fixed. */
  maxRowsError: string | null;
  source: "env" | "saved" | "hub" | "none";
  envOverride: boolean;
  saved: ExchangeStoreSaved;
  /** What this node's hub sets; it applies while nothing is saved here. */
  hub: ExchangeStoreSaved | null;
  connections: string[];
}

export interface ExchangeStoreInput {
  uri: string | null;
  connection: string | null;
  maxRows: number | null;
}

interface PyExchangeStoreSaved {
  uri: string | null;
  connection: string | null;
  max_rows: number | null;
}

interface PyExchangeStoreState {
  uri: string | null;
  connection: string | null;
  max_rows: number | null;
  max_rows_error?: string | null;
  source: "env" | "saved" | "hub" | "none";
  env_override: boolean;
  saved: PyExchangeStoreSaved;
  hub?: PyExchangeStoreSaved | null;
  connections: string[];
}

const fromPyExchangeStore = (raw: PyExchangeStoreState): ExchangeStoreState => ({
  uri: raw.uri,
  connection: raw.connection,
  maxRows: raw.max_rows,
  maxRowsError: raw.max_rows_error ?? null,
  source: raw.source,
  envOverride: raw.env_override,
  saved: { uri: raw.saved.uri, connection: raw.saved.connection, maxRows: raw.saved.max_rows },
  hub: raw.hub
    ? { uri: raw.hub.uri, connection: raw.hub.connection, maxRows: raw.hub.max_rows }
    : null,
  connections: raw.connections,
});

export async function getExchangeStore(): Promise<ExchangeStoreState> {
  const response = await axios.get<PyExchangeStoreState>(EXCHANGE_STORE_URL);
  return fromPyExchangeStore(response.data);
}

/** Saves the store; a null `uri` clears it. */
export async function setExchangeStore(input: ExchangeStoreInput): Promise<ExchangeStoreState> {
  const response = await axios.post<PyExchangeStoreState>(EXCHANGE_STORE_URL, {
    uri: input.uri,
    connection: input.connection,
    max_rows: input.maxRows,
  });
  return fromPyExchangeStore(response.data);
}
