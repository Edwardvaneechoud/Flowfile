// Catalog Store - Manages catalog tree, flow registrations, favorites, follows, and run history
import { scopedKey } from "../../config/basePath";
import { defineStore } from "pinia";
import type { AxiosRequestConfig } from "axios";
import { CatalogApi } from "../api/catalog.api";
import { ARTIFACT_VERSIONS_PAGE_SIZE } from "../views/CatalogView/artifactVersions";
import type {
  ActiveFlowRun,
  ArtifactPruneResult,
  ArtifactVersionInfo,
  CatalogStats,
  CatalogTab,
  CatalogTable,
  CatalogTablePreview,
  CatalogVisualization,
  DeltaTableHistory,
  ExternalCatalogSyncResult,
  ExternalTable,
  ExternalTableDetail,
  FlowRegistration,
  FlowRun,
  FlowRunDetail,
  FlowSchedule,
  GlobalArtifact,
  NamespaceTree,
  PaginatedFlowRuns,
  SchedulerStatus,
  VisualizationCreatePayload,
  VisualizationUpdatePayload,
  VizSourceDescriptor,
} from "../types";

const externalTableRequests: Record<string, number> = {};
// When each schema's tables last arrived, by this browser's clock; a list older than a minute is asked for again.
const externalTablesArrived: Record<string, number> = {};
export const EXTERNAL_TABLES_STALE_MS = 60_000;
let externalTableDetailRequest = 0;

/** The sentence core answered with (a 422's string detail), else the fallback. */
function detailText(e: any, fallback: string): string {
  const detail = e?.response?.data?.detail;
  return typeof detail === "string" ? detail : fallback;
}

// Monotonic token guarding the artifact-versions fetch against out-of-order responses.
let artifactVersionsRequestToken = 0;

// Monotonic token guarding table previews against superseded requests and selections.
let tablePreviewRequestToken = 0;

// Selected history follows the artifact-versions request ownership idiom.
let tableHistoryRequestToken = 0;

// A tree refresh that resolves after a newer one must not put the older tree back.
let treeRequestToken = 0;

// Newest overview wins; a slice whose own loader started while one was out keeps its newer data.
let overviewRequestToken = 0;
const sliceRequests = {
  flows: 0,
  tables: 0,
  stats: 0,
  favorites: 0,
  schedules: 0,
  activeRuns: 0,
  schedulers: 0,
};

// Newest request wins for each slice below; a response for an item no longer selected is dropped too.
let runsRequestToken = 0;
let flowRunsRequestToken = 0;
let flowSchedulesRequestToken = 0;
let flowArtifactsRequestToken = 0;
let runDetailRequestToken = 0;
let scheduleDetailRequestToken = 0;
let scheduleRunsRequestToken = 0;
// Cache ownership is per table: background maintenance must not cancel the selected read.
const tableHistoryCacheRequests: Record<number, symbol> = {};

/** A runs trigger filter as the runs route takes it: `schedule:<id>` names a schedule, anything else a run type. */
function triggerFilterParams(filter: string | null): { scheduleId?: number; runType?: string } {
  if (!filter) return {};
  if (filter.startsWith("schedule:")) return { scheduleId: Number(filter.split(":")[1]) };
  return { runType: filter };
}

// Re-entering the catalog within this window reuses the last overview instead of refetching.
export const OVERVIEW_TTL_MS = 30_000;

/** The catalog items a route can select, which `holdsItem` looks up in the loaded overview. */
export type CatalogItemKind = "namespace" | "table" | "flow" | "schedule" | "artifact";

/** A schema's tables as a catalog kept elsewhere listed them, keyed `"<catalogId>:<schemaId>"`. */
export interface ExternalTablesState {
  tables: ExternalTable[];
  listedAt: string | null;
  loading: boolean;
  error: string | null;
}

interface CatalogState {
  externalTables: Record<string, ExternalTablesState>;
  externalTable: ExternalTableDetail | null;
  externalTableError: string | null;
  tree: NamespaceTree[];
  allFlows: FlowRegistration[];
  favorites: FlowRegistration[];
  following: FlowRegistration[];
  runs: FlowRun[];
  runsTotal: number;
  runsTotalSuccess: number;
  runsTotalFailed: number;
  runsTotalRunning: number;
  runsTotalCancelled: number;
  runsPage: number;
  runsPageSize: number;
  runsTriggerFilter: string | null;
  runsSearch: string | null;
  runsError: string | null;
  /** The flow page's runs, apart from the global `runs` page; `flowRunsFlowId` names the flow they belong to. */
  flowRunsFlowId: number | null;
  flowRunsData: PaginatedFlowRuns | null;
  flowRunsPage: number;
  flowRunsTriggerFilter: string | null;
  flowRunsError: string | null;
  /** Newest run of that flow with a snapshot, read off its first unfiltered page only. */
  flowLatestSnapshotRunId: number | null;
  stats: CatalogStats | null;
  selectedFlowId: number | null;
  selectedRunId: number | null;
  selectedRunDetail: FlowRunDetail | null;
  runDetailError: string | null;
  selectedArtifactId: number | null;
  selectedArtifact: GlobalArtifact | null;
  flowArtifacts: GlobalArtifact[];
  flowArtifactsFlowId: number | null;
  loadingArtifacts: boolean;
  artifactVersions: ArtifactVersionInfo[];
  artifactVersionsTotal: number;
  artifactVersionsPage: number;
  artifactVersionsRef: string | null;
  artifactVersionsNamespaceId: number | null;
  loadingArtifactVersions: boolean;
  selectedNamespaceId: number | null;
  selectedNamespace: NamespaceTree | null;
  selectedSemanticNamespaceId: number | null;
  selectedTableId: number | null;
  selectedTable: CatalogTable | null;
  tablePreview: CatalogTablePreview | null;
  loadingTablePreview: boolean;
  previewError: string | null;
  tableHistory: DeltaTableHistory | null;
  loadingTableHistory: boolean;
  tableHistoryStale: boolean;
  selectedVersion: number | null;
  allTables: CatalogTable[];
  schedules: FlowSchedule[];
  flowSchedules: FlowSchedule[];
  flowSchedulesFlowId: number | null;
  selectedScheduleId: number | null;
  selectedSchedule: FlowSchedule | null;
  scheduleDetailError: string | null;
  /** The schedule whose detail was fetched; until then `selectedSchedule` is its unconfirmed list row. */
  scheduleDetailLoadedId: number | null;
  scheduleRuns: FlowRun[];
  scheduleRunsScheduleId: number | null;
  scheduleRunsError: string | null;
  scheduleRunsTotal: number;
  scheduleRunsTotalSuccess: number;
  scheduleRunsTotalFailed: number;
  scheduleRunsTotalRunning: number;
  scheduleRunsTotalCancelled: number;
  scheduleRunsPage: number;
  scheduleRunsTriggerFilter: string | null;
  activeRuns: ActiveFlowRun[];
  // This install's scheduler first, then a remote catalog's, each saying whose once both are listed.
  schedulers: SchedulerStatus[];
  defaultNamespaceId: number | null;
  overviewLoadedAt: number | null;
  overviewError: string | null;
  treeLoaded: boolean;
  activeTab: CatalogTab;
  /** True only while the overview request is in flight; tree refreshes leave it alone. */
  loading: boolean;
  error: string | null;
  visualizationsByTable: Record<number, CatalogVisualization[]>;
  loadingVisualizations: boolean;
  visualizationLibrary: CatalogVisualization[];
  loadingVisualizationLibrary: boolean;
}

// Version history is cached in sessionStorage so a recently-loaded table shows its versions
// automatically on reopen (even after a reload) without re-reading object storage. Entries older than
// HISTORY_STALE_MS are still shown, but flagged as possibly stale (the refresh icon re-fetches).
export const HISTORY_CACHE_KEY = scopedKey("flowfile.catalog.tableHistory");
const HISTORY_STALE_MS = 5 * 60 * 1000;

type HistoryCacheEntry = { ts: number; history: DeltaTableHistory };

function readHistoryCache(): Record<string, HistoryCacheEntry> {
  try {
    const raw = sessionStorage.getItem(HISTORY_CACHE_KEY);
    return raw ? (JSON.parse(raw) as Record<string, HistoryCacheEntry>) : {};
  } catch {
    return {};
  }
}

function readCachedHistory(tableId: number): { history: DeltaTableHistory; stale: boolean } | null {
  const entry = readHistoryCache()[String(tableId)];
  if (!entry) return null;
  return { history: entry.history, stale: Date.now() - entry.ts > HISTORY_STALE_MS };
}

function writeCachedHistory(tableId: number, history: DeltaTableHistory): void {
  try {
    const cache = readHistoryCache();
    cache[String(tableId)] = { ts: Date.now(), history };
    sessionStorage.setItem(HISTORY_CACHE_KEY, JSON.stringify(cache));
  } catch {
    // ignore quota / serialization / unavailable sessionStorage
  }
}

export const useCatalogStore = defineStore("catalog", {
  state: (): CatalogState => ({
    externalTables: {},
    externalTable: null,
    externalTableError: null,
    tree: [],
    allFlows: [],
    favorites: [],
    following: [],
    runs: [],
    runsTotal: 0,
    runsTotalSuccess: 0,
    runsTotalFailed: 0,
    runsTotalRunning: 0,
    runsTotalCancelled: 0,
    runsPage: 1,
    runsPageSize: 25,
    runsTriggerFilter: null,
    runsSearch: null,
    runsError: null,
    flowRunsFlowId: null,
    flowRunsData: null,
    flowRunsPage: 1,
    flowRunsTriggerFilter: null,
    flowRunsError: null,
    flowLatestSnapshotRunId: null,
    stats: null,
    selectedFlowId: null,
    selectedRunId: null,
    selectedRunDetail: null,
    runDetailError: null,
    selectedArtifactId: null,
    selectedArtifact: null,
    flowArtifacts: [],
    flowArtifactsFlowId: null,
    loadingArtifacts: false,
    artifactVersions: [],
    artifactVersionsTotal: 0,
    artifactVersionsPage: 1,
    artifactVersionsRef: null,
    artifactVersionsNamespaceId: null,
    loadingArtifactVersions: false,
    selectedNamespaceId: null,
    selectedNamespace: null,
    selectedSemanticNamespaceId: null,
    selectedTableId: null,
    selectedTable: null,
    tablePreview: null,
    loadingTablePreview: false,
    previewError: null,
    tableHistory: null,
    loadingTableHistory: false,
    tableHistoryStale: false,
    selectedVersion: null,
    allTables: [],
    schedules: [],
    flowSchedules: [],
    flowSchedulesFlowId: null,
    selectedScheduleId: null,
    selectedSchedule: null,
    scheduleDetailError: null,
    scheduleDetailLoadedId: null,
    scheduleRuns: [],
    scheduleRunsScheduleId: null,
    scheduleRunsError: null,
    scheduleRunsTotal: 0,
    scheduleRunsTotalSuccess: 0,
    scheduleRunsTotalFailed: 0,
    scheduleRunsTotalRunning: 0,
    scheduleRunsTotalCancelled: 0,
    scheduleRunsPage: 1,
    scheduleRunsTriggerFilter: null,
    activeRuns: [],
    schedulers: [],
    defaultNamespaceId: null,
    overviewLoadedAt: null,
    overviewError: null,
    treeLoaded: false,
    activeTab: "runs",
    loading: false,
    error: null,
    visualizationsByTable: {},
    loadingVisualizations: false,
    visualizationLibrary: [],
    loadingVisualizationLibrary: false,
  }),

  getters: {
    /** The overview has landed once, so an empty slice it fills means empty, not "not loaded yet". */
    overviewLoaded: (state): boolean => state.overviewLoadedAt !== null,

    /** No overview has ever landed and the last attempt failed: views offer a retry. */
    overviewFailed: (state): boolean =>
      state.overviewLoadedAt === null && state.overviewError !== null,

    schedulerStatus: (state): SchedulerStatus | null => state.schedulers[0] ?? null,

    /** Where schedules made here run while this install's scheduler does not, as its server says; else null. */
    schedulesNote(): string | null {
      return (!this.schedulerStatus?.active && this.schedulerStatus?.note) || null;
    },

    selectedFlow: (state): FlowRegistration | null =>
      state.allFlows.find((f) => f.id === state.selectedFlowId) ?? null,

    /** The flow page's runs page when it holds that flow's runs, else null: the one ownership check. */
    flowRunsPageFor:
      (state) =>
      (flowId: number): PaginatedFlowRuns | null =>
        state.flowRunsFlowId === flowId ? state.flowRunsData : null,

    /** The selected run as far as it is known: its detail once loaded, else its row in a loaded runs list. */
    selectedRun: (state): FlowRun | FlowRunDetail | null => {
      const id = state.selectedRunId;
      if (id === null) return null;
      if (state.selectedRunDetail) return state.selectedRunDetail;
      return (
        state.runs.find((r) => r.id === id) ??
        state.flowRunsData?.items.find((r) => r.id === id) ??
        state.scheduleRuns.find((r) => r.id === id) ??
        null
      );
    },

    runsTotalPages: (state): number => Math.max(1, Math.ceil(state.runsTotal / state.runsPageSize)),

    getScheduleById:
      (state) =>
      (scheduleId: number): FlowSchedule | undefined =>
        state.schedules.find((s) => s.id === scheduleId),

    scheduleRunsTotalPages: (state): number =>
      Math.max(1, Math.ceil(state.scheduleRunsTotal / state.runsPageSize)),

    enrichedSchedules(state) {
      const activeScheduleIds = new Set(
        state.activeRuns.map((r) => r.schedule_id).filter((id) => id !== null),
      );
      // Registration-scoped: any active run of the flow (including manual/designer runs with no
      // schedule_id) blocks a new Run Now, even though the badge stays schedule-scoped.
      const activeRegistrationIds = new Set(
        state.activeRuns.map((r) => r.registration_id).filter((id) => id !== null),
      );
      return state.schedules.map((s) => ({
        ...s,
        flowName:
          state.allFlows.find((f) => f.id === s.registration_id)?.name ??
          `Flow #${s.registration_id}`,
        isRunning: activeScheduleIds.has(s.id),
        isFlowRunning: activeRegistrationIds.has(s.registration_id),
      }));
    },
  },

  actions: {
    /** Brings a catalog kept elsewhere in line with the other catalog; reloads the tree when a schema changed. */
    async syncExternalCatalog(
      catalogId: number,
      force = false,
    ): Promise<ExternalCatalogSyncResult | null> {
      try {
        const result = await CatalogApi.syncExternalCatalog(catalogId, force);
        if (
          force ||
          result.added.length ||
          result.gone.length ||
          result.back.length ||
          result.error
        )
          await this.loadTree();
        return result;
      } catch (e: any) {
        this.error = detailText(e, "Could not bring the catalog in line");
        return null;
      }
    },

    /** Whether a schema's tables were never listed here, or last arrived more than a minute ago. */
    externalTablesStale(catalogId: number, schemaId: number): boolean {
      const arrived = externalTablesArrived[`${catalogId}:${schemaId}`];
      return arrived === undefined || Date.now() - arrived > EXTERNAL_TABLES_STALE_MS;
    },

    /** A run in this tab finished and may have written into a catalog kept elsewhere: every list it holds is stale. */
    markExternalTablesStale() {
      for (const key of Object.keys(externalTablesArrived)) delete externalTablesArrived[key];
    },

    /** When the other catalog's list of a schema's tables was taken (core's UTC time), or null before one arrived. */
    externalTablesListedAt(catalogId: number, schemaId: number): string | null {
      return this.externalTables[`${catalogId}:${schemaId}`]?.listedAt ?? null;
    },

    /** The tables of one schema of a catalog kept elsewhere; the newest request for that schema wins. */
    async loadExternalTables(catalogId: number, schemaId: number, refresh = false) {
      const key = `${catalogId}:${schemaId}`;
      const token = (externalTableRequests[key] = (externalTableRequests[key] ?? 0) + 1);
      const before = this.externalTables[key];
      this.externalTables[key] = {
        tables: before?.tables ?? [],
        listedAt: before?.listedAt ?? null,
        loading: true,
        error: null,
      };
      try {
        const listed = await CatalogApi.getExternalTables(catalogId, schemaId, refresh);
        if (token !== externalTableRequests[key]) return;
        externalTablesArrived[key] = Date.now();
        this.externalTables[key] = {
          tables: listed.tables,
          listedAt: listed.listed_at,
          loading: false,
          error: null,
        };
      } catch (e: any) {
        if (token !== externalTableRequests[key]) return;
        this.externalTables[key] = {
          tables: [],
          listedAt: null,
          loading: false,
          error: detailText(e, "The catalog did not list its tables"),
        };
      }
    },

    /** One table's columns as the other catalog describes it; a newer request replaces an older answer. */
    async loadExternalTable(catalogId: number, schemaId: number, name: string) {
      const token = ++externalTableDetailRequest;
      this.externalTable = null;
      this.externalTableError = null;
      try {
        const detail = await CatalogApi.getExternalTable(catalogId, schemaId, name);
        if (token === externalTableDetailRequest) this.externalTable = detail;
      } catch (e: any) {
        if (token === externalTableDetailRequest)
          this.externalTableError = detailText(e, "The catalog did not describe this table");
      }
    },

    /** Refreshes the tree in place: the current tree stays shown until the new one replaces it. */
    async loadTree() {
      const token = ++treeRequestToken;
      this.error = null;
      try {
        const tree = await CatalogApi.getNamespaceTree();
        if (token !== treeRequestToken) return;
        this.tree = tree;
        this.treeLoaded = true;
      } catch (e: any) {
        if (token === treeRequestToken) this.error = e?.message ?? "Failed to load catalog tree";
      }
    },

    async loadAllFlows() {
      sliceRequests.flows++;
      try {
        this.allFlows = await CatalogApi.getFlows();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to load flows";
      }
    },

    async loadFavorites() {
      sliceRequests.favorites++;
      try {
        this.favorites = await CatalogApi.getFavorites();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to load favorites";
      }
    },

    async loadFollowing() {
      try {
        this.following = await CatalogApi.getFollowing();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to load following";
      }
    },

    /** The global runs page (Run History tab, StatsPanel); a flow page's runs are `loadFlowRuns`'. */
    async loadRuns() {
      const token = ++runsRequestToken;
      try {
        const offset = (this.runsPage - 1) * this.runsPageSize;
        const { scheduleId, runType } = triggerFilterParams(this.runsTriggerFilter);
        const result = await CatalogApi.getRuns(
          null,
          this.runsPageSize,
          offset,
          scheduleId,
          runType,
          this.runsSearch,
        );
        if (token !== runsRequestToken) return;
        this.applyRunsPage(result);
      } catch (e: any) {
        if (token !== runsRequestToken) return;
        this.error = e?.message ?? "Failed to load runs";
        this.runsError = this.error;
      }
    },

    /** One page of a flow's runs, kept apart so the global page and the flow page never show each other's. */
    async loadFlowRuns(flowId: number) {
      const token = ++flowRunsRequestToken;
      const newestFirst = this.flowRunsPage === 1 && !this.flowRunsTriggerFilter;
      try {
        const offset = (this.flowRunsPage - 1) * this.runsPageSize;
        const { scheduleId, runType } = triggerFilterParams(this.flowRunsTriggerFilter);
        const result = await CatalogApi.getRuns(
          flowId,
          this.runsPageSize,
          offset,
          scheduleId,
          runType,
        );
        if (token !== flowRunsRequestToken || this.selectedFlowId !== flowId) return;
        this.flowRunsData = result;
        this.flowRunsFlowId = flowId;
        this.flowRunsError = null;
        if (newestFirst) {
          this.flowLatestSnapshotRunId = result.items.find((r) => r.has_snapshot)?.id ?? null;
        }
      } catch (e: any) {
        if (token !== flowRunsRequestToken || this.selectedFlowId !== flowId) return;
        this.flowRunsError = e?.message ?? "Failed to load runs";
      }
    },

    /** Refreshes the global runs page and, while a flow is selected, that flow's page. */
    async refreshRuns() {
      const loads = [this.loadRuns()];
      if (this.selectedFlowId !== null) loads.push(this.loadFlowRuns(this.selectedFlowId));
      await Promise.all(loads);
    },

    setFlowRunsPage(page: number, flowId: number) {
      this.flowRunsPage = page;
      this.loadFlowRuns(flowId);
    },

    setFlowRunsTriggerFilter(filter: string | null, flowId: number) {
      this.flowRunsTriggerFilter = filter;
      this.flowRunsPage = 1;
      this.loadFlowRuns(flowId);
    },

    /**
     * Opens a flow's page: its runs, schedules and artifacts load, and a slice still holding
     * another flow's data is emptied first so the page shows a placeholder, never that flow's rows.
     * Nothing is awaited: each load fills its own slice and handles its own failure, and a view
     * reads readiness off the slice's owner id (`flowRunsPageFor`, `flowSchedulesFlowId`, …).
     */
    loadFlowDetail(flowId: number) {
      if (this.flowRunsFlowId !== flowId) {
        this.flowRunsFlowId = null;
        this.flowRunsData = null;
        this.flowRunsPage = 1;
        this.flowRunsTriggerFilter = null;
        this.flowLatestSnapshotRunId = null;
      }
      this.flowRunsError = null;
      if (this.flowSchedulesFlowId !== flowId) {
        this.flowSchedulesFlowId = null;
        this.flowSchedules = [];
      }
      if (this.flowArtifactsFlowId !== flowId) {
        this.flowArtifactsFlowId = null;
        this.flowArtifacts = [];
      }
      this.loadFlowRuns(flowId);
      this.loadFlowArtifacts(flowId);
      this.loadFlowSchedules(flowId);
    },

    applyRunsPage(result: PaginatedFlowRuns) {
      this.runsError = null;
      this.runs = result.items;
      this.runsTotal = result.total;
      this.runsTotalSuccess = result.total_success;
      this.runsTotalFailed = result.total_failed;
      this.runsTotalRunning = result.total_running;
      this.runsTotalCancelled = result.total_cancelled ?? 0;
    },

    setRunsPage(page: number) {
      this.runsPage = page;
      this.loadRuns();
    },

    setTriggerFilter(filter: string | null) {
      this.runsTriggerFilter = filter;
      this.runsPage = 1;
      this.loadRuns();
    },

    setRunsSearch(search: string | null) {
      this.runsSearch = search && search.trim() ? search.trim() : null;
      this.runsPage = 1;
      this.loadRuns();
    },

    /** Selects a run at once; its detail replaces the row it is shown from when it arrives. */
    async loadRunDetail(runId: number) {
      const token = ++runDetailRequestToken;
      if (this.selectedRunId !== runId) this.selectedRunDetail = null;
      this.selectedRunId = runId;
      this.runDetailError = null;
      try {
        const detail = await CatalogApi.getRunDetail(runId);
        if (token !== runDetailRequestToken || this.selectedRunId !== runId) return;
        this.selectedRunDetail = detail;
      } catch (e: any) {
        if (token !== runDetailRequestToken || this.selectedRunId !== runId) return;
        this.error = e?.message ?? "Failed to load run detail";
        this.runDetailError = this.error;
      }
    },

    clearRunSelection() {
      runDetailRequestToken++;
      this.selectedRunId = null;
      this.selectedRunDetail = null;
      this.runDetailError = null;
    },

    async loadStats() {
      sliceRequests.stats++;
      try {
        this.stats = await CatalogApi.getStats();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to load stats";
      }
    },

    async toggleFavorite(flowId: number) {
      const flow = this.allFlows.find((f) => f.id === flowId);
      if (!flow) return;
      try {
        if (flow.is_favorite) {
          await CatalogApi.removeFavorite(flowId);
        } else {
          await CatalogApi.addFavorite(flowId);
        }
        flow.is_favorite = !flow.is_favorite;
        // Update the flag in-place on tree nodes so we don't reset expanded state
        this.updateFavoriteInTree(flowId, flow.is_favorite);
        await Promise.all([this.loadFavorites(), this.loadStats()]);
      } catch (e: any) {
        this.error = e?.message ?? "Failed to toggle favorite";
      }
    },

    /** Update is_favorite on a flow within the tree without replacing the tree. */
    updateFavoriteInTree(flowId: number, isFavorite: boolean) {
      const walk = (nodes: NamespaceTree[]) => {
        for (const node of nodes) {
          for (const f of node.flows) {
            if (f.id === flowId) f.is_favorite = isFavorite;
          }
          walk(node.children);
        }
      };
      walk(this.tree);
    },

    /** Show a flow's new description wherever the flow is loaded, without replacing the tree. */
    applyFlowDescription(flow: Pick<FlowRegistration, "id" | "description" | "summary">) {
      const apply = (flows: FlowRegistration[]) => {
        for (const row of flows) {
          if (row.id !== flow.id) continue;
          row.description = flow.description;
          row.summary = flow.summary;
        }
      };
      const walk = (nodes: NamespaceTree[]) => {
        for (const node of nodes) {
          apply(node.flows);
          walk(node.children);
        }
      };
      [this.allFlows, this.favorites, this.following].forEach(apply);
      walk(this.tree);
    },

    /** A save may have copied the flow's description to its registration: read it again where it is loaded. */
    async refreshFlowDescription(flowId: number) {
      if (!this.allFlows.some((f) => f.id === flowId)) return;
      try {
        this.applyFlowDescription(await CatalogApi.getFlow(flowId));
      } catch {
        // The next load of the catalog brings it.
      }
    },

    async toggleTableFavorite(tableId: number) {
      const table = this.findTableInTree(tableId);
      if (!table) return;
      try {
        if (table.is_favorite) {
          await CatalogApi.removeTableFavorite(tableId);
        } else {
          await CatalogApi.addTableFavorite(tableId);
        }
        table.is_favorite = !table.is_favorite;
        if (this.selectedTable && this.selectedTable.id === tableId) {
          this.selectedTable.is_favorite = table.is_favorite;
        }
        const allTable = this.allTables.find((t) => t.id === tableId);
        if (allTable) allTable.is_favorite = table.is_favorite;
        await this.loadStats();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to toggle table favorite";
      }
    },

    async toggleFollow(flowId: number) {
      const flow = this.allFlows.find((f) => f.id === flowId);
      if (!flow) return;
      try {
        if (flow.is_following) {
          await CatalogApi.removeFollow(flowId);
        } else {
          await CatalogApi.addFollow(flowId);
        }
        flow.is_following = !flow.is_following;
        await Promise.all([this.loadFollowing(), this.loadTree()]);
      } catch (e: any) {
        this.error = e?.message ?? "Failed to toggle follow";
      }
    },

    async loadFlowArtifacts(registrationId: number) {
      const token = ++flowArtifactsRequestToken;
      const stale = () =>
        token !== flowArtifactsRequestToken || this.selectedFlowId !== registrationId;
      this.loadingArtifacts = true;
      try {
        const artifacts = await CatalogApi.getFlowArtifacts(registrationId);
        if (stale()) return;
        this.flowArtifacts = artifacts;
        this.flowArtifactsFlowId = registrationId;
      } catch {
        if (stale()) return;
        this.flowArtifacts = [];
        this.flowArtifactsFlowId = registrationId;
      } finally {
        if (token === flowArtifactsRequestToken) this.loadingArtifacts = false;
      }
    },

    async selectArtifact(artifactId: number) {
      this.selectedArtifactId = artifactId;
      const local =
        this.flowArtifacts.find((a) => a.id === artifactId) ??
        this.findArtifactInTree(artifactId) ??
        null;
      this.selectedArtifact = local;
      if (local) return;
      // The tree carries one row per family, so a link minted against an older
      // version's id misses. Resolve that row and land on its family instead.
      try {
        const row = await CatalogApi.getArtifactById(artifactId);
        if (this.selectedArtifactId !== artifactId) return;
        const match = this.findArtifactByName(row.name, row.namespace_id ?? null);
        if (match) {
          this.selectedArtifact = match;
          this.selectedArtifactId = match.id;
        }
      } catch {
        // Id no longer resolves (deleted, or not visible to this user).
      }
    },

    clearArtifactSelection() {
      this.selectedArtifactId = null;
      this.selectedArtifact = null;
      this.clearArtifactVersions();
    },

    // -- Artifact version actions --

    clearArtifactVersions() {
      artifactVersionsRequestToken++;
      this.artifactVersions = [];
      this.artifactVersionsTotal = 0;
      this.artifactVersionsPage = 1;
      this.artifactVersionsRef = null;
      this.artifactVersionsNamespaceId = null;
    },

    /**
     * Load one page of an artifact's version history. `ref` may be namespace-qualified.
     * A superseded request's response is dropped: rows landing under another
     * artifact's panel would point the per-row delete/restore actions at it.
     */
    async loadArtifactVersions(ref: string, namespaceId: number | null, page = 1) {
      const token = ++artifactVersionsRequestToken;
      this.artifactVersionsRef = ref;
      this.artifactVersionsNamespaceId = namespaceId;
      this.artifactVersionsPage = page;
      this.loadingArtifactVersions = true;
      try {
        const result = await CatalogApi.getArtifactVersions(
          ref,
          namespaceId,
          ARTIFACT_VERSIONS_PAGE_SIZE,
          (page - 1) * ARTIFACT_VERSIONS_PAGE_SIZE,
        );
        if (token !== artifactVersionsRequestToken) return;
        this.artifactVersions = result.all_versions;
        this.artifactVersionsTotal = result.total_versions;
      } catch (e: any) {
        if (token !== artifactVersionsRequestToken) return;
        this.artifactVersions = [];
        this.artifactVersionsTotal = 0;
        this.error = e?.response?.data?.detail ?? e?.message ?? "Failed to load model versions";
      } finally {
        if (token === artifactVersionsRequestToken) this.loadingArtifactVersions = false;
      }
    },

    /** Re-fetch the current (or a given) page of the loaded artifact's versions. */
    async reloadArtifactVersions(page?: number) {
      if (this.artifactVersionsRef === null) return;
      await this.loadArtifactVersions(
        this.artifactVersionsRef,
        this.artifactVersionsNamespaceId,
        page ?? this.artifactVersionsPage,
      );
    },

    setArtifactVersionsPage(page: number) {
      this.reloadArtifactVersions(page);
    },

    async deleteArtifactVersion(artifactId: number, force = false) {
      await CatalogApi.deleteArtifactVersion(artifactId, force);
    },

    async promoteArtifactVersion(artifactId: number) {
      return CatalogApi.promoteArtifactVersion(artifactId);
    },

    async pruneArtifactVersions(keep: number, dryRun: boolean): Promise<ArtifactPruneResult> {
      if (this.artifactVersionsRef === null) throw new Error("No artifact selected");
      return CatalogApi.pruneArtifactVersions(
        this.artifactVersionsRef,
        this.artifactVersionsNamespaceId,
        keep,
        dryRun,
      );
    },

    /**
     * Re-resolve the selected artifact after a version mutation: promote mints a
     * new latest row and a forced latest-version delete retires one, so the id
     * the panel was opened with can stop being the family's latest row.
     */
    async refreshSelectedArtifact() {
      const current = this.selectedArtifact;
      if (!current) return;
      await this.loadTree();
      const match = this.findArtifactByName(current.name, current.namespace_id);
      this.selectedArtifact = match;
      this.selectedArtifactId = match?.id ?? null;
    },

    /** Walk the namespace tree for the latest row of an artifact family. */
    findArtifactByName(name: string, namespaceId: number | null): GlobalArtifact | null {
      const walk = (nodes: NamespaceTree[]): GlobalArtifact | null => {
        for (const node of nodes) {
          for (const a of node.artifacts ?? []) {
            if (a.name === name && a.namespace_id === namespaceId) return a;
          }
          const nested = walk(node.children ?? []);
          if (nested) return nested;
        }
        return null;
      };
      return walk(this.tree);
    },

    // -- Catalog Table actions --

    async loadAllTables() {
      sliceRequests.tables++;
      try {
        this.allTables = await CatalogApi.getTables();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to load tables";
      }
    },

    cancelTablePreview() {
      tablePreviewRequestToken++;
      this.loadingTablePreview = false;
    },

    cancelTableHistory() {
      tableHistoryRequestToken++;
      this.loadingTableHistory = false;
    },

    selectTable(tableId: number | null) {
      this.cancelTablePreview();
      this.cancelTableHistory();
      this.selectedTableId = tableId;
      this.selectedFlowId = null;
      this.selectedRunId = null;
      this.selectedRunDetail = null;
      this.selectedArtifactId = null;
      this.selectedArtifact = null;
      this.clearNamespaceSelection();
      this.tablePreview = null;
      this.previewError = null;
      // Show recently-loaded version history automatically from the sessionStorage cache (flagged
      // stale after 5 min). Only the data preview stays gated for object-storage tables.
      const cachedHistory = tableId !== null ? readCachedHistory(tableId) : null;
      this.tableHistory = cachedHistory?.history ?? null;
      this.tableHistoryStale = cachedHistory?.stale ?? false;
      this.selectedVersion = null;

      if (tableId !== null) {
        this.selectedTable = this.findTableInTree(tableId) ?? null;
        const isPhysical = this.selectedTable?.table_type !== "virtual";
        const isRemote = !!this.selectedTable?.is_remote_storage;
        // Data preview: local auto-loads; object storage loads on demand (a button).
        if (isPhysical && !isRemote) {
          this.loadTablePreview(tableId);
        }
        // Version history auto-loads only when nothing is cached for this table.
        if (isPhysical && !this.tableHistory) {
          this.loadTableHistory(tableId);
        }
      } else {
        this.selectedTable = null;
      }
    },

    clearTableSelection() {
      this.cancelTablePreview();
      this.cancelTableHistory();
      this.selectedTableId = null;
      this.selectedTable = null;
      this.tablePreview = null;
      this.previewError = null;
      this.tableHistory = null;
      this.tableHistoryStale = false;
      this.selectedVersion = null;
    },

    async loadTablePreview(tableId: number, limit = 100) {
      const token = ++tablePreviewRequestToken;
      const version = this.selectedVersion;
      this.loadingTablePreview = true;
      this.previewError = null;
      try {
        const preview = await CatalogApi.getTablePreview(tableId, limit, version);
        if (token !== tablePreviewRequestToken) return;
        this.tablePreview = preview;
      } catch (e: any) {
        if (token !== tablePreviewRequestToken) return;
        this.tablePreview = null;
        this.previewError = e?.response?.data?.detail ?? "Failed to load preview.";
      } finally {
        if (token === tablePreviewRequestToken) this.loadingTablePreview = false;
      }
    },

    async loadTableHistory(tableId: number) {
      // Maintenance refreshes that table's cache without superseding the selected table's request.
      const token = this.selectedTableId === tableId ? ++tableHistoryRequestToken : null;
      const cacheToken = Symbol();
      tableHistoryCacheRequests[tableId] = cacheToken;
      if (token !== null) this.loadingTableHistory = true;
      try {
        const history = await CatalogApi.getTableHistory(tableId);
        if (history && tableHistoryCacheRequests[tableId] === cacheToken) {
          writeCachedHistory(tableId, history);
        }
        if (token === null || token !== tableHistoryRequestToken) return;
        this.tableHistory = history;
        this.tableHistoryStale = false;
      } catch {
        if (token === null || token !== tableHistoryRequestToken) return;
        this.tableHistory = null;
      } finally {
        if (token !== null && token === tableHistoryRequestToken) this.loadingTableHistory = false;
        if (tableHistoryCacheRequests[tableId] === cacheToken) {
          delete tableHistoryCacheRequests[tableId];
        }
      }
    },

    /** On-demand preview load (preview only; version history auto-loads + caches separately). */
    async loadSelectedPreview() {
      if (this.selectedTableId !== null) {
        await this.loadTablePreview(this.selectedTableId);
      }
    },

    /** Re-fetch version history for the selected table (refresh icon), updating the cache. */
    async refreshTableHistory() {
      if (this.selectedTableId !== null) {
        await this.loadTableHistory(this.selectedTableId);
      }
    },

    /** Refresh state after the edit surface wrote to a table (data, schema and version moved). */
    async handleTableEdited(table: CatalogTable) {
      if (this.selectedTableId === table.id) {
        this.cancelTablePreview();
        this.selectedTable = table;
        this.selectedVersion = null;
        if (!table.is_remote_storage) {
          this.loadTablePreview(table.id);
        } else {
          this.tablePreview = null;
          this.previewError = null;
        }
        await this.loadTableHistory(table.id);
      }
      await this.loadAllTables();
    },

    /** Restore a table to an earlier version, guarded by the version this window last saw. */
    async restoreTableVersion(tableId: number, version: number) {
      const expected =
        this.selectedTableId === tableId ? (this.tableHistory?.current_version ?? null) : null;
      const response = await CatalogApi.restoreTableVersion(tableId, {
        version,
        expected_version: expected,
      });
      await this.handleTableEdited(response.table);
      return response;
    },

    async optimizeTable(tableId: number, zOrderColumns?: string[] | null) {
      const result = await CatalogApi.optimizeTable(tableId, zOrderColumns);
      if (this.selectedTable && this.selectedTable.id === tableId) {
        this.selectedTable.size_bytes = result.size_bytes;
      }
      await this.loadTableHistory(tableId);
      await this.loadAllTables();
      return result;
    },

    async vacuumTable(tableId: number, retentionHours: number, dryRun: boolean, force = false) {
      const result = await CatalogApi.vacuumTable(tableId, retentionHours, dryRun, force);
      if (!dryRun) {
        if (this.selectedTable && this.selectedTable.id === tableId) {
          this.selectedTable.size_bytes = result.size_bytes;
        }
        await this.loadTableHistory(tableId);
        await this.loadAllTables();
      }
      return result;
    },

    /** Turn on the Delta change data feed; enable-only, so there is no matching disable. */
    async enableTableCdc(tableId: number) {
      const status = await CatalogApi.enableTableCdc(tableId);
      for (const table of [this.selectedTable, this.findTableInTree(tableId)]) {
        if (table && table.id === tableId) {
          table.cdc_enabled = status.cdc_enabled;
          table.cdc_enabled_version = status.cdc_enabled_version;
        }
      }
      await this.loadAllTables();
      return status;
    },

    selectVersion(version: number | null) {
      this.cancelTablePreview();
      // Viewing the current version is the same as viewing "latest". The plain latest
      // read stays valid after old versions are vacuumed, whereas a version-pinned read
      // can reference files that vacuum removed — so route current → latest (null).
      const current = this.tableHistory?.current_version ?? null;
      this.selectedVersion = version !== null && version === current ? null : version;
      if (this.selectedTableId === null) return;
      // Mirror selectTable: object-storage previews load on demand (the "Load preview"
      // button), never eagerly on a version click. Local tables still auto-load.
      if (this.selectedTable?.is_remote_storage) {
        this.tablePreview = null;
        this.previewError = null;
      } else {
        this.loadTablePreview(this.selectedTableId);
      }
    },

    /** Walk the namespace tree to find a table by ID. */
    findTableInTree(tableId: number): CatalogTable | null {
      for (const cat of this.tree) {
        for (const t of cat.tables ?? []) {
          if (t.id === tableId) return t;
        }
        for (const schema of cat.children) {
          for (const t of schema.tables ?? []) {
            if (t.id === tableId) return t;
          }
        }
      }
      return null;
    },

    /** Walk the namespace tree to find an artifact by ID. */
    findArtifactInTree(artifactId: number): GlobalArtifact | null {
      for (const cat of this.tree) {
        for (const a of cat.artifacts) {
          if (a.id === artifactId) return a;
        }
        for (const schema of cat.children) {
          for (const a of schema.artifacts) {
            if (a.id === artifactId) return a;
          }
        }
      }
      return null;
    },

    getNamespaceName(namespaceId: number): string | null {
      for (const cat of this.tree) {
        if (cat.id === namespaceId) return cat.name;
        for (const schema of cat.children) {
          if (schema.id === namespaceId) return schema.name;
        }
      }
      return null;
    },

    // -- Namespace (catalog) detail actions --

    findNamespaceInTree(namespaceId: number): NamespaceTree | null {
      return this.tree.find((c) => c.id === namespaceId) ?? null;
    },

    /** Whether the loaded overview holds this item (a namespace at any depth of the tree). */
    holdsItem(kind: CatalogItemKind, id: number): boolean {
      switch (kind) {
        case "namespace":
          return this.tree.some((c) => c.id === id || (c.children ?? []).some((s) => s.id === id));
        case "table":
          return this.findTableInTree(id) !== null;
        case "flow":
          return this.allFlows.some((flow) => flow.id === id);
        case "schedule":
          return this.getScheduleById(id) !== undefined;
        case "artifact":
          return this.findArtifactInTree(id) !== null;
      }
    },

    selectNamespace(namespaceId: number) {
      this.selectedNamespaceId = namespaceId;
      this.selectedNamespace = this.findNamespaceInTree(namespaceId);
      this.selectedFlowId = null;
      this.selectedRunId = null;
      this.selectedRunDetail = null;
      this.clearTableSelection();
      this.clearArtifactSelection();
      this.clearScheduleSelection();
    },

    clearNamespaceSelection() {
      this.selectedNamespaceId = null;
      this.selectedNamespace = null;
    },

    selectSemanticModel(namespaceId: number) {
      this.selectedSemanticNamespaceId = namespaceId;
      this.selectedFlowId = null;
      this.selectedRunId = null;
      this.selectedRunDetail = null;
      this.clearNamespaceSelection();
      this.clearTableSelection();
      this.clearArtifactSelection();
      this.clearScheduleSelection();
    },

    clearSemanticSelection() {
      this.selectedSemanticNamespaceId = null;
    },

    // -- Schedule actions --

    async loadSchedules() {
      sliceRequests.schedules++;
      try {
        this.schedules = await CatalogApi.getSchedules();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to load schedules";
      }
    },

    async loadFlowSchedules(registrationId: number) {
      const token = ++flowSchedulesRequestToken;
      const stale = () =>
        token !== flowSchedulesRequestToken || this.selectedFlowId !== registrationId;
      try {
        const schedules = await CatalogApi.getSchedules(registrationId);
        if (stale()) return;
        this.flowSchedules = schedules;
        this.flowSchedulesFlowId = registrationId;
      } catch (e: any) {
        if (stale()) return;
        this.error = e?.message ?? "Failed to load flow schedules";
        // A first load that failed ends the placeholder; a failed refresh keeps the list shown.
        if (this.flowSchedulesFlowId !== registrationId) {
          this.flowSchedules = [];
          this.flowSchedulesFlowId = registrationId;
        }
      }
    },

    // -- Schedule detail actions --

    /**
     * Selects a schedule at once from its row in `schedules` when it has one; the fetched detail
     * replaces it on arrival. Switching schedules empties the runs slice so the next one's runs
     * show a placeholder, never the previous schedule's.
     */
    async selectSchedule(scheduleId: number) {
      if (this.selectedScheduleId !== scheduleId) {
        this.clearScheduleSelection();
        this.selectedScheduleId = scheduleId;
        this.selectedSchedule = this.getScheduleById(scheduleId) ?? null;
      }
      this.selectedFlowId = null;
      this.selectedRunId = null;
      this.selectedRunDetail = null;
      this.clearTableSelection();
      this.clearArtifactSelection();
      this.clearNamespaceSelection();
      this.scheduleRunsPage = 1;
      await Promise.all([this.loadScheduleDetail(scheduleId), this.loadScheduleRuns(scheduleId)]);
    },

    async loadScheduleDetail(scheduleId: number) {
      const token = ++scheduleDetailRequestToken;
      const stale = () =>
        token !== scheduleDetailRequestToken || this.selectedScheduleId !== scheduleId;
      this.scheduleDetailError = null;
      try {
        const schedule = await CatalogApi.getSchedule(scheduleId);
        if (stale()) return;
        this.selectedSchedule = schedule;
        this.scheduleDetailLoadedId = scheduleId;
      } catch (e: any) {
        if (stale()) return;
        this.error = e?.message ?? "Failed to load schedule detail";
        this.scheduleDetailError = this.error;
        // A row never confirmed by its own fetch may be gone; a failed refresh keeps the detail shown.
        if (this.scheduleDetailLoadedId !== scheduleId) this.selectedSchedule = null;
      }
    },

    async loadScheduleRuns(scheduleId: number) {
      const token = ++scheduleRunsRequestToken;
      const stale = () =>
        token !== scheduleRunsRequestToken || this.selectedScheduleId !== scheduleId;
      try {
        const offset = (this.scheduleRunsPage - 1) * this.runsPageSize;
        const runType = this.scheduleRunsTriggerFilter ?? undefined;
        const result = await CatalogApi.getRuns(
          null,
          this.runsPageSize,
          offset,
          scheduleId,
          runType,
        );
        if (stale()) return;
        this.scheduleRuns = result.items;
        this.scheduleRunsTotal = result.total;
        this.scheduleRunsTotalSuccess = result.total_success;
        this.scheduleRunsTotalFailed = result.total_failed;
        this.scheduleRunsTotalRunning = result.total_running;
        this.scheduleRunsTotalCancelled = result.total_cancelled ?? 0;
        this.scheduleRunsScheduleId = scheduleId;
        this.scheduleRunsError = null;
      } catch (e: any) {
        if (stale()) return;
        this.error = e?.message ?? "Failed to load schedule runs";
        this.scheduleRunsError = this.error;
      }
    },

    setScheduleRunsPage(page: number, scheduleId: number) {
      this.scheduleRunsPage = page;
      this.loadScheduleRuns(scheduleId);
    },

    setScheduleTriggerFilter(filter: string | null, scheduleId: number) {
      this.scheduleRunsTriggerFilter = filter;
      this.scheduleRunsPage = 1;
      this.loadScheduleRuns(scheduleId);
    },

    clearScheduleSelection() {
      scheduleDetailRequestToken++;
      scheduleRunsRequestToken++;
      this.selectedScheduleId = null;
      this.selectedSchedule = null;
      this.scheduleDetailError = null;
      this.scheduleDetailLoadedId = null;
      this.scheduleRuns = [];
      this.scheduleRunsScheduleId = null;
      this.scheduleRunsError = null;
      this.scheduleRunsTotal = 0;
      this.scheduleRunsTotalSuccess = 0;
      this.scheduleRunsTotalFailed = 0;
      this.scheduleRunsTotalRunning = 0;
      this.scheduleRunsTotalCancelled = 0;
      this.scheduleRunsPage = 1;
      this.scheduleRunsTriggerFilter = null;
    },

    // -- Scheduler actions --

    async loadSchedulerStatus() {
      sliceRequests.schedulers++;
      try {
        this.schedulers = await CatalogApi.getSchedulers();
      } catch {
        // Non-critical — leave current state
      }
    },

    async startScheduler() {
      try {
        await CatalogApi.startScheduler();
        await this.loadSchedulerStatus();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to start scheduler";
      }
    },

    async stopScheduler() {
      try {
        await CatalogApi.stopScheduler();
        await this.loadSchedulerStatus();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to stop scheduler";
      }
    },

    // -- Active runs actions --

    async loadActiveRuns() {
      sliceRequests.activeRuns++;
      try {
        this.activeRuns = await CatalogApi.getActiveRuns();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to load active runs";
      }
    },

    async cancelRun(runId: number) {
      try {
        await CatalogApi.cancelRun(runId);
        await this.loadActiveRuns();
      } catch (e: any) {
        this.error = e?.message ?? "Failed to cancel run";
        // A remote run's refusal is its catalog's sentence, which the caller shows.
        if (runId < 0) throw e;
      }
    },

    selectFlow(flowId: number | null) {
      this.selectedFlowId = flowId;
      this.selectedRunId = null;
      this.selectedRunDetail = null;
      this.clearTableSelection();
      this.clearScheduleSelection();
      this.clearNamespaceSelection();
      if (flowId !== null) this.loadFlowDetail(flowId);
    },

    setActiveTab(tab: CatalogTab) {
      this.activeTab = tab;
      this.selectedFlowId = null;
      this.selectedRunId = null;
      this.selectedRunDetail = null;
      this.selectedArtifactId = null;
      this.selectedArtifact = null;
      this.clearTableSelection();
      this.clearScheduleSelection();
      this.clearNamespaceSelection();
      if (tab === "favorites") this.loadFavorites();
      else if (tab === "following") this.loadFollowing();
      else if (tab === "runs") this.loadRuns();
      else if (tab === "schedules") this.loadSchedules();
      else if (tab === "catalog") this.loadTree();
    },

    /**
     * The catalog's rows changed underneath the store (a project branch switch, pull, restore or
     * reload rewrote its flows): refetch now, and expire the cache so the next mount refetches
     * too should this load fail. `overviewLoadedAt` 0 keeps "loaded" true and the TTL expired.
     */
    async invalidateOverview() {
      if (this.overviewLoadedAt === null) return;
      this.overviewLoadedAt = 0;
      await this.initialize(true);
    },

    /**
     * Load everything the catalog screen needs in one request. Within OVERVIEW_TTL_MS of the
     * last load this is a no-op (back-navigation keeps the store's data); in-catalog mutations
     * refresh their own slices, so the cache only governs re-mounts. `force` bypasses it.
     */
    async initialize(force = false) {
      const fresh =
        this.overviewLoadedAt !== null && Date.now() - this.overviewLoadedAt < OVERVIEW_TTL_MS;
      if (fresh && !force) return;
      const token = ++overviewRequestToken;
      const before = { ...sliceRequests, tree: treeRequestToken, runs: runsRequestToken };
      this.loading = true;
      this.error = null;
      this.overviewError = null;
      try {
        const overview = await CatalogApi.getOverview(this.runsPageSize);
        if (token !== overviewRequestToken) return;
        const treeUntouched = treeRequestToken === before.tree;
        if (treeUntouched || !this.treeLoaded) {
          // Only a tree request older than this overview is cancelled.
          if (treeUntouched) treeRequestToken++;
          this.tree = overview.tree;
          this.treeLoaded = true;
        }
        if (sliceRequests.flows === before.flows) this.allFlows = overview.flows;
        if (sliceRequests.tables === before.tables) this.allTables = overview.tables;
        if (sliceRequests.stats === before.stats) this.stats = overview.stats;
        if (sliceRequests.favorites === before.favorites) this.favorites = overview.favorites;
        if (sliceRequests.schedules === before.schedules) this.schedules = overview.schedules;
        if (sliceRequests.activeRuns === before.activeRuns) this.activeRuns = overview.active_runs;
        if (sliceRequests.schedulers === before.schedulers) this.schedulers = overview.schedulers;
        this.defaultNamespaceId = overview.default_namespace_id;
        // The overview carries page 1 unfiltered; a persisted page/filter needs its own query.
        if (this.runsPage !== 1 || this.runsTriggerFilter || this.runsSearch) {
          await this.loadRuns();
          if (token !== overviewRequestToken) return;
        } else if (runsRequestToken === before.runs) {
          runsRequestToken++;
          this.applyRunsPage(overview.runs);
        }
        this.overviewLoadedAt = Date.now();
      } catch (e: any) {
        if (token !== overviewRequestToken) return;
        this.error = e?.message ?? "Failed to load catalog";
        this.overviewError = this.error;
      } finally {
        if (token === overviewRequestToken) this.loading = false;
      }
    },

    // ============== Visualizations ==============

    async loadVisualizations(tableId: number) {
      this.loadingVisualizations = true;
      try {
        const items = await CatalogApi.listVisualizationsForTable(tableId);
        this.visualizationsByTable = { ...this.visualizationsByTable, [tableId]: items };
      } finally {
        this.loadingVisualizations = false;
      }
    },

    async createVisualization(payload: VisualizationCreatePayload) {
      const created = await CatalogApi.createVisualization(payload);
      if (created.catalog_table_id !== null) {
        const current = this.visualizationsByTable[created.catalog_table_id] ?? [];
        this.visualizationsByTable = {
          ...this.visualizationsByTable,
          [created.catalog_table_id]: [created, ...current],
        };
      }
      // Refresh library so the catalog tab reflects the new entry.
      this.loadVisualizationLibrary().catch(() => undefined);
      return created;
    },

    async updateVisualization(
      vizId: number,
      payload: VisualizationUpdatePayload,
      opts?: { refreshLibrary?: boolean; config?: AxiosRequestConfig },
    ) {
      const updated = await CatalogApi.updateVisualization(vizId, payload, opts?.config);
      // Preserve the access stamp when the response lacks one (e.g. electron mode).
      const merge = (prev: CatalogVisualization): CatalogVisualization => ({
        ...updated,
        access: updated.access ?? prev.access,
      });
      if (updated.catalog_table_id !== null) {
        const current = this.visualizationsByTable[updated.catalog_table_id] ?? [];
        this.visualizationsByTable = {
          ...this.visualizationsByTable,
          [updated.catalog_table_id]: current.map((v) => (v.id === vizId ? merge(v) : v)),
        };
      }
      if (opts?.refreshLibrary === false) {
        // Autosave ticks patch the library in place instead of re-fetching it.
        this.visualizationLibrary = this.visualizationLibrary.map((v) =>
          v.id === vizId ? merge(v) : v,
        );
      } else {
        this.loadVisualizationLibrary().catch(() => undefined);
      }
      return updated;
    },

    async deleteVisualization(vizId: number) {
      await CatalogApi.deleteVisualization(vizId);
      // Drop from any per-table cache that might be holding it.
      const next = { ...this.visualizationsByTable };
      for (const tid of Object.keys(next)) {
        next[Number(tid)] = next[Number(tid)].filter((v) => v.id !== vizId);
      }
      this.visualizationsByTable = next;
      this.visualizationLibrary = this.visualizationLibrary.filter((v) => v.id !== vizId);
    },

    /** Make a dashboard's chart a chart of its own; the lists that hold it follow. */
    async detachVisualization(vizId: number) {
      const kept = await CatalogApi.detachVisualization(vizId);
      const own = { dashboard_id: kept.dashboard_id, dashboard_name: kept.dashboard_name };
      const next = { ...this.visualizationsByTable };
      for (const tid of Object.keys(next)) {
        next[Number(tid)] = next[Number(tid)].map((v) => (v.id === vizId ? { ...v, ...own } : v));
      }
      this.visualizationsByTable = next;
      this.visualizationLibrary = this.visualizationLibrary.map((v) =>
        v.id === vizId ? { ...v, ...own } : v,
      );
      return kept;
    },

    /** Remove a dashboard's own charts its saved layout no longer uses; the lists follow. */
    async pruneDashboardCharts(dashboardId: number) {
      const pruned = await CatalogApi.pruneDashboardCharts(dashboardId);
      const deleted = new Set(pruned.deleted);
      const released = new Set(pruned.released);
      if (!deleted.size && !released.size) return pruned;
      const settle = (items: CatalogVisualization[]) =>
        items
          .filter((v) => !deleted.has(v.id))
          .map((v) =>
            released.has(v.id) ? { ...v, dashboard_id: null, dashboard_name: null } : v,
          );
      const next = { ...this.visualizationsByTable };
      for (const tid of Object.keys(next)) next[Number(tid)] = settle(next[Number(tid)]);
      this.visualizationsByTable = next;
      this.visualizationLibrary = settle(this.visualizationLibrary);
      return pruned;
    },

    /** Always refetch: the worker caches fields per Delta version, so a
     * frontend cache keyed by source descriptor would go stale as soon as a
     * column is added to the table. */
    async loadVisualizationFields(source: VizSourceDescriptor) {
      const result = await CatalogApi.getVisualizationFields(source);
      return result.fields;
    },

    async loadVisualizationLibrary() {
      this.loadingVisualizationLibrary = true;
      try {
        this.visualizationLibrary = await CatalogApi.listVisualizationLibrary();
      } finally {
        this.loadingVisualizationLibrary = false;
      }
    },
  },
});
