<template>
  <div v-if="dataLoaded && nodeData" class="listbox-wrapper">
    <generic-node-settings
      v-model="nodeData"
      @update:model-value="handleGenericSettingsUpdate"
      @request-save="saveSettings"
    >
      <div class="main-part">
        <!-- Mode toggle -->
        <div class="mode-toggle">
          <button
            class="mode-btn"
            :class="{ active: mode === 'table' }"
            @click="switchMode('table')"
          >
            <i class="fa-solid fa-table"></i> Table
          </button>
          <button class="mode-btn" :class="{ active: mode === 'sql' }" @click="switchMode('sql')">
            <i class="fa-solid fa-code"></i> SQL
          </button>
        </div>

        <!-- Table mode -->
        <template v-if="mode === 'table'">
          <div class="catalog-field">
            <div class="catalog-label-row">
              <label class="catalog-label">Catalog / Schema</label>
              <ExternalCatalogBadge v-if="outsideExternal" :external="outsideExternal" />
            </div>
            <el-select
              v-model="selectedNamespaceId"
              size="small"
              placeholder="Select namespace"
              clearable
              data-testid="catalog-reader-namespace"
              @change="handleNamespaceChange"
            >
              <el-option-group v-for="(group, i) in namespaceGroups" :key="i" :label="group.label">
                <el-option
                  v-for="ns in group.rows"
                  :key="ns.id"
                  :label="ns.label"
                  :value="ns.id"
                  :disabled="ns.unavailableReason !== null"
                  :title="ns.unavailableReason ?? undefined"
                >
                  {{ ns.label }}
                </el-option>
              </el-option-group>
            </el-select>
            <p v-if="selectedUnavailableReason" class="unavailable-reason">
              {{ selectedUnavailableReason }}
            </p>
          </div>

          <div v-if="outsideSchema" class="catalog-field">
            <label class="catalog-label">Table</label>
            <el-select
              v-model="selectedOutsideName"
              size="small"
              placeholder="Select table"
              filterable
              :loading="outsideListing?.loading ?? false"
              data-testid="catalog-reader-outside-table"
              @change="handleOutsideTableChange"
            >
              <el-option v-for="name in outsideTableNames" :key="name" :label="name" :value="name">
                <i class="fa-solid fa-table catalog-option-icon"></i>
                {{ name }}
              </el-option>
            </el-select>
            <p v-if="outsideListing?.error" class="unavailable-reason">
              {{ outsideListing.error }}
            </p>
          </div>

          <div v-else class="catalog-field">
            <label class="catalog-label">Table</label>
            <el-select
              v-model="selectedTableId"
              size="small"
              placeholder="Select table"
              filterable
              @change="handleTableChange"
            >
              <el-option-group v-for="(group, i) in tableGroups" :key="i" :label="group.label">
                <el-option
                  v-for="table in group.rows"
                  :key="table.id"
                  :label="tableOptionLabel(table)"
                  :value="table.id"
                  :disabled="unusableNamespaces.has(table.namespace_id ?? 0)"
                >
                  <i
                    :class="
                      table.table_type === 'virtual'
                        ? 'fa-solid fa-bolt catalog-option-icon virtual-option-icon'
                        : 'fa-solid fa-table catalog-option-icon'
                    "
                  ></i>
                  {{ tableOptionLabel(table) }}
                </el-option>
              </el-option-group>
            </el-select>
          </div>

          <template v-if="outsideSchema">
            <div
              v-if="asksForChanges"
              class="catalog-field"
              data-testid="catalog-reader-outside-changes"
            >
              <label class="catalog-label">Read</label>
              <p class="unavailable-reason">{{ outsideNoChanges(outsideCatalogName) }}</p>
            </div>
            <div
              v-if="asksForVersion"
              class="catalog-field"
              data-testid="catalog-reader-outside-version"
            >
              <label class="catalog-label">Version</label>
              <p class="unavailable-reason">{{ outsideNoVersion(outsideCatalogName) }}</p>
            </div>
          </template>

          <ChangeFeedReadSection
            v-else
            :model-value="cdcSettings"
            :node-id="nodeData.node_id"
            :status="cdcSectionStatus"
            :version-options="versionOptions"
            :disabled-reason="readDisabledReason"
            :can-enable="canEnableTracking"
            :enabling="enablingCdc"
            :resetting="resettingCursor"
            allow-last-run
            persist-key="catalogReader.cdc"
            @update:model-value="onCdcSettingsChange"
            @enable="enableTracking"
            @reset-cursor="handleResetCursor"
          />

          <div
            v-if="!hubTarget && !outsideSchema && versionOptions.length > 0 && !selectedScd2"
            class="catalog-field"
          >
            <label class="catalog-label">Version</label>
            <el-select v-model="nodeData.delta_version" size="small" placeholder="Latest" clearable>
              <el-option
                v-for="v in versionOptions"
                :key="v.version"
                :label="v.label"
                :value="v.version"
              />
            </el-select>
          </div>

          <div v-if="selectedScd2" class="catalog-field">
            <label class="catalog-label">History</label>
            <el-select v-model="scd2View" size="small">
              <el-option label="Active records" value="active" />
              <el-option label="All records (default)" value="all" />
              <el-option label="Active at a point in time" value="active_at" />
            </el-select>
            <p class="section-hint">
              SCD2 table — versioned by {{ selectedScd2.business_keys.join(", ") }}, using
              {{ selectedScd2.valid_from_column }} / {{ selectedScd2.valid_to_column }}.
            </p>
          </div>
          <div v-if="selectedScd2 && scd2View === 'active_at'" class="catalog-field">
            <label class="catalog-label">Active at</label>
            <DateTimePicker
              v-model="nodeData.scd2_as_of"
              placeholder="Pick a date and time"
              show-seconds
            />
            <p v-if="scd2AsOfError" class="field-error">{{ scd2AsOfError }}</p>
          </div>
          <!-- On SCD2 tables, Delta time travel is an escape hatch, not the history mechanism -->
          <CollapsibleSection
            v-if="selectedScd2 && versionOptions.length > 0"
            title="Table version (time travel)"
            :default-open="false"
            nested
            persist-key="catalogReader.deltaVersion"
          >
            <div class="catalog-field">
              <el-select
                v-model="nodeData.delta_version"
                size="small"
                placeholder="Latest"
                clearable
              >
                <el-option
                  v-for="v in versionOptions"
                  :key="v.version"
                  :label="v.label"
                  :value="v.version"
                />
              </el-select>
              <p class="section-hint">
                Snapshots the whole table at a past Delta commit — unrelated to the SCD2 row history
                above.
              </p>
            </div>
          </CollapsibleSection>

          <div
            v-if="outsideSchema && selectedOutsideName"
            class="table-meta"
            data-testid="catalog-reader-outside-columns"
          >
            <p class="section-hint">
              Columns as {{ outsideCatalogName }} describes the table; rows are read when the flow
              runs.
            </p>
            <p v-if="outsideColumnsError" class="unavailable-reason">{{ outsideColumnsError }}</p>
            <p v-else-if="outsideColumnsLoading" class="section-hint">Asking for its columns…</p>
            <div v-else-if="outsideColumns.length > 0" class="schema-list">
              <div v-for="col in outsideColumns" :key="col.name" class="schema-col">
                <span class="col-name">{{ col.name }}</span>
                <span class="col-type">{{ describeDataType(col.dtype) }}</span>
              </div>
            </div>
          </div>

          <div v-if="selectedTableMeta" class="table-meta">
            Latest stats:
            <div class="meta-row">
              <span class="meta-label">Rows</span>
              <span class="meta-value">{{ formatNumber(selectedTableMeta.row_count) }}</span>
            </div>
            <div class="meta-row">
              <span class="meta-label">Columns</span>
              <span class="meta-value">{{ selectedTableMeta.column_count }}</span>
            </div>
            <div v-if="schemaPreviewColumns.length > 0" class="schema-preview">
              <label class="catalog-label">Schema</label>
              <div class="schema-list">
                <div v-for="col in schemaPreviewColumns" :key="col.name" class="schema-col">
                  <span class="col-name">
                    {{ col.name }}
                    <span v-if="col.generated" class="col-generated-tag">changes</span>
                  </span>
                  <span class="col-type">{{ describeDataType(col.dtype) }}</span>
                </div>
              </div>
            </div>
          </div>
        </template>

        <!-- SQL mode -->
        <template v-else>
          <div class="sql-editor-wrapper">
            <p class="section-hint">
              Write a SQL query against catalog tables. Tables are available by name.
            </p>
            <div class="editor-container">
              <codemirror
                v-model="sqlCode"
                placeholder="SELECT * FROM my_table LIMIT 100"
                :style="{ height: '200px' }"
                :autofocus="true"
                :indent-with-tab="false"
                :tab-size="2"
                :extensions="extensions"
              />
            </div>
          </div>

          <!-- Available tables reference -->
          <div v-if="localTables.length > 0" class="available-tables">
            <label class="catalog-label">Available tables</label>
            <div class="table-chips">
              <span
                v-for="t in localTables"
                :key="t.id"
                class="table-chip"
                :title="t.full_table_name ?? t.name"
                @click="insertTableName(t.full_table_name ?? t.name)"
              >
                {{ t.full_table_name ?? t.name }}
              </span>
            </div>
          </div>
        </template>
      </div>
    </generic-node-settings>
  </div>
</template>

<script lang="ts" setup>
import { ref, computed, onMounted, watch } from "vue";
import { ElMessage, ElMessageBox } from "element-plus";
import { sql } from "@codemirror/lang-sql";
import { oneDark } from "@codemirror/theme-one-dark";
import { Codemirror } from "vue-codemirror";
import { useNodeStore } from "../../../../../stores/node-store";
import { useNodeSettings } from "../../../../../composables/useNodeSettings";
import GenericNodeSettings from "../../../baseNode/genericNodeSettings.vue";
import { useResourceSharing } from "../../../../../composables/useResourceSharing";
import { CatalogApi } from "../../../../../api/catalog.api";
import { useCatalogStore } from "../../../../../stores/catalog-store";
import { isHubRow, isOffered, withoutHubRows } from "../../../../../views/CatalogView/hubRows";
import ExternalCatalogBadge from "../../../../../views/CatalogView/ExternalCatalogBadge.vue";
import {
  outsideNoChanges,
  outsideNoVersion,
  isHubTarget,
  namespaceOptions,
  optionGroups,
  outsideTableChoice,
  pickable,
  readerNamespaceChoice,
  selectedNamespaceRow,
  selectedOutsideTable,
  selectedTableRow,
  tableChoice,
  tablePlace,
  unusableNamespaceIds,
  type NamespaceOption,
} from "../catalogPick";
import { ChangeFeedReadSection, CollapsibleSection, DateTimePicker } from "../../../../common";
import {
  CDF_COLUMNS,
  cdcFieldErrors,
  deltaVersionOptions,
  readModeDisabledReason,
} from "../../../../../utils/catalogCdc";
import type {
  CatalogTable,
  CdcCursor,
  NamespaceTree,
  DeltaVersionCommit,
  TableCdcStatus,
} from "../../../../../types";
import {
  DEFAULT_CDC_SETTINGS,
  type CdcReaderSettings,
  type NodeCatalogReader,
} from "../../../../../types/node.types";
import { describeDataType } from "../../../../../utils/geometry";

const nodeStore = useNodeStore();
const nodeData = ref<NodeCatalogReader | null>(null);
const dataLoaded = ref(false);
const mode = ref<"table" | "sql">("table");
const sqlCode = ref("");

// Cached state for mode switching
const cachedTableState = ref<{
  source: "local" | "hub";
  catalog_table_id: number | null;
  catalog_table_name: string | null;
  catalog_full_table_name: string | null;
  catalog_namespace_id: number | null;
  selectedNamespaceId: number | null;
  selectedTableId: number | null;
  delta_version: number | null;
  scd2_view: "active" | "all" | "active_at" | null;
  scd2_as_of: string | null;
  cdc: CdcReaderSettings;
  selectedTableMeta: CatalogTable | null;
  deltaVersions: DeltaVersionCommit[];
  outsideName: string | null;
  outsideColumns: OutsideColumn[];
} | null>(null);
const cachedSqlCode = ref<string | null>(null);

const { saveSettings, pushNodeData, handleGenericSettingsUpdate } = useNodeSettings({
  nodeRef: nodeData,
  onBeforeSave: () => {
    if (scd2AsOfError.value) {
      ElMessage.error(scd2AsOfError.value);
      return false;
    }
    const errors = cdcFieldErrors(currentCdcSettings());
    const cdcError = errors.consumerName ?? errors.version ?? errors.timestamp;
    if (cdcError) {
      ElMessage.error(cdcError);
      return false;
    }
    if (nodeData.value?.cdc_consumer_name) {
      nodeData.value.cdc_consumer_name = nodeData.value.cdc_consumer_name.trim() || null;
    }
  },
});

const catalogStore = useCatalogStore();
const catalogNamespaces = ref<NamespaceOption[]>([]);
const namespaceTree = ref<NamespaceTree[]>([]);
const allTables = ref<CatalogTable[]>([]);
const selectedTableMeta = ref<CatalogTable | null>(null);
const deltaVersions = ref<DeltaVersionCommit[]>([]);
// The selects bind tree ids (negative for a hub row); the settings hold a local id or a hub table's qualified name.
const selectedNamespaceId = ref<number | null>(null);
const selectedTableId = ref<number | null>(null);

// A schema kept by another catalog: its tables are listed live and its columns come from that catalog's description.
type OutsideColumn = { name: string; dtype: string };
const selectedOption = computed(
  () => catalogNamespaces.value.find((ns) => ns.id === selectedNamespaceId.value) ?? null,
);
const outsideSchema = computed(() =>
  selectedOption.value?.keptElsewhere ? selectedOption.value : null,
);
const outsideCatalogName = computed(() => outsideSchema.value?.full.split(".")[0] ?? "");
const outsideExternal = computed(() => {
  const catalogId = outsideSchema.value?.catalogId;
  return namespaceTree.value.find((c) => c.id === catalogId)?.external ?? null;
});
// A saved node may still ask for what such a table refuses; the run fails with the same sentence.
const asksForChanges = computed(() => (nodeData.value?.cdc_mode ?? "off") !== "off");
const asksForVersion = computed(() => nodeData.value?.delta_version != null);
const selectedOutsideName = ref<string | null>(null);
const outsideColumns = ref<OutsideColumn[]>([]);
const outsideColumnsLoading = ref(false);
const outsideColumnsError = ref<string | null>(null);
let outsideColumnsRequest = 0;

const outsideListing = computed(() => {
  const option = outsideSchema.value;
  return option ? (catalogStore.externalTables[`${option.catalogId}:${option.id}`] ?? null) : null;
});
// A saved table the listing does not hold (yet) stays in view.
const outsideTableNames = computed(() => {
  const names = (outsideListing.value?.tables ?? []).map((t) => t.name);
  const saved = selectedOutsideName.value;
  return saved && !names.includes(saved) ? [saved, ...names] : names;
});

function loadOutsideTables(option: NamespaceOption) {
  const key = `${option.catalogId}:${option.id}`;
  if (catalogStore.externalTables[key]?.loading) return;
  if (
    catalogStore.externalTables[key] &&
    !catalogStore.externalTablesStale(option.catalogId, option.id)
  )
    return;
  void catalogStore.loadExternalTables(option.catalogId, option.id);
}

async function loadOutsideColumns(option: NamespaceOption, name: string) {
  const token = ++outsideColumnsRequest;
  outsideColumns.value = [];
  outsideColumnsError.value = null;
  outsideColumnsLoading.value = true;
  try {
    const detail = await CatalogApi.getExternalTable(option.catalogId, option.id, name);
    if (token !== outsideColumnsRequest) return;
    outsideColumns.value = detail.columns;
  } catch (e: any) {
    if (token !== outsideColumnsRequest) return;
    const detail = e?.response?.data?.detail;
    outsideColumnsError.value =
      typeof detail === "string" ? detail : "The catalog did not describe this table";
  } finally {
    if (token === outsideColumnsRequest) outsideColumnsLoading.value = false;
  }
}

function clearOutsideTable() {
  outsideColumnsRequest++;
  selectedOutsideName.value = null;
  outsideColumns.value = [];
  outsideColumnsError.value = null;
  outsideColumnsLoading.value = false;
}

function handleOutsideTableChange(name: string | null) {
  const option = outsideSchema.value;
  if (!nodeData.value || !option) return;
  nodeData.value.delta_version = null;
  nodeData.value.scd2_view = null;
  nodeData.value.scd2_as_of = null;
  resetCdcSettings();
  deltaVersions.value = [];
  selectedTableMeta.value = null;
  if (name) {
    Object.assign(nodeData.value, outsideTableChoice(option, name));
    void loadOutsideColumns(option, name);
  } else {
    Object.assign(nodeData.value, tableChoice(null));
    clearOutsideTable();
  }
}

// SQL reads local tables only.
const localTables = computed(() => withoutHubRows(allTables.value));
const hubTarget = computed(() => !!nodeData.value && isHubTarget(nodeData.value));

const tableSchema = computed(() => {
  const schema: Record<string, string[]> = {};
  for (const t of localTables.value) {
    schema[t.full_table_name ?? t.name] = (t.schema_columns ?? []).map((c) => c.name);
  }
  return schema;
});

const extensions = computed(() => [
  sql({ schema: tableSchema.value, upperCaseKeywords: true }),
  oneDark,
]);

// A namespace or table this machine cannot use stays out of the lists unless the node already points at it.
const unusableNamespaces = ref<Set<number>>(new Set());
const shownNamespaceOptions = computed(() =>
  pickable(catalogNamespaces.value, selectedNamespaceId.value),
);
const namespaceGroups = computed(() => optionGroups(shownNamespaceOptions.value, (o) => o.place));
const selectedUnavailableReason = computed(
  () =>
    catalogNamespaces.value.find((ns) => ns.id === selectedNamespaceId.value)?.unavailableReason ??
    null,
);

const filteredTables = computed(() => {
  const usable = allTables.value.filter(
    (t) => !unusableNamespaces.value.has(t.namespace_id ?? 0) || t.id === selectedTableId.value,
  );
  if (selectedNamespaceId.value == null) return usable;
  return usable.filter((t) => t.namespace_id === selectedNamespaceId.value);
});
const tableGroups = computed(() =>
  optionGroups(filteredTables.value, (t) => tablePlace(t, catalogNamespaces.value)),
);

// Whether the candidate list has any name collisions — used to force qualified
// labels even when the user is browsing within a single namespace.
const hasNameCollisions = computed(() => {
  const counts = new Map<string, number>();
  for (const t of filteredTables.value) {
    counts.set(t.name, (counts.get(t.name) ?? 0) + 1);
  }
  for (const n of counts.values()) if (n > 1) return true;
  return false;
});

function tableOptionLabel(table: CatalogTable): string {
  if (selectedNamespaceId.value == null || hasNameCollisions.value) {
    return table.full_table_name ?? table.name;
  }
  return table.name;
}

const versionOptions = computed(() => deltaVersionOptions(deltaVersions.value));

const selectedScd2 = computed(() =>
  hubTarget.value ? null : (selectedTableMeta.value?.scd2 ?? null),
);
// null on the wire means "all records" (no filter) — surface it explicitly so the
// control is never blank. Choosing "All" writes null back (not the string "all"),
// keeping the wire value the same as an unconfigured reader.
const scd2View = computed({
  get: () => nodeData.value?.scd2_view ?? "all",
  set: (v: "active" | "all" | "active_at") => {
    if (!nodeData.value) return;
    nodeData.value.scd2_view = v === "all" ? null : v;
  },
});

// The picker is clearable and selecting "active at" seeds nothing, so the empty state is easy to
// reach and the backend only rejects it with a message that never names the field.
const scd2AsOfError = computed(() =>
  selectedScd2.value && scd2View.value === "active_at" && !nodeData.value?.scd2_as_of
    ? "Pick the date and time to read the table as of"
    : null,
);

const { canManage } = useResourceSharing();
const cdcStatus = ref<TableCdcStatus | null>(null);
const enablingCdc = ref(false);
const resettingCursor = ref(false);

const readDisabledReason = computed(() =>
  readModeDisabledReason(selectedTableMeta.value, nodeData.value?.delta_version ?? null),
);

const cdcSettings = computed(() => currentCdcSettings());

function onCdcSettingsChange(settings: CdcReaderSettings) {
  if (!nodeData.value) return;
  const modeChanged = settings.cdc_mode !== nodeData.value.cdc_mode;
  Object.assign(nodeData.value, settings);
  if (!modeChanged) return;
  if (settings.cdc_mode === "off") cdcStatus.value = null;
  else if (settings.cdc_mode === "since_last_run") void loadCdcStatus();
}

// The tree's table row already carries the flag, so the /cdc round trip is only for cursors.
const cdcSectionStatus = computed<TableCdcStatus>(
  () =>
    cdcStatus.value ?? {
      cdc_enabled: selectedTableMeta.value?.cdc_enabled ?? false,
      cdc_enabled_version: selectedTableMeta.value?.cdc_enabled_version ?? null,
      current_version: null,
      cursors: [],
    },
);

const canEnableTracking = computed(
  () => !!selectedTableMeta.value && canManage(selectedTableMeta.value),
);

const schemaPreviewColumns = computed(() => {
  const columns = (selectedTableMeta.value?.schema_columns ?? []).map((c) => ({
    name: c.name,
    dtype: c.dtype,
    generated: false,
  }));
  if ((nodeData.value?.cdc_mode ?? "off") === "off") return columns;
  return [...columns, ...CDF_COLUMNS.map((c) => ({ ...c, generated: true }))];
});

function currentCdcSettings(): CdcReaderSettings {
  const d = nodeData.value;
  if (!d) return { ...DEFAULT_CDC_SETTINGS };
  return {
    cdc_mode: d.cdc_mode,
    cdc_from_version: d.cdc_from_version,
    cdc_from_timestamp: d.cdc_from_timestamp,
    cdc_consumer_name: d.cdc_consumer_name,
    cdc_start: d.cdc_start,
    cdc_include_preimage: d.cdc_include_preimage,
  };
}

function applyCdcSettings(settings: CdcReaderSettings) {
  if (!nodeData.value) return;
  Object.assign(nodeData.value, settings);
  cdcStatus.value = null;
}

function resetCdcSettings() {
  applyCdcSettings({ ...DEFAULT_CDC_SETTINGS });
}

// A hub table is named by its qualified name; its cursors are asked for by the tree's (negative) id.
const cdcTableId = computed(() =>
  hubTarget.value
    ? (selectedTableMeta.value?.id ?? null)
    : (nodeData.value?.catalog_table_id ?? null),
);

async function loadCdcStatus() {
  const tableId = cdcTableId.value;
  if (tableId == null) {
    cdcStatus.value = null;
    return;
  }
  try {
    cdcStatus.value = await CatalogApi.getTableCdc(tableId);
  } catch {
    cdcStatus.value = null;
  }
}

async function enableTracking() {
  const table = selectedTableMeta.value;
  if (!table) return;
  enablingCdc.value = true;
  try {
    const status = await CatalogApi.enableTableCdc(table.id);
    cdcStatus.value = status;
    table.cdc_enabled = status.cdc_enabled;
    table.cdc_enabled_version = status.cdc_enabled_version;
    ElMessage.success("Change tracking enabled");
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? e?.message ?? "Could not enable change tracking");
  } finally {
    enablingCdc.value = false;
  }
}

async function handleResetCursor(cursor: CdcCursor) {
  const tableId = cdcTableId.value;
  if (tableId == null) return;
  const target = nodeData.value?.cdc_start ?? "now";
  const targetLabel = target === "beginning" ? "the beginning of tracked history" : "now";
  try {
    await ElMessageBox.confirm(
      `Reset this cursor to ${targetLabel}? The next run reads from there instead of after v${cursor.last_version}.`,
      "Reset cursor",
      { confirmButtonText: "Reset", cancelButtonText: "Cancel", type: "warning" },
    );
  } catch {
    return;
  }
  resettingCursor.value = true;
  try {
    await CatalogApi.resetCdcCursor(tableId, cursor.consumer_key, target);
    await loadCdcStatus();
    ElMessage.success("Cursor reset");
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? e?.message ?? "Could not reset the cursor");
  } finally {
    resettingCursor.value = false;
  }
}

// Pinning a version and reading changes are mutually exclusive (the backend rejects both).
watch(
  () => nodeData.value?.delta_version,
  (version) => {
    if (version != null && nodeData.value && nodeData.value.cdc_mode !== "off") {
      resetCdcSettings();
    }
  },
);

watch(sqlCode, (newCode) => {
  if (nodeData.value) {
    nodeData.value.sql_query = newCode || null;
  }
});

function switchMode(newMode: "table" | "sql") {
  if (mode.value === newMode) return;
  if (!nodeData.value) return;

  if (newMode === "sql") {
    cachedTableState.value = {
      source: nodeData.value.source ?? "local",
      catalog_table_id: nodeData.value.catalog_table_id,
      catalog_table_name: nodeData.value.catalog_table_name,
      catalog_full_table_name: nodeData.value.catalog_full_table_name,
      catalog_namespace_id: nodeData.value.catalog_namespace_id,
      selectedNamespaceId: selectedNamespaceId.value,
      selectedTableId: selectedTableId.value,
      delta_version: nodeData.value.delta_version,
      scd2_view: nodeData.value.scd2_view,
      scd2_as_of: nodeData.value.scd2_as_of,
      cdc: currentCdcSettings(),
      selectedTableMeta: selectedTableMeta.value,
      deltaVersions: [...deltaVersions.value],
      outsideName: selectedOutsideName.value,
      outsideColumns: [...outsideColumns.value],
    };
    Object.assign(nodeData.value, tableChoice(null), { source: "local" });
    selectedTableId.value = null;
    nodeData.value.delta_version = null;
    nodeData.value.scd2_view = null;
    nodeData.value.scd2_as_of = null;
    resetCdcSettings();
    selectedTableMeta.value = null;
    deltaVersions.value = [];
    clearOutsideTable();

    if (cachedSqlCode.value != null) {
      sqlCode.value = cachedSqlCode.value;
      nodeData.value.sql_query = cachedSqlCode.value || null;
    }
  } else {
    cachedSqlCode.value = sqlCode.value;
    nodeData.value.sql_query = null;
    sqlCode.value = "";

    if (cachedTableState.value) {
      nodeData.value.source = cachedTableState.value.source;
      nodeData.value.catalog_table_id = cachedTableState.value.catalog_table_id;
      nodeData.value.catalog_table_name = cachedTableState.value.catalog_table_name;
      nodeData.value.catalog_full_table_name = cachedTableState.value.catalog_full_table_name;
      nodeData.value.catalog_namespace_id = cachedTableState.value.catalog_namespace_id;
      selectedNamespaceId.value = cachedTableState.value.selectedNamespaceId;
      selectedTableId.value = cachedTableState.value.selectedTableId;
      nodeData.value.delta_version = cachedTableState.value.delta_version;
      nodeData.value.scd2_view = cachedTableState.value.scd2_view;
      nodeData.value.scd2_as_of = cachedTableState.value.scd2_as_of;
      applyCdcSettings(cachedTableState.value.cdc);
      selectedTableMeta.value = cachedTableState.value.selectedTableMeta;
      deltaVersions.value = cachedTableState.value.deltaVersions;
      selectedOutsideName.value = cachedTableState.value.outsideName;
      outsideColumns.value = cachedTableState.value.outsideColumns;
      if (nodeData.value.cdc_mode === "since_last_run") void loadCdcStatus();
    }
  }

  mode.value = newMode;
  saveSettings();
}

function insertTableName(name: string) {
  const quoted = /^[a-zA-Z_]\w*$/.test(name) ? name : `"${name}"`;
  sqlCode.value += quoted;
}

function formatNumber(n: number | null): string {
  if (n === null) return "\u2014";
  return n.toLocaleString();
}

function handleNamespaceChange(id: number | null) {
  selectedTableId.value = null;
  clearOutsideTable();
  const option = catalogNamespaces.value.find((ns) => ns.id === id) ?? null;
  if (option?.keptElsewhere) loadOutsideTables(option);
  if (nodeData.value) {
    Object.assign(nodeData.value, readerNamespaceChoice(option), tableChoice(null));
    nodeData.value.delta_version = null;
    nodeData.value.scd2_view = null;
    nodeData.value.scd2_as_of = null;
    resetCdcSettings();
  }
  selectedTableMeta.value = null;
  deltaVersions.value = [];
}

async function handleTableChange(tableId: number | null) {
  if (!nodeData.value) return;
  nodeData.value.delta_version = null;
  deltaVersions.value = [];
  // Cursors are per table, so a retarget always starts over.
  resetCdcSettings();

  const table = allTables.value.find((t) => t.id === tableId);
  if (table) {
    Object.assign(nodeData.value, tableChoice(table));
    selectedNamespaceId.value = table.namespace_id;
    selectedTableMeta.value = table;
    // The newly selected table may not be SCD2-tracked — drop a stale view/timestamp.
    if (!table.scd2 || isHubRow(table)) {
      nodeData.value.scd2_view = null;
      nodeData.value.scd2_as_of = null;
    }
    // A hub table is read as it is now: no history to offer.
    if (!isHubRow(table)) await loadTableHistory(table.id);
  } else {
    Object.assign(nodeData.value, tableChoice(null));
    nodeData.value.scd2_view = null;
    nodeData.value.scd2_as_of = null;
    selectedTableMeta.value = null;
  }
}

async function loadTableHistory(tableId: number) {
  try {
    const history = await CatalogApi.getTableHistory(tableId);
    deltaVersions.value = history.history;
  } catch {
    deltaVersions.value = [];
  }
}

function collectTablesFromTree(nodes: NamespaceTree[]): CatalogTable[] {
  const result: CatalogTable[] = [];
  for (const node of nodes) {
    for (const t of node.tables ?? []) {
      result.push(t);
    }
    result.push(...collectTablesFromTree(node.children ?? []));
  }
  return result;
}

let catalogLoadPromise: Promise<void> | null = null;

async function loadCatalogData() {
  try {
    const tree = await CatalogApi.getNamespaceTree();
    namespaceTree.value = tree;
    catalogNamespaces.value = namespaceOptions(tree, true);
    unusableNamespaces.value = unusableNamespaceIds(tree);
    const outsideIds = new Set(
      catalogNamespaces.value.filter((o) => o.keptElsewhere).map((o) => o.id),
    );
    allTables.value = collectTablesFromTree(tree.filter(isOffered)).filter(
      (t) => (t.file_exists || t.table_type === "virtual") && !outsideIds.has(t.namespace_id ?? 0),
    );
  } catch {
    // Catalog not available
  }
}

onMounted(() => {
  catalogLoadPromise = loadCatalogData();
});

async function loadNodeData(nodeId: number) {
  const nodeResult = await nodeStore.getNodeData(nodeId, false);
  if (nodeResult?.setting_input && nodeResult.setting_input.is_setup) {
    nodeData.value = nodeResult.setting_input;
    // Backward compatibility
    if (nodeData.value!.delta_version === undefined) {
      nodeData.value!.delta_version = null;
    }
    if (nodeData.value!.sql_query === undefined) {
      nodeData.value!.sql_query = null;
    }
    if (nodeData.value!.catalog_full_table_name === undefined) {
      nodeData.value!.catalog_full_table_name = null;
    }
    if (nodeData.value!.scd2_view === undefined) {
      nodeData.value!.scd2_view = null;
    }
    if (nodeData.value!.scd2_as_of === undefined) {
      nodeData.value!.scd2_as_of = null;
    }
    if (nodeData.value!.cdc_mode === undefined) {
      Object.assign(nodeData.value!, DEFAULT_CDC_SETTINGS);
    }
    if (nodeData.value!.source === undefined) {
      nodeData.value!.source = "local";
    }
  } else {
    nodeData.value = {
      catalog_table_id: null,
      catalog_full_table_name: null,
      catalog_table_name: null,
      catalog_namespace_id: null,
      delta_version: null,
      scd2_view: null,
      scd2_as_of: null,
      sql_query: null,
      ...DEFAULT_CDC_SETTINGS,
      source: "local",
      flow_id: nodeStore.flow_id,
      node_id: nodeId,
      cache_results: false,
      pos_x: 0,
      pos_y: 0,
      is_setup: false,
      description: "",
    };
  }

  if (nodeData.value?.sql_query) {
    mode.value = "sql";
    sqlCode.value = nodeData.value.sql_query;
  } else {
    mode.value = "table";
  }

  dataLoaded.value = true;

  if (catalogLoadPromise) await catalogLoadPromise;

  if (!nodeData.value) return;
  clearOutsideTable();
  const outside = selectedOutsideTable(nodeData.value, catalogNamespaces.value);
  if (outside) {
    selectedNamespaceId.value = outside.option.id;
    selectedTableId.value = null;
    selectedOutsideName.value = outside.name;
    if (mode.value === "table") {
      loadOutsideTables(outside.option);
      await loadOutsideColumns(outside.option, outside.name);
    }
    return;
  }
  // A row the tree no longer lists keeps the saved local id in view, as before.
  const namespaceRow = selectedNamespaceRow(nodeData.value, catalogNamespaces.value);
  selectedNamespaceId.value = namespaceRow ? namespaceRow.id : nodeData.value.catalog_namespace_id;
  const table = selectedTableRow(nodeData.value, allTables.value);
  selectedTableId.value = table ? table.id : nodeData.value.catalog_table_id;

  if (mode.value === "table" && table) {
    selectedTableMeta.value = table;
    if (!isHubRow(table)) await loadTableHistory(table.id);
    if (nodeData.value.cdc_mode === "since_last_run") await loadCdcStatus();
  }
}

defineExpose({
  loadNodeData,
  pushNodeData,
  saveSettings,
});
</script>

<style scoped>
.unavailable-reason {
  margin: 4px 0 0;
  font-size: 11px;
  color: var(--el-color-danger);
}

.catalog-option-icon {
  margin-right: 6px;
  font-size: 12px;
  color: var(--color-success);
}

.virtual-option-icon {
  color: var(--el-color-primary, var(--color-primary));
}

.main-part {
  display: flex;
  flex-direction: column;
  padding: 20px;
  border: 1px solid var(--color-border-primary);
  border-radius: 8px;
  background-color: var(--color-background-primary);
  margin-top: 20px;
  gap: 12px;
}

.mode-toggle {
  display: flex;
  gap: 4px;
  padding: 2px;
  background: var(--color-background-secondary, #f5f7fa);
  border-radius: 6px;
  border: 1px solid var(--color-border-primary);
}

.mode-btn {
  flex: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 6px;
  padding: 6px 12px;
  border: none;
  border-radius: 4px;
  background: transparent;
  font-size: 12px;
  font-weight: 500;
  color: var(--color-text-secondary);
  cursor: pointer;
  transition: all 0.15s ease;
}

.mode-btn:hover {
  color: var(--color-text-primary);
  background: var(--color-background-hover, rgba(0, 0, 0, 0.04));
}

.mode-btn.active {
  color: var(--color-primary, #409eff);
  background: var(--color-background-primary, #fff);
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.08);
}

.catalog-field {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.catalog-label-row {
  display: flex;
  align-items: center;
}

.catalog-label {
  font-size: 12px;
  font-weight: 500;
  color: var(--color-text-secondary);
}

.table-meta {
  border-top: 1px solid var(--color-border-primary);
  padding-top: 12px;
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.meta-row {
  display: flex;
  justify-content: space-between;
  font-size: 13px;
}

.meta-label {
  color: var(--color-text-secondary);
}

.meta-value {
  color: var(--color-text-primary);
  font-weight: 500;
}

.schema-preview {
  margin-top: 4px;
}

.schema-list {
  max-height: 200px;
  overflow-y: auto;
  border: 1px solid var(--color-border-primary);
  border-radius: 4px;
  margin-top: 4px;
}

.schema-col {
  display: flex;
  justify-content: space-between;
  padding: 4px 8px;
  font-size: 12px;
  border-bottom: 1px solid var(--color-border-light, var(--color-border-primary));
}

.schema-col:last-child {
  border-bottom: none;
}

.col-name {
  color: var(--color-text-primary);
  font-family: monospace;
}

.col-type {
  color: var(--color-text-muted);
  font-family: monospace;
  font-size: 11px;
}

.col-generated-tag {
  margin-left: 6px;
  padding: 0 4px;
  font-family: inherit;
  font-size: 10px;
  color: var(--el-color-primary, var(--color-primary));
  background: var(--el-color-primary-light-9, rgba(64, 158, 255, 0.1));
  border-radius: 3px;
}

.sql-editor-wrapper {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.section-hint {
  margin: 0;
  font-size: 12px;
  color: var(--color-text-muted);
}

.field-error {
  margin: 0;
  font-size: 11px;
  color: var(--el-color-danger);
}

.editor-container {
  border: 1px solid var(--color-border-primary);
  border-radius: 4px;
  overflow: hidden;
  font-size: 13px;
}

.available-tables {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.table-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
}

.table-chip {
  padding: 2px 8px;
  font-size: 11px;
  font-family: monospace;
  background: var(--color-background-secondary, #f5f7fa);
  border: 1px solid var(--color-border-primary);
  border-radius: 3px;
  cursor: pointer;
  color: var(--color-text-primary);
  transition: background 0.15s ease;
}

.table-chip:hover {
  background: var(--color-background-hover, #e8eaed);
}
</style>
