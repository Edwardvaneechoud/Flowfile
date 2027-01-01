<template>
  <div class="tree-node">
    <div
      class="tree-row"
      :class="{
        expanded,
        selected: node.level === 0 && node.id === selectedNamespaceId,
        unavailable: reason !== null,
      }"
      :title="reason ?? undefined"
      @click="onRowClick"
    >
      <i
        :class="expanded ? 'fa-solid fa-chevron-down' : 'fa-solid fa-chevron-right'"
        class="chevron"
        @click.stop="toggle"
      ></i>
      <i
        :class="node.level === 0 ? 'fa-solid fa-box-archive' : 'fa-solid fa-layer-group'"
        class="ns-icon"
      ></i>
      <span class="ns-name">{{ node.name }}</span>
      <SharedBadge :access="node.access" />
      <ExternalCatalogBadge v-if="node.level === 0 && node.external" :external="node.external" />
      <CatalogStorageBadge
        v-else-if="node.level === 0 && !isHub"
        :storage-uri="node.storage_uri"
        :connection-name="node.storage_connection_name"
      />
      <span v-if="totalFlows > 0" class="ns-count">{{ totalFlows }}</span>
      <button
        v-if="!isHub && node.level === 0 && keptElsewhere"
        class="action-btn external-refresh"
        title="Refresh: ask the other catalog for its schemas now"
        data-testid="external-refresh"
        @click.stop="$emit('syncExternal', { id: node.id, force: true })"
      >
        <i class="fa-solid fa-rotate"></i>
      </button>
      <div v-if="isHub && canShare(node)" class="tree-actions" @click.stop>
        <button class="action-btn" title="Share namespace" @click="$emit('namespaceShare', node)">
          <i class="fa-solid fa-share-nodes"></i>
        </button>
      </div>
      <div v-if="!isHub" class="tree-actions" @click.stop>
        <button
          v-if="isMultiUser && isOwned(node) && node.can_manage !== false"
          class="action-btn"
          title="Share namespace"
          @click="$emit('namespaceShare', node)"
        >
          <i class="fa-solid fa-share-nodes"></i>
        </button>
        <button
          v-if="node.level === 0 && node.can_write !== false && !keptElsewhere"
          class="action-btn"
          title="Add schema"
          @click="$emit('createSchema', node.id)"
        >
          <i class="fa-solid fa-plus"></i>
        </button>
        <button
          v-if="node.level === 1 && node.can_write !== false && !keptElsewhere"
          class="action-btn"
          title="Register table"
          @click="$emit('registerTable', node.id)"
        >
          <i class="fa-solid fa-table"></i>
        </button>
        <button
          v-if="node.level === 1 && node.can_write !== false && !keptElsewhere"
          class="action-btn"
          title="Register flow"
          @click="$emit('registerFlow', node.id)"
        >
          <i class="fa-solid fa-file-circle-plus"></i>
        </button>
        <button
          v-if="isScratchSchema && node.flows.length > 0"
          class="action-btn"
          title="Clean up all flows in this schema"
          @click="$emit('cleanupNamespace', node)"
        >
          <i class="fa-solid fa-broom"></i>
        </button>
        <button
          v-if="canDeleteSchema"
          class="action-btn"
          :title="
            keptElsewhere ? 'Remove: the other catalog no longer lists it' : 'Delete empty schema'
          "
          data-testid="schema-delete"
          @click="$emit('deleteNamespace', node)"
        >
          <i class="fa-solid fa-trash"></i>
        </button>
      </div>
    </div>

    <p v-if="reason !== null && node.level === 0" class="ns-unavailable">{{ reason }}</p>

    <div v-if="expanded" class="tree-children">
      <div
        v-if="showSemanticEntry"
        class="tree-table semantic-entry"
        :class="{ selected: selectedSemanticNamespaceId === node.id }"
        data-testid="semantic-model-entry"
        @click.stop="$emit('selectSemanticModel', node.id)"
      >
        <i class="fa-solid fa-sitemap table-icon"></i>
        <span class="table-name">Semantic model</span>
        <span
          v-if="semanticPending > 0"
          class="semantic-pending-badge"
          :title="`${semanticPending} facts waiting for review`"
          >{{ semanticPending }}</span
        >
      </div>

      <!-- Child namespaces (schemas) -->
      <div v-for="child in shownChildren" :key="child.id" class="tree-child-wrapper">
        <CatalogTreeNode
          :node="child"
          :selected-flow-id="selectedFlowId"
          :selected-artifact-id="selectedArtifactId"
          :selected-table-id="selectedTableId"
          :selected-semantic-namespace-id="selectedSemanticNamespaceId"
          :search-query="searchQuery"
          :show-unavailable="showUnavailable"
          :filter-bypass="bypass"
          @select-flow="$emit('selectFlow', $event)"
          @select-artifact="$emit('selectArtifact', $event)"
          @select-table="$emit('selectTable', $event)"
          @select-semantic-model="$emit('selectSemanticModel', $event)"
          @table-context-menu="$emit('tableContextMenu', $event)"
          @artifact-context-menu="$emit('artifactContextMenu', $event)"
          @flow-context-menu="$emit('flowContextMenu', $event)"
          @select-visualization="$emit('selectVisualization', $event)"
          @select-notebook="$emit('selectNotebook', $event)"
          @delete-notebook="$emit('deleteNotebook', $event)"
          @toggle-favorite="$emit('toggleFavorite', $event)"
          @toggle-table-favorite="$emit('toggleTableFavorite', $event)"
          @register-flow="$emit('registerFlow', $event)"
          @register-table="$emit('registerTable', $event)"
          @create-schema="$emit('createSchema', $event)"
          @delete-table="$emit('deleteTable', $event)"
          @delete-flow="$emit('deleteFlow', $event)"
          @namespace-share="$emit('namespaceShare', $event)"
          @cleanup-namespace="$emit('cleanupNamespace', $event)"
          @delete-namespace="$emit('deleteNamespace', $event)"
          @sync-external="$emit('syncExternal', $event)"
          @select-external-table="$emit('selectExternalTable', $event)"
        />
      </div>

      <TreeSection
        v-if="showExternalTables"
        title="Tables"
        :count="externalState?.tables.length ?? 0"
        :storage-key="sectionKey('tables')"
        :default-expanded="true"
        :search-active="searching"
        data-testid="external-tables"
      >
        <div v-if="listedTime" class="tree-note listed-line" data-testid="external-listed">
          <span>listed {{ listedTime }}</span>
          <button
            class="action-btn"
            title="Refresh: list this schema's tables again now"
            data-testid="external-tables-refresh"
            :disabled="externalState?.loading"
            @click.stop="relistTables"
          >
            <i class="fa-solid fa-rotate" :class="{ 'fa-spin': externalState?.loading }"></i>
          </button>
        </div>
        <div v-if="externalState?.loading && !externalState.tables.length" class="tree-note">
          Loading…
        </div>
        <div v-else-if="externalState?.error" class="tree-note error">
          {{ externalState.error }}
        </div>
        <div v-else-if="externalState && !externalState.tables.length" class="tree-note">
          No tables
        </div>
        <div
          v-for="table in externalState?.tables ?? []"
          :key="'x-' + table.name"
          class="tree-table"
          :data-testid="`external-table-${table.name}`"
          @click.stop="
            $emit('selectExternalTable', {
              catalogId: node.parent_id,
              schemaId: node.id,
              name: table.name,
            })
          "
        >
          <i class="fa-solid fa-table table-icon external-table-icon"></i>
          <span class="table-name">{{ table.name }}</span>
        </div>
      </TreeSection>

      <TreeSection
        v-if="showFlowsSection"
        title="Flows"
        :count="visibleFlows.length"
        :storage-key="sectionKey('flows')"
        :default-expanded="sectionsDefaultExpanded"
        :search-active="searching"
      >
        <div
          v-for="flow in visibleFlows"
          :key="'f-' + flow.id"
          class="tree-flow"
          :class="{ selected: selectedFlowId === flow.id, 'file-missing': !flow.file_exists }"
          @click.stop="$emit('selectFlow', flow.id)"
          @contextmenu.prevent.stop="
            $emit('flowContextMenu', { flow, x: $event.clientX, y: $event.clientY })
          "
        >
          <i class="fa-solid fa-diagram-project flow-icon"></i>
          <span class="flow-label">
            <span class="flow-name">{{ flow.name }}</span>
            <span
              v-if="flow.summary && searching && flowMatches(flow, rawQuery)"
              class="flow-summary"
              :title="flow.summary"
              data-testid="tree-flow-summary"
              >{{ flow.summary }}</span
            >
          </span>
          <span
            v-if="isHubRow(flow) && flow.latest_version != null"
            class="flow-version"
            :title="hubFlowVersionTitle(flow)"
            data-testid="hub-flow-version"
            >v{{ flow.latest_version }}</span
          >
          <el-tooltip
            v-if="!flow.file_exists"
            content="Flow file not found on disk"
            placement="top"
            :show-after="300"
          >
            <i class="fa-solid fa-triangle-exclamation missing-icon"></i>
          </el-tooltip>
          <div class="flow-actions" @click.stop>
            <button
              class="action-btn star-btn"
              :class="{ active: flow.is_favorite }"
              :title="flow.is_favorite ? 'Unfavorite' : 'Favorite'"
              @click="$emit('toggleFavorite', flow.id)"
            >
              <i :class="flow.is_favorite ? 'fa-solid fa-star' : 'fa-regular fa-star'"></i>
            </button>
            <button
              class="action-btn delete-btn"
              title="Delete flow"
              @click="$emit('deleteFlow', flow.id)"
            >
              <i class="fa-solid fa-trash"></i>
            </button>
            <span
              v-if="flow.last_run_success !== null"
              class="run-indicator"
              :class="lastRunClass(flow)"
              :title="lastRunTitle(flow)"
            ></span>
          </div>
        </div>
      </TreeSection>

      <TreeSection
        v-if="showModelsSection"
        title="Models"
        :count="visibleArtifacts.length"
        :storage-key="sectionKey('models')"
        :default-expanded="sectionsDefaultExpanded"
        :search-active="searching"
      >
        <div
          v-for="group in visibleArtifacts"
          :key="'ag-' + group.name"
          class="tree-artifact"
          :class="{
            selected: selectedArtifactId === group.latest.id,
            'file-missing': group.latest.blob_exists === false,
          }"
          @click.stop="$emit('selectArtifact', group.latest.id)"
          @contextmenu.prevent.stop="
            $emit('artifactContextMenu', {
              artifact: group.latest,
              x: $event.clientX,
              y: $event.clientY,
            })
          "
        >
          <i class="fa-solid fa-cube artifact-icon"></i>
          <span class="artifact-name">{{ group.name }}</span>
          <span v-if="group.versionCount > 1" class="artifact-versions-count">
            {{ group.versionCount }} versions
          </span>
          <span class="artifact-version">v{{ group.latest.version }}</span>
          <el-tooltip
            v-if="group.latest.blob_exists === false"
            content="Model data file not found on disk"
            placement="top"
            :show-after="300"
          >
            <i class="fa-solid fa-triangle-exclamation missing-icon"></i>
          </el-tooltip>
        </div>
      </TreeSection>

      <TreeSection
        v-if="showTablesSection"
        title="Tables"
        :count="visibleTables.length"
        :storage-key="sectionKey('tables')"
        :default-expanded="sectionsDefaultExpanded"
        :search-active="searching"
      >
        <div
          v-for="table in visibleTables"
          :key="'t-' + table.id"
          class="tree-table"
          :class="{
            selected: picks.state.value.picked.length
              ? picks.isPicked(table.id)
              : selectedTableId === table.id,
            'file-missing': table.table_type !== 'virtual' && table.file_exists === false,
          }"
          :aria-selected="picks.isPicked(table.id) || undefined"
          @click.stop="onTableClick(table, $event)"
          @contextmenu.prevent.stop="onTableContextMenu(table, $event)"
        >
          <i
            v-if="table.table_type === 'virtual'"
            class="fa-solid fa-bolt table-icon virtual-icon"
            title="Virtual Flow Table"
          ></i>
          <i v-else class="fa-solid fa-table table-icon"></i>
          <span class="table-name">{{ table.name }}</span>
          <span
            v-if="table.table_type === 'virtual'"
            class="table-virtual-badge"
            title="Virtual Flow Table"
            >virtual</span
          >
          <span v-if="table.scd2" class="table-scd2-badge" title="SCD2 table">scd2</span>
          <span
            v-if="table.cdc_enabled"
            class="table-cdc-badge"
            title="Change tracking is on for this table"
            >changes</span
          >
          <el-tooltip
            v-if="table.table_type !== 'virtual' && table.file_exists === false"
            content="Table data file not found on disk"
            placement="top"
            :show-after="300"
          >
            <i class="fa-solid fa-triangle-exclamation missing-icon"></i>
          </el-tooltip>
          <div class="flow-actions" @click.stop>
            <button
              class="action-btn star-btn"
              :class="{ active: table.is_favorite }"
              :title="table.is_favorite ? 'Unfavorite' : 'Favorite'"
              @click="$emit('toggleTableFavorite', table.id)"
            >
              <i :class="table.is_favorite ? 'fa-solid fa-star' : 'fa-regular fa-star'"></i>
            </button>
            <button
              class="action-btn delete-btn"
              title="Delete table"
              @click="$emit('deleteTable', table.id)"
            >
              <i class="fa-solid fa-trash"></i>
            </button>
          </div>
        </div>
      </TreeSection>

      <TreeSection
        v-if="showVisualizationsSection"
        title="Visualizations"
        :count="visibleVisualizations.length"
        :storage-key="sectionKey('visualizations')"
        :default-expanded="sectionsDefaultExpanded"
        :search-active="searching"
      >
        <div
          v-for="viz in visibleVisualizations"
          :key="'v-' + viz.id"
          class="tree-table"
          @click.stop="$emit('selectVisualization', viz.id)"
        >
          <i
            :class="
              viz.source_type === 'sql'
                ? 'fa-solid fa-code table-icon viz-sql-icon'
                : 'fa-solid fa-chart-column table-icon viz-icon'
            "
            :title="viz.source_type === 'sql' ? 'SQL-source visualization' : 'Visualization'"
          ></i>
          <span class="table-name">{{ viz.name }}</span>
          <span v-if="viz.source_type === 'sql'" class="table-virtual-badge" title="SQL source">
            sql
          </span>
        </div>
      </TreeSection>

      <TreeSection
        v-if="showNotebooksSection"
        title="Notebooks"
        :count="visibleNotebooks.length"
        :storage-key="sectionKey('notebooks')"
        :default-expanded="sectionsDefaultExpanded"
        :search-active="searching"
      >
        <div
          v-for="nb in visibleNotebooks"
          :key="'nb-' + nb.id"
          class="tree-table"
          @click.stop="$emit('selectNotebook', nb.id)"
        >
          <i class="fa-solid fa-book table-icon notebook-icon" title="Notebook"></i>
          <span class="table-name">{{ nb.name }}</span>
          <div class="flow-actions" @click.stop>
            <button
              class="action-btn delete-btn"
              title="Delete notebook"
              @click="$emit('deleteNotebook', nb)"
            >
              <i class="fa-solid fa-trash"></i>
            </button>
          </div>
        </div>
      </TreeSection>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, watch } from "vue";
import { SCRATCH_NAMESPACE_NAMES, SYSTEM_NAMESPACE_NAMES } from "../../types";
import type { CatalogTable, FlowRegistration, GlobalArtifact, NamespaceTree } from "../../types";
import TreeSection from "./components/TreeSection.vue";
import { useCatalogTreeExpansion } from "./useCatalogTreeExpansion";
import { RUN_OUTCOME_BADGE, runOutcome } from "./runStatus";
import { isEmptySchema, isSeededSchema } from "./catalogStorageEdit";
import { useCatalogStore } from "../../stores/catalog-store";
import {
  flowMatches,
  namespaceNameMatches,
  normalizeQuery,
  nsKey,
  secKey,
  shownNamespaces,
  subtreeLeafCount,
  subtreeMatches,
  visibleArtifacts as filterArtifacts,
  visibleFlows as filterFlows,
  visibleNotebooks as filterNotebooks,
  visibleTables as filterTables,
  visibleVisualizations as filterVisualizations,
  type SectionKind,
  type TreeFilter,
} from "./catalogTreeFilter";
import SharedBadge from "../../components/sharing/SharedBadge.vue";
import CatalogStorageBadge from "./CatalogStorageBadge.vue";
import ExternalCatalogBadge from "./ExternalCatalogBadge.vue";
import { utcTime } from "./externalCatalog";
import { hubFlowVersionTitle, isHubRow, unavailableReason } from "./hubRows";
import { useResourceSharing } from "../../composables/useResourceSharing";
import { useTablePicks } from "./tablePicks";

const { isMultiUser, isOwned, canManage, canShare } = useResourceSharing();

const LAST_RUN_TITLE = {
  success: "Last run succeeded",
  failed: "Last run failed",
  cancelled: "Last run was cancelled",
  running: "Running",
};

function lastRunClass(flow: FlowRegistration): string {
  return RUN_OUTCOME_BADGE[runOutcome(flow.last_run_success, flow.last_run_cancelled)];
}

function lastRunTitle(flow: FlowRegistration): string {
  return LAST_RUN_TITLE[runOutcome(flow.last_run_success, flow.last_run_cancelled)];
}

const props = withDefaults(
  defineProps<{
    node: NamespaceTree;
    selectedFlowId: number | null;
    selectedArtifactId: number | null;
    selectedTableId: number | null;
    selectedNamespaceId?: number | null;
    selectedSemanticNamespaceId?: number | null;
    searchQuery?: string;
    showUnavailable?: boolean;
    // Set when an ancestor namespace matched the search by its own name: this
    // subtree is then shown in full rather than filtered down to matches.
    filterBypass?: boolean;
  }>(),
  {
    selectedNamespaceId: null,
    selectedSemanticNamespaceId: null,
    searchQuery: "",
    showUnavailable: false,
    filterBypass: false,
  },
);

const emit = defineEmits([
  "selectFlow",
  "selectArtifact",
  "selectTable",
  "selectNamespace",
  "selectSemanticModel",
  "tableContextMenu",
  "artifactContextMenu",
  "flowContextMenu",
  "selectVisualization",
  "selectNotebook",
  "deleteNotebook",
  "toggleFavorite",
  "toggleTableFavorite",
  "registerFlow",
  "registerTable",
  "createSchema",
  "deleteTable",
  "deleteFlow",
  "namespaceShare",
  "cleanupNamespace",
  "deleteNamespace",
  "syncExternal",
  "selectExternalTable",
]);

function containsFlow(node: NamespaceTree, flowId: number): boolean {
  if (node.flows.some((f) => f.id === flowId)) return true;
  return node.children.some((child) => containsFlow(child, flowId));
}

function containsArtifact(node: NamespaceTree, artifactId: number): boolean {
  if ((node.artifacts ?? []).some((a) => a.id === artifactId)) return true;
  return node.children.some((child) => containsArtifact(child, artifactId));
}

function containsTable(node: NamespaceTree, tableId: number): boolean {
  if ((node.tables ?? []).some((t) => t.id === tableId)) return true;
  return node.children.some((child) => containsTable(child, tableId));
}

const isHub = computed(() => isHubRow(props.node));
// Why this Flowfile cannot use a hub catalog's tables; the row shows only under "Show unavailable".
const reason = computed(() => unavailableReason(props.node));

const picks = useTablePicks();

// Cmd/Ctrl-click toggles a table into the multi-selection, Shift-click picks the range in this schema.
function onTableClick(table: CatalogTable, event: MouseEvent) {
  const toggle = event.metaKey || event.ctrlKey;
  if (!toggle && !event.shiftKey) {
    picks.clear();
    emit("selectTable", table.id);
    return;
  }
  picks.pick({
    id: table.id,
    siblings: visibleTables.value.map((t) => t.id),
    range: event.shiftKey && !toggle,
    open: props.selectedTableId,
  });
}

// A right-click outside the selection acts on that table alone.
function onTableContextMenu(table: CatalogTable, event: MouseEvent) {
  if (!picks.isPicked(table.id)) picks.clear();
  emit("tableContextMenu", { table, x: event.clientX, y: event.clientY });
}

// A schema's model only; a catalog's joins across schemas live on the catalog's page.
// A hub schema shows it when the hub sends its model.
const showSemanticEntry = computed(
  () =>
    props.node.level === 1 &&
    (!isHub.value || !!props.node.semantic_model) &&
    reason.value === null &&
    !searching.value &&
    props.node.semantic_model_readable !== false,
);
// A count of what waits for review is a task; someone who may not write here is not given one.
const semanticPending = computed(() =>
  props.node.can_write === false ? 0 : (props.node.semantic_model?.pending ?? 0),
);

const rawQuery = computed(() => normalizeQuery(props.searchQuery));
const searching = computed(() => rawQuery.value.length > 0);
// A namespace matched by its own name shows everything it holds.
const bypass = computed(
  () => props.filterBypass || (searching.value && namespaceNameMatches(props.node, rawQuery.value)),
);
const filter = computed<TreeFilter>(() => ({
  query: bypass.value ? "" : rawQuery.value,
  showUnavailable: props.showUnavailable,
}));

const shownChildren = computed(() => shownNamespaces(props.node.children, filter.value));
const visibleFlows = computed(() => filterFlows(props.node, filter.value));
const visibleTables = computed(() => filterTables(props.node, filter.value));
const visibleVisualizations = computed(() => filterVisualizations(props.node, filter.value));
const visibleNotebooks = computed(() => filterNotebooks(props.node, filter.value));
const visibleArtifacts = computed(() => filterArtifacts(props.node, filter.value));

// System namespaces holding disk-backed/quick-created flows — they accumulate a
// lot of entries, so collapse them by default to keep the tree tidy.
const AUTO_COLLAPSE_NAMESPACES = new Set(["Local Flows", "Unnamed Flows", "Python Editor"]);
// Expansion state is shared + persisted to localStorage; user toggles and
// selection-driven expands both stick, so the tree reopens as left. Search
// expansion is derived from the matches instead, and never persists.
const treeState = useCatalogTreeExpansion();
const matchesSearch = computed(() => searching.value && subtreeMatches(props.node, filter.value));
const expanded = computed({
  get: () =>
    searching.value
      ? treeState.isExpandedDuringSearch(nsKey(props.node.id), matchesSearch.value)
      : treeState.isExpanded(nsKey(props.node.id), !AUTO_COLLAPSE_NAMESPACES.has(props.node.name)),
  set: (value) => {
    if (searching.value) treeState.setExpandedDuringSearch(nsKey(props.node.id), value);
    else treeState.setExpanded(nsKey(props.node.id), value);
  },
});
const toggle = () => {
  expanded.value = !expanded.value;
};

// Persisted keys — the format stays in the shared helper.
const sectionKey = (kind: SectionKind) => secKey(props.node.id, kind);

// Catalog (level 0): row click opens its settings panel; the chevron toggles expand.
// Schema (level 1): row click keeps the toggle behavior.
const onRowClick = () => {
  if (props.node.level === 0) emit("selectNamespace", props.node.id);
  else toggle();
};

// Sections inside system namespaces stay collapsed by default; the default
// schema and user-created namespaces open fully uncollapsed.
const sectionsDefaultExpanded = computed(() => !SYSTEM_NAMESPACE_NAMES.has(props.node.name));

const isScratchSchema = computed(
  () => props.node.level === 1 && SCRATCH_NAMESPACE_NAMES.has(props.node.name),
);

const catalogStore = useCatalogStore();

const keptElsewhere = computed(() => !!props.node.kept_elsewhere);

// A schema another catalog keeps is removed here only once that catalog stopped listing it.
const canDeleteSchema = computed(
  () =>
    props.node.level === 1 &&
    (!keptElsewhere.value || !!props.node.gone_since) &&
    !SYSTEM_NAMESPACE_NAMES.has(props.node.name) &&
    !isSeededSchema(props.node, catalogStore.tree) &&
    canManage(props.node) &&
    props.node.can_manage !== false &&
    isEmptySchema(props.node),
);

const externalKey = computed(() => `${props.node.parent_id}:${props.node.id}`);
const externalState = computed(() => catalogStore.externalTables[externalKey.value]);
const showExternalTables = computed(
  () => props.node.level === 1 && keptElsewhere.value && !props.node.gone_since,
);

// Core sends the time as naive UTC; shown as the reader's local HH:MM.
const listedTime = computed(() => {
  if (props.node.parent_id === null) return null;
  const at = catalogStore.externalTablesListedAt(props.node.parent_id, props.node.id);
  if (!at) return null;
  const when = utcTime(at);
  if (Number.isNaN(when.getTime())) return null;
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${pad(when.getHours())}:${pad(when.getMinutes())}`;
});

function relistTables() {
  if (props.node.parent_id === null) return;
  void catalogStore.loadExternalTables(props.node.parent_id, props.node.id, true);
}

// Opening a catalog kept elsewhere brings its schemas in line (core skips it when done within half a minute);
// opening one of its schemas lists that schema's tables, again when the list is more than a minute old.
watch(
  expanded,
  (open) => {
    if (!open || !keptElsewhere.value) return;
    if (props.node.level === 0) emit("syncExternal", { id: props.node.id, force: false });
    else if (
      showExternalTables.value &&
      props.node.parent_id !== null &&
      !externalState.value?.loading &&
      catalogStore.externalTablesStale(props.node.parent_id, props.node.id)
    )
      void catalogStore.loadExternalTables(props.node.parent_id, props.node.id);
  },
  { immediate: true },
);

const showFlowsSection = computed(() => props.node.level === 1 && visibleFlows.value.length > 0);
const showModelsSection = computed(
  () => props.node.level === 1 && visibleArtifacts.value.length > 0,
);
const showTablesSection = computed(() => props.node.level === 1 && visibleTables.value.length > 0);
const showVisualizationsSection = computed(
  () => props.node.level === 1 && visibleVisualizations.value.length > 0,
);
const showNotebooksSection = computed(
  () => props.node.level === 1 && visibleNotebooks.value.length > 0,
);

// Open this namespace down to one of its sections, so a selection made elsewhere
// (detail panel, deep link) is visible.
const revealSection = (kind: SectionKind) => {
  expanded.value = true;
  treeState.setExpanded(sectionKey(kind), true);
};

watch(
  () => props.selectedFlowId,
  (flowId) => {
    if (flowId !== null && containsFlow(props.node, flowId)) revealSection("flows");
  },
);

watch(
  () => props.selectedArtifactId,
  (artifactId) => {
    if (artifactId !== null && containsArtifact(props.node, artifactId)) revealSection("models");
  },
);

watch(
  () => props.selectedTableId,
  (tableId) => {
    if (tableId !== null && containsTable(props.node, tableId)) revealSection("tables");
  },
);

function countUniqueArtifactNames(artifacts: GlobalArtifact[]): number {
  return new Set(artifacts.map((a) => a.name)).size;
}

const totalFlows = computed(() => {
  // While searching the chip counts hits, not the namespace's full contents.
  if (searching.value) return subtreeLeafCount(props.node, filter.value);
  let count =
    props.node.flows.length +
    countUniqueArtifactNames(props.node.artifacts ?? []) +
    (props.node.tables ?? []).length;
  for (const child of props.node.children) {
    count +=
      child.flows.length +
      countUniqueArtifactNames(child.artifacts ?? []) +
      (child.tables ?? []).length;
  }
  return count;
});
</script>

<style scoped>
.tree-node {
  user-select: none;
}

.tree-row {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-1) var(--spacing-2);
  border-radius: var(--border-radius-md);
  cursor: pointer;
  transition: background var(--transition-fast);
}

.tree-row:hover {
  background: var(--color-background-hover);
}

.tree-row.selected {
  background: var(--color-primary-light, rgba(59, 130, 246, 0.1));
}

.tree-row.unavailable {
  opacity: 0.55;
}

.ns-unavailable {
  margin: 0 0 var(--spacing-1);
  padding: 0 var(--spacing-2) 0 calc(var(--spacing-2) + 22px);
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  line-height: 1.4;
}

.chevron {
  width: 14px;
  font-size: 10px;
  color: var(--color-text-muted);
  text-align: center;
  flex-shrink: 0;
}

.ns-icon {
  color: var(--color-accent);
  font-size: var(--font-size-sm);
  flex-shrink: 0;
}

.ns-name {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  flex: 1;
}

.ns-count {
  font-size: 11px;
  color: var(--color-text-muted);
  background: var(--color-background-tertiary);
  padding: 0 6px;
  border-radius: var(--border-radius-full);
  line-height: 18px;
}

.tree-actions {
  display: flex;
  gap: 2px;
  opacity: 0;
  transition: opacity var(--transition-fast);
}

.tree-row:hover .tree-actions {
  opacity: 1;
}

.listed-line {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
}

.tree-children {
  padding-left: var(--spacing-4);
}

.tree-child-wrapper + .tree-child-wrapper {
  margin-top: var(--spacing-2);
  padding-top: var(--spacing-2);
  border-top: 1px solid var(--color-border-light);
}

.tree-flow {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-1) var(--spacing-2);
  border-radius: var(--border-radius-md);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.tree-flow:hover {
  background: var(--color-background-hover);
}

.tree-flow.selected {
  background: var(--color-primary-light, rgba(59, 130, 246, 0.1));
}

.flow-icon {
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
  flex-shrink: 0;
}

.flow-label {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-width: 0;
}

.flow-name,
.flow-summary {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.flow-name {
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
}

.flow-summary {
  font-size: 11px;
  line-height: 1.4;
  color: var(--color-text-muted);
}

.flow-version {
  font-size: 11px;
  color: var(--color-text-muted);
  background: var(--color-background-tertiary);
  padding: 0 5px;
  border-radius: var(--border-radius-sm);
  line-height: 18px;
  flex-shrink: 0;
  font-family: var(--font-family-mono);
}

.flow-actions {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  opacity: 0;
  transition: opacity var(--transition-fast);
}

.tree-flow:hover .flow-actions,
.tree-flow.selected .flow-actions {
  opacity: 1;
}

.action-btn {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 22px;
  height: 22px;
  border: none;
  background: transparent;
  color: var(--color-text-muted);
  cursor: pointer;
  border-radius: var(--border-radius-sm);
  font-size: 12px;
  transition: all var(--transition-fast);
}

.action-btn:hover {
  background: var(--color-background-tertiary);
  color: var(--color-primary);
}

.star-btn.active {
  color: var(--color-warning);
}

.run-indicator {
  width: 8px;
  height: 8px;
  border-radius: var(--border-radius-full);
  flex-shrink: 0;
}

.run-indicator.success {
  background: var(--color-success);
}
.run-indicator.failure {
  background: var(--color-danger);
}
.run-indicator.cancelled {
  background: var(--color-text-muted);
}

.tree-flow.file-missing,
.tree-table.file-missing,
.tree-artifact.file-missing {
  opacity: 0.55;
}
.tree-flow.file-missing .flow-icon,
.tree-table.file-missing .table-icon,
.tree-artifact.file-missing .artifact-icon {
  color: var(--color-warning);
}

.missing-icon {
  font-size: 11px;
  color: var(--color-warning);
  flex-shrink: 0;
}

.delete-btn:hover {
  color: var(--color-danger) !important;
  background: color-mix(in srgb, var(--color-danger) 10%, transparent) !important;
}

/* ========== Artifact Items ========== */
.tree-artifact {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-1) var(--spacing-2);
  border-radius: var(--border-radius-md);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.tree-artifact:hover {
  background: var(--color-background-hover);
}

.tree-artifact.selected {
  background: var(--color-primary-light, rgba(59, 130, 246, 0.1));
}

.tree-artifact .artifact-icon {
  color: var(--color-primary);
  font-size: var(--font-size-sm);
  flex-shrink: 0;
}

.tree-artifact .artifact-name {
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  flex: 1;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.artifact-versions-count {
  font-size: 11px;
  color: var(--color-text-muted);
  flex-shrink: 0;
}

.artifact-version {
  font-size: 11px;
  color: var(--color-text-muted);
  background: var(--color-background-tertiary);
  padding: 0 5px;
  border-radius: var(--border-radius-sm);
  line-height: 18px;
  flex-shrink: 0;
  font-family: var(--font-family-mono);
}

/* ========== Catalog Table Items ========== */
.tree-table {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-1) var(--spacing-2);
  border-radius: var(--border-radius-md);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.tree-table:hover {
  background: var(--color-background-hover);
}

.tree-table:hover .flow-actions,
.tree-table.selected .flow-actions {
  opacity: 1;
}

.semantic-pending-badge {
  margin-left: auto;
  min-width: 18px;
  padding: 0 var(--spacing-1);
  border-radius: 9px;
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  text-align: center;
}

.tree-table.selected {
  background: var(--color-primary-light, rgba(59, 130, 246, 0.1));
}

.tree-table .table-icon {
  color: var(--color-success);
  font-size: var(--font-size-sm);
  flex-shrink: 0;
}

.tree-table .virtual-icon {
  color: var(--el-color-primary, var(--color-primary));
}

.tree-table .viz-icon {
  color: var(--el-color-primary, var(--color-primary));
}

.tree-table .viz-sql-icon {
  color: var(--el-color-warning, #e6a23c);
}

.tree-table .notebook-icon {
  color: #8957e5;
}

.table-virtual-badge {
  font-size: 10px;
  color: var(--el-color-primary, var(--color-primary));
  background: var(--el-color-primary-light-9, rgba(64, 158, 255, 0.1));
  padding: 0 5px;
  border-radius: var(--border-radius-sm);
  line-height: 16px;
  flex-shrink: 0;
  font-weight: var(--font-weight-medium);
}

.table-scd2-badge {
  font-size: 10px;
  color: var(--el-color-warning, #e6a23c);
  background: var(--el-color-warning-light-9, rgba(230, 162, 60, 0.1));
  padding: 0 5px;
  border-radius: var(--border-radius-sm);
  line-height: 16px;
  flex-shrink: 0;
  font-weight: var(--font-weight-medium);
}

.table-cdc-badge {
  font-size: 10px;
  color: var(--el-color-success, #67c23a);
  background: var(--el-color-success-light-9, rgba(103, 194, 58, 0.1));
  padding: 0 5px;
  border-radius: var(--border-radius-sm);
  line-height: 16px;
  flex-shrink: 0;
  font-weight: var(--font-weight-medium);
}

.tree-table .external-table-icon {
  color: var(--el-color-success, #67c23a);
}

.tree-note {
  padding: var(--spacing-1) var(--spacing-2);
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
}

.tree-note.error {
  color: var(--el-color-danger, #f56c6c);
}

.tree-table .table-name {
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  flex: 1;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
</style>
