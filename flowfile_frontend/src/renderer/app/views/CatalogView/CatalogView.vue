<template>
  <div class="catalog-view">
    <!-- Tab Bar. Compact mode (persisted) folds every label but the active tab's;
         the section captions stay, and hovering a section unfolds its labels. -->
    <div
      v-show="!presentation.presenting"
      class="catalog-tabs"
      :class="{ 'is-compact': tabsCompact }"
    >
      <template v-for="(group, gi) in tabGroups" :key="group.key">
        <div v-if="gi > 0" class="tab-group-divider" aria-hidden="true"></div>
        <div class="tab-group">
          <span v-if="group.label" class="tab-group-label" aria-hidden="true">
            {{ group.label }}
          </span>
          <button
            v-for="tab in group.tabs"
            :key="tab.key"
            class="catalog-tab"
            :class="{ active: catalogStore.activeTab === tab.key }"
            :title="tabsCompact && catalogStore.activeTab !== tab.key ? tab.label : undefined"
            @click="handleTabClick(tab.key)"
          >
            <i :class="tab.icon"></i>
            <span class="tab-label">{{ tab.label }}</span>
            <span v-if="tab.badge !== null" class="tab-badge">{{ tab.badge }}</span>
            <span
              v-else-if="tab.badgePending"
              class="tab-badge tab-badge--pending"
              aria-hidden="true"
            ></span>
          </button>
        </div>
      </template>
      <div class="tab-spacer"></div>
      <el-tooltip
        :content="tabsCompact ? 'Show tab labels' : 'Compact tabs'"
        placement="bottom"
        :show-after="400"
      >
        <button class="catalog-tab info-btn" @click="setTabsCompact(!tabsCompact)">
          <i :class="tabsCompact ? 'fa-solid fa-angles-right' : 'fa-solid fa-angles-left'"></i>
        </button>
      </el-tooltip>
      <template v-if="!isExtensionsSection">
        <el-tooltip content="Refresh" placement="bottom" :show-after="400">
          <button class="catalog-tab info-btn" :disabled="refreshing" @click="refreshAll">
            <i class="fa-solid fa-arrows-rotate" :class="{ 'fa-spin': refreshing }"></i>
          </button>
        </el-tooltip>
      </template>
    </div>

    <!-- Main Content -->
    <div class="catalog-content">
      <!-- Sidebar: catalog tree, collapsible to a thin rail; absent on the extension pages -->
      <div
        v-if="!isExtensionsSection"
        v-show="!presentation.presenting"
        class="catalog-sidebar"
        :class="{ 'is-collapsed': treeCollapsed }"
      >
        <button
          v-if="treeCollapsed"
          type="button"
          class="tree-rail"
          title="Show catalogs"
          aria-label="Show catalogs"
          @click="setTreeCollapsed(false)"
        >
          <i class="fa-solid fa-angles-right"></i>
          <span class="tree-rail-label">Catalogs</span>
        </button>
        <div class="sidebar-header">
          <h3>Catalogs</h3>
          <button
            type="button"
            class="tree-collapse-btn"
            title="Hide catalogs"
            aria-label="Hide catalogs"
            @click="setTreeCollapsed(true)"
          >
            <i class="fa-solid fa-angles-left"></i>
          </button>
          <el-dropdown
            v-if="showsNew"
            trigger="click"
            placement="bottom-end"
            class="sidebar-new-dropdown"
            data-testid="catalog-new"
          >
            <button class="btn btn-primary btn-sm sidebar-new-btn">
              <i class="fa-solid fa-plus"></i>
              New
              <i class="fa-solid fa-chevron-down caret"></i>
            </button>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item @click="showCreateNamespace = true">
                  <i class="fa-solid fa-plus fa-fw"></i> New catalog
                </el-dropdown-item>
                <el-dropdown-item
                  v-if="mayAddExternal"
                  data-testid="catalog-new-external"
                  @click="showExternalCatalog = true"
                >
                  <i class="fa-solid fa-link fa-fw"></i> Add a catalog from elsewhere
                </el-dropdown-item>
                <el-dropdown-item @click="openRegisterTableGlobal">
                  <i class="fa-solid fa-table fa-fw"></i> Register table
                </el-dropdown-item>
                <el-dropdown-item @click="openRegisterFlowGlobal">
                  <i class="fa-solid fa-file-circle-plus fa-fw"></i> Register flow
                </el-dropdown-item>
                <el-dropdown-item @click="showCreateVirtualTable = true">
                  <i class="fa-solid fa-bolt fa-fw"></i> Create virtual table
                </el-dropdown-item>
                <el-dropdown-item
                  divided
                  data-testid="catalog-new-samples"
                  @click="sampleDataStore.open()"
                >
                  <i class="fa-solid fa-flask fa-fw"></i> Sample data…
                </el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>

        <!-- Catalog Tree -->
        <div class="tree-container">
          <div class="sidebar-filters">
            <input v-model="searchQuery" class="search-input" placeholder="Filter catalog…" />
            <label class="unavailable-toggle">
              <input v-model="showUnavailable" type="checkbox" />
              <span>Show unavailable</span>
            </label>
          </div>
          <div
            v-if="pickedTableIds.length"
            class="picked-bar"
            role="status"
            data-testid="catalog-picked-bar"
          >
            <span class="picked-count">{{ pickedCountLabel }}</span>
            <button
              v-if="dashboardAi.shown"
              class="btn btn-primary btn-sm"
              :disabled="dashboardAi.disabled"
              :title="dashboardAi.title"
              data-testid="catalog-picked-dashboard"
              @click="buildDashboardFrom(pickedTableIds)"
            >
              <i class="fa-solid fa-wand-magic-sparkles"></i> Build dashboard
              <template v-if="dashboardAi.leftOut && !dashboardAi.disabled">
                ({{ dashboardAi.count }} of {{ pickedTableIds.length }})
              </template>
            </button>
            <button
              class="btn btn-secondary btn-sm"
              title="Clear selection"
              aria-label="Clear selection"
              data-testid="catalog-picked-clear"
              @click="tablePicks.clear()"
            >
              <i class="fa-solid fa-xmark"></i>
            </button>
          </div>
          <div
            v-if="!catalogStore.treeLoaded && catalogStore.overviewFailed"
            class="overview-error"
          >
            <span>Couldn't load catalogs.</span>
            <button class="btn btn-secondary btn-sm" @click="retryOverview">Retry</button>
          </div>
          <div v-else-if="!catalogStore.treeLoaded" class="loading-state">Loading...</div>
          <div v-else-if="catalogStore.tree.length === 0" class="empty-state">
            <p>No catalogs yet.</p>
            <button class="btn btn-primary btn-sm" @click="showCreateNamespace = true">
              <i class="fa-solid fa-plus"></i> Create your first catalog
            </button>
            <button
              class="btn btn-secondary btn-sm"
              data-testid="catalog-empty-samples"
              @click="sampleDataStore.open()"
            >
              <i class="fa-solid fa-flask"></i> Browse sample data
            </button>
          </div>
          <div v-else>
            <p v-if="treeEmptyNote" class="search-empty">{{ treeEmptyNote }}</p>
            <p v-if="treeSearchFilter.query && searchMatchCount === 0" class="search-empty">
              No matches for "{{ searchQuery.trim() }}".
              <template v-if="hiddenUnavailableMatches > 0">
                Tick "Show unavailable" — the only matches are
                {{
                  hasHubRows
                    ? "missing or out of this Flowfile's reach"
                    : "items whose files are missing"
                }}.
              </template>
            </p>
            <template v-for="group in treeGroups" :key="group.place ?? ''">
              <div v-if="showsPlaces(treeGroups)" class="tree-place" data-testid="catalog-place">
                {{ group.place }}
              </div>
              <CatalogTreeNode
                v-for="node in group.rows"
                :key="node.id"
                :node="node"
                :selected-flow-id="catalogStore.selectedFlowId"
                :selected-artifact-id="catalogStore.selectedArtifactId"
                :selected-table-id="catalogStore.selectedTableId"
                :selected-namespace-id="catalogStore.selectedNamespaceId"
                :selected-semantic-namespace-id="catalogStore.selectedSemanticNamespaceId"
                :search-query="searchQuery"
                :show-unavailable="showUnavailable"
                @select-flow="selectFlow($event)"
                @select-artifact="selectArtifact($event)"
                @select-table="selectTable($event)"
                @select-namespace="selectNamespace($event)"
                @select-semantic-model="selectSemanticModel($event)"
                @table-context-menu="onTableContextMenu($event)"
                @artifact-context-menu="onArtifactContextMenu($event)"
                @flow-context-menu="onFlowContextMenu($event)"
                @select-visualization="openVisualization($event)"
                @select-notebook="openNotebook($event)"
                @delete-notebook="handleDeleteNotebook($event)"
                @toggle-favorite="catalogStore.toggleFavorite($event)"
                @toggle-table-favorite="catalogStore.toggleTableFavorite($event)"
                @register-flow="openRegisterFlow($event)"
                @register-table="openRegisterTable($event)"
                @create-schema="openCreateSchema($event)"
                @delete-table="handleDeleteTable($event)"
                @delete-flow="handleDeleteFlow($event)"
                @namespace-share="openNamespaceShare($event)"
                @cleanup-namespace="handleCleanupNamespace($event)"
                @delete-namespace="handleDeleteSchema($event)"
                @sync-external="handleSyncExternal($event)"
                @select-external-table="selectExternalTable($event)"
              />
            </template>
          </div>
        </div>
      </div>

      <!-- Detail Panel -->
      <div class="catalog-detail" :class="{ 'is-presenting': presentation.presenting }">
        <!-- Nested page (dashboards); first so a lingering selection can't shadow it -->
        <router-view v-if="nestedPageTab" />
        <!-- A URL naming a selection waits for the overview rather than painting the tab's default panel first -->
        <div v-else-if="selectionAwaitsOverview" data-testid="detail-pending">
          <div v-if="catalogStore.overviewFailed" class="overview-error" role="alert">
            <span>Couldn't load the catalog: {{ catalogStore.overviewError }}</span>
            <button class="btn btn-secondary btn-sm" @click="retryOverview">Retry</button>
          </div>
          <div v-else class="loading-state">Loading...</div>
        </div>
        <!-- Run detail view: shown from the run's list row until its detail arrives -->
        <RunDetailPanel
          v-else-if="catalogStore.selectedRun"
          :run="catalogStore.selectedRun"
          :detail-pending="!catalogStore.selectedRunDetail"
          :detail-error="catalogStore.runDetailError"
          @retry-detail="retryRunDetail"
          @close="handleCloseDetail"
          @open-snapshot="openRunSnapshot($event)"
          @view-flow="navigateToFlow($event)"
          @view-schedule-runs="navigateToScheduleRuns"
        />
        <!-- A selected run or schedule nothing loaded describes yet -->
        <div v-else-if="pendingDetail" class="detail-pending" data-testid="detail-item-pending">
          <div class="detail-pending-header">
            <button class="back-btn" @click="handleCloseDetail">
              <i class="fa-solid fa-arrow-left"></i> Back
            </button>
            <h2>{{ pendingDetail.title }}</h2>
          </div>
          <div v-if="pendingDetail.error" class="overview-error" role="alert">
            <span>Couldn't load this {{ pendingDetail.kind }}: {{ pendingDetail.error }}</span>
            <button class="btn btn-secondary btn-sm" @click="pendingDetail.retry()">Retry</button>
          </div>
          <div v-else class="skeleton-list" aria-busy="true">
            <div class="skeleton-block detail-pending-meta"></div>
            <div v-for="i in 4" :key="i" class="skeleton-block skeleton-row"></div>
          </div>
        </div>
        <!-- Schedule detail view -->
        <ScheduleDetailPanel
          v-else-if="catalogStore.selectedSchedule"
          :schedule="catalogStore.selectedSchedule"
          @close="handleCloseDetail"
          @view-run="handleViewRun"
          @view-flow="navigateToFlow"
          @view-schedule-runs="navigateToScheduleRuns"
          @toggle-schedule="handleToggleScheduleFromDetail"
          @delete-schedule="handleDeleteScheduleFromDetail"
          @run-now="handleRunNowFromDetail"
          @cancel-schedule-run="handleCancelScheduleRun"
          @open-snapshot="openRunSnapshot($event)"
        />
        <!-- Artifact detail view -->
        <ArtifactDetailPanel
          v-else-if="catalogStore.selectedArtifact"
          :artifact="catalogStore.selectedArtifact"
          :versions="catalogStore.artifactVersions"
          :total-versions="catalogStore.artifactVersionsTotal"
          :page="catalogStore.artifactVersionsPage"
          :loading-versions="catalogStore.loadingArtifactVersions"
          @close="handleCloseDetail"
          @navigate-to-flow="navigateToFlow($event)"
          @delete-artifact="handleDeleteArtifact($event)"
          @delete-version="handleDeleteArtifactVersion($event)"
          @promote-version="handlePromoteArtifactVersion($event)"
          @set-versions-page="catalogStore.setArtifactVersionsPage($event)"
          @versions-changed="refreshArtifactVersions()"
        />
        <!-- A table of a catalog kept elsewhere, as that catalog describes it -->
        <ExternalTableDetailPanel
          v-else-if="externalSelection"
          :catalog="catalogStore.findNamespaceInTree(externalSelection.catalogId)"
          :catalog-id="externalSelection.catalogId"
          :schema-id="externalSelection.schemaId"
          :name="externalSelection.name"
          @close="handleCloseDetail"
          @navigate-to-flow="navigateToFlow($event)"
        />
        <SemanticModelPanel
          v-else-if="catalogStore.selectedSemanticNamespaceId !== null"
          :namespace-id="catalogStore.selectedSemanticNamespaceId"
          @close="handleCloseDetail"
        />
        <!-- Namespace (catalog) settings view -->
        <NamespaceDetailPanel
          v-else-if="catalogStore.selectedNamespace"
          :namespace="catalogStore.selectedNamespace"
          @close="handleCloseDetail"
          @open-semantic-model="selectSemanticModel($event)"
          @view-flow="navigateToFlow($event)"
        />
        <!-- Table detail view -->
        <TableDetailPanel
          v-else-if="catalogStore.selectedTable"
          :table="catalogStore.selectedTable"
          :preview="catalogStore.tablePreview"
          :loading-preview="catalogStore.loadingTablePreview"
          :preview-error="catalogStore.previewError"
          :table-history="catalogStore.tableHistory"
          :loading-table-history="catalogStore.loadingTableHistory"
          :table-history-stale="catalogStore.tableHistoryStale"
          :selected-version="catalogStore.selectedVersion"
          @close="handleCloseDetail"
          @delete-table="handleDeleteTable($event)"
          @toggle-table-favorite="catalogStore.toggleTableFavorite($event)"
          @navigate-to-flow="navigateToFlow($event)"
          @select-version="catalogStore.selectVersion($event)"
          @query-table="handleQueryTable($event)"
          @edit-sql="handleEditTableSql($event)"
          @recover-from-run="openRunSnapshot($event)"
          @load-preview="catalogStore.loadSelectedPreview()"
          @refresh-history="catalogStore.refreshTableHistory()"
          @edits-saved="catalogStore.handleTableEdited($event)"
          @restore-version="handleRestoreVersion($event)"
          @create-viz="openCreateViz($event)"
          @open-semantic-table="selectSemanticModel($event.namespaceId, $event.tableId)"
        />
        <!-- Flow detail view; a hub flow's is the same page with its versions and their Open on it -->
        <FlowDetailPanel
          v-else-if="catalogStore.selectedFlow"
          :flow="catalogStore.selectedFlow"
          :artifacts="catalogStore.flowArtifacts"
          :focus-runs="flowDetailFocusRuns"
          @runs-focused="flowDetailFocusRuns = false"
          @close="handleCloseDetail"
          @view-run="handleViewRun"
          @view-flow="navigateToFlow($event)"
          @view-schedule-runs="navigateToScheduleRuns"
          @toggle-favorite="catalogStore.toggleFavorite($event)"
          @toggle-follow="catalogStore.toggleFollow($event)"
          @open-flow="catalogStore.selectedFlow && openFlowInDesigner(catalogStore.selectedFlow)"
          @modify-in-notebook="
            catalogStore.selectedFlow &&
            openFlowInDesigner(catalogStore.selectedFlow, { codePane: 'notebook' })
          "
          @select-table="selectTable($event)"
          @select-external-table="selectExternalTable($event)"
          @delete-flow="handleDeleteFlow($event)"
          @rename-flow="handleRenameFlow"
          @move-flow="handleMoveFlow"
          @add-schedule="handleAddFlowSchedule"
          @run-flow="handleRunFlow"
          @cancel-flow-run="handleCancelFlowRun"
          @select-schedule="selectSchedule"
          @recover-from-snapshot="openRunSnapshot($event)"
          @open-snapshot="openRunSnapshot($event)"
        >
          <template v-if="isHubRow(catalogStore.selectedFlow)" #remote>
            <HubFlowDetailPanel
              :flow="catalogStore.selectedFlow"
              @open="openHubFlowInDesigner(catalogStore.selectedFlow, $event)"
            />
          </template>
        </FlowDetailPanel>
        <!-- Run history overview -->
        <RunOverviewPanel
          v-else-if="catalogStore.activeTab === 'runs'"
          @view-run="handleViewRun"
          @view-flow="navigateToFlow($event)"
          @view-schedule-runs="navigateToScheduleRuns"
          @open-snapshot="openRunSnapshot($event)"
        />
        <!-- Schedule overview -->
        <ScheduleOverviewPanel
          v-else-if="catalogStore.activeTab === 'schedules'"
          @create-schedule="showCreateSchedule = true"
          @toggle-schedule="handleToggleSchedule"
          @delete-schedule="handleDeleteSchedule"
          @run-now="handleRunNow"
          @cancel-schedule-run="handleCancelScheduleRun"
          @view-flow="navigateToFlow"
          @select-schedule="selectSchedule"
        />
        <!-- Alerts (notification channels, account-wide rules, delivery history) -->
        <AlertsPanel v-else-if="catalogStore.activeTab === 'alerts'" />
        <!-- Favorites list -->
        <div v-else-if="catalogStore.activeTab === 'favorites'" class="favorites-panel">
          <h2>Favorites</h2>
          <template v-if="catalogStore.favorites.length === 0 && !catalogStore.overviewLoaded">
            <div v-if="catalogStore.overviewFailed" class="overview-error" role="alert">
              <span>Couldn't load favorites: {{ catalogStore.overviewError }}</span>
              <button class="btn btn-secondary btn-sm" @click="retryOverview">Retry</button>
            </div>
            <div v-else class="skeleton-list" aria-busy="true">
              <div v-for="i in 3" :key="i" class="skeleton-block skeleton-row"></div>
            </div>
          </template>
          <EmptyState
            v-else-if="catalogStore.favorites.length === 0"
            icon="fa-solid fa-star"
            title="No favorites yet"
            description="Star flows from the catalog tree to see them here."
          />
          <template v-else>
            <div class="favorites-filter-bar">
              <el-input
                v-model="favoritesSearch"
                placeholder="Search favorites"
                clearable
                size="small"
                style="width: 240px"
              />
            </div>
            <div class="favorites-list">
              <FlowListItem
                v-for="flow in filteredFavorites"
                :key="flow.id"
                :flow="flow"
                :selected="catalogStore.selectedFlowId === flow.id"
                @select="selectFlow(flow.id)"
                @toggle-favorite="catalogStore.toggleFavorite(flow.id)"
              />
            </div>
          </template>
        </div>
        <!-- SQL Editor -->
        <SqlEditorPanel
          v-else-if="catalogStore.activeTab === 'sql'"
          @view-table="selectTable($event)"
        />
        <!-- Notebook (mixed Python / Markdown exploration console) -->
        <NotebookPanel v-else-if="catalogStore.activeTab === 'notebook'" />
        <!-- Dashboards (charts + dashboards) -->
        <VisualsPanel
          v-else-if="catalogStore.activeTab === 'visuals'"
          @view-table="selectTable($event)"
        />
        <!-- Published APIs -->
        <ApisPanel
          v-else-if="catalogStore.activeTab === 'apis'"
          @view-flow="navigateToFlow($event)"
        />
        <!-- Custom nodes (root-level: default dir + mounted folders) -->
        <CustomNodesPanel v-else-if="catalogStore.activeTab === 'customNodes'" />
        <!-- Community nodes (browse + install from the registry) -->
        <CommunityNodesPanel v-else-if="isCommunityTab" />
        <!-- Stats overview -->
        <StatsPanel
          v-else
          :stats="catalogStore.stats"
          :flows="catalogStore.allFlows"
          :tables="catalogStore.allTables"
          :favorites="catalogStore.favorites"
          :runs="catalogStore.runs"
          @view-run="handleViewRun"
          @view-flow="navigateToFlow($event)"
          @view-schedule-runs="navigateToScheduleRuns"
          @open-snapshot="openRunSnapshot($event)"
          @view-table="selectTable($event)"
          @create-schedule="showCreateSchedule = true"
          @toggle-schedule="handleToggleSchedule"
          @delete-schedule="handleDeleteSchedule"
          @run-now="handleRunNow"
          @cancel-schedule-run="handleCancelScheduleRun"
          @select-schedule="selectSchedule"
          @open-tab="handleTabClick($event)"
        />
      </div>
    </div>

    <!-- Modals -->
    <ExternalCatalogModal
      :visible="showExternalCatalog"
      @close="showExternalCatalog = false"
      @saved="selectNamespace($event.id)"
    />

    <CreateNamespaceModal
      :visible="showCreateNamespace"
      :parent-id="createSchemaParentId"
      @close="
        showCreateNamespace = false;
        createSchemaParentId = null;
      "
    />

    <RegisterFlowModal
      :visible="showRegisterFlow"
      :namespace-id="registerFlowNamespaceId"
      :default-namespace-id="defaultNamespaceId"
      @close="showRegisterFlow = false"
    />

    <RegisterTableModal
      :visible="showRegisterTable"
      :namespace-id="registerTableNamespaceId"
      :default-namespace-id="defaultNamespaceId"
      @close="showRegisterTable = false"
    />

    <CreateVirtualTableModal
      :visible="showCreateVirtualTable"
      :namespace-id="registerTableNamespaceId"
      :default-namespace-id="defaultNamespaceId"
      @close="showCreateVirtualTable = false"
    />

    <CreateScheduleModal
      :visible="showCreateSchedule"
      :flows="catalogStore.allFlows"
      :tables="catalogStore.allTables"
      :preselected-flow-id="preselectedFlowId"
      @close="
        showCreateSchedule = false;
        preselectedFlowId = null;
      "
      @create="handleCreateSchedule"
    />

    <!-- Saved-viz viewer (opened from the catalog tree) -->
    <el-dialog
      v-model="vizViewerOpen"
      title="Visualization"
      width="92vw"
      destroy-on-close
      append-to-body
      :before-close="onVizViewerBeforeClose"
      @close="closeVizViewer"
    >
      <VisualizationViewer
        v-if="vizViewerOpen && activeVizId !== null"
        ref="vizViewerRef"
        :viz-id="activeVizId"
        :appearance="vizViewerAppearance"
      />
    </el-dialog>

    <!-- New visualization editor (opened from a table's right-click menu) -->
    <el-dialog
      v-model="vizEditorOpen"
      title="New visualization"
      width="92vw"
      destroy-on-close
      append-to-body
      :before-close="onVizEditorBeforeClose"
    >
      <VisualizationEditor
        v-if="vizEditorOpen && vizEditorSource"
        ref="vizEditorRef"
        :source="vizEditorSource"
        :viz="null"
        :appearance="vizViewerAppearance"
        @saved="onVizCreated"
        @cancel="vizEditorOpen = false"
      />
    </el-dialog>

    <ShareDialog
      v-if="shareNamespace"
      v-model="showNamespaceShareDialog"
      resource-type="catalog_namespace"
      :resource-id="shareNamespace.id"
      :resource-name="shareNamespace.name"
      :can-manage-grants="canManageGrants(shareNamespace) && shareNamespace.can_manage !== false"
    />

    <!-- Right-click context menus for catalog tables and flows -->
    <Teleport to="body">
      <ContextMenu
        v-if="tableMenu"
        :position="{ x: tableMenu.x, y: tableMenu.y }"
        :options="tableMenuOptions"
        @select="onTableMenuSelect"
        @close="tableMenu = null"
      />
      <ContextMenu
        v-if="flowMenu"
        :position="{ x: flowMenu.x, y: flowMenu.y }"
        :options="flowMenuOptions"
        @select="onFlowMenuSelect"
        @close="flowMenu = null"
      />
      <ContextMenu
        v-if="artifactMenu"
        :position="{ x: artifactMenu.x, y: artifactMenu.y }"
        :options="artifactMenuOptions"
        @select="onArtifactMenuSelect"
        @close="artifactMenu = null"
      />
    </Teleport>

    <SampleDataDialog @open-namespace="selectNamespace" />
  </div>
</template>

<script setup lang="ts">
// TODO(refactor): God component (~1700 LOC). Plan to extract:
//   - useModalState composable: 8 dialog refs at lines 472-490
//   - 19 async handlers: move into catalog-store.ts as Pinia actions (~lines 657-927)
//   - useRouteSync composable: applyRouteToStore (~lines 930-993)
import { computed, h, onMounted, onUnmounted, ref, watch } from "vue";
import { ElCheckbox, ElLoading, ElMessage, ElMessageBox } from "element-plus";
import { useRoute, useRouter } from "vue-router";
import { useCatalogStore, type CatalogItemKind } from "../../stores/catalog-store";
import { useProjectStore } from "../../stores/project-store";
import { useSemanticModelStore } from "../../stores/semantic-model-store";
import { useNotebookStore } from "../../stores/notebook-store";
import { useSqlEditorStore } from "../../stores/sql-editor-store";
import { useSampleDataStore } from "../../stores/sample-data-store";
import { useFlowStore } from "../../stores/flow-store";
import { useEditorStore } from "../../stores/editor-store";
import { usePresentationStore } from "../../stores/presentation-store";
import type { CodeMode } from "../DesignerView/CodeGenerator/codeMode";
import { useNotificationsStore } from "../../stores/notifications-store";
import { CatalogApi } from "../../api/catalog.api";
import { FlowApi } from "../../api/flow.api";
import { copyToClipboard } from "../../utils/clipboardUtils";
import { addConfiguredNodeOperations } from "../../utils/graphOperations";
import type { NotebookSummary } from "../../api/notebook.api";
import { EmptyState } from "../../components/common";
import ContextMenu from "../../components/common/ContextMenu/ContextMenu.vue";
import CatalogTreeNode from "./CatalogTreeNode.vue";
import FlowListItem from "./FlowListItem.vue";
import FlowDetailPanel from "./FlowDetailPanel.vue";
import HubFlowDetailPanel from "./HubFlowDetailPanel.vue";
import ArtifactDetailPanel from "./ArtifactDetailPanel.vue";
import TableDetailPanel from "./TableDetailPanel.vue";
import NamespaceDetailPanel from "./NamespaceDetailPanel.vue";
import ExternalCatalogModal from "./ExternalCatalogModal.vue";
import ExternalTableDetailPanel from "./ExternalTableDetailPanel.vue";
import SemanticModelPanel from "./SemanticModelPanel.vue";
import RunDetailPanel from "./RunDetailPanel.vue";
import StatsPanel from "./StatsPanel.vue";
import CreateNamespaceModal from "./CreateNamespaceModal.vue";
import RegisterFlowModal from "./RegisterFlowModal.vue";
import RegisterTableModal from "./RegisterTableModal.vue";
import RunOverviewPanel from "./RunOverviewPanel.vue";
import ScheduleOverviewPanel from "./ScheduleOverviewPanel.vue";
import ScheduleDetailPanel from "./ScheduleDetailPanel.vue";
import CreateScheduleModal from "./CreateScheduleModal.vue";
import AlertsPanel from "./AlertsPanel.vue";
import CreateVirtualTableModal from "./CreateVirtualTableModal.vue";
import SqlEditorPanel from "./SqlEditorPanel.vue";
import NotebookPanel from "./NotebookPanel.vue";
import VisualsPanel from "./VisualsPanel.vue";
import ApisPanel from "./ApisPanel.vue";
import CustomNodesPanel from "./CustomNodesPanel.vue";
import CommunityNodesPanel from "./CommunityNodesPanel.vue";
import SampleDataDialog from "./samples/SampleDataDialog.vue";
import VisualizationViewer from "./VisualizationViewer.vue";
import VisualizationEditor from "./VisualizationEditor.vue";
import ShareDialog from "../../components/sharing/ShareDialog.vue";
import { useResourceSharing } from "../../composables/useResourceSharing";
import { useAuthStore } from "../../stores/auth-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiDashboardStore } from "../../stores/ai-dashboard-store";
import { MAX_AI_SOURCES, tableIdsQuery } from "../DashboardsView/aiSourceScope";
import { useTablePicks } from "./tablePicks";
import { useWritableNamespaces } from "../../composables/useWritableNamespaces";
import {
  byPlace,
  chartSource,
  hubPresence as hubPresenceOf,
  isHubRow,
  isOffered,
  offersNew,
  showsPlaces,
} from "./hubRows";
import {
  OpenFromHubCancelled,
  OpenFromHubRefused,
  openHubFlowVersion,
} from "../../features/designer/openFromHub";
import { detailOf } from "../../utils/apiDetail";
import { tableChoice } from "../../components/nodes/node-types/elements/catalogPick";
import { useFlowOpener } from "../../composables/useFlowOpener";
import { useRecentFlows } from "../../composables/useRecentFlows";
import { catalogSaveErrorMessage } from "../../composables/saveError";
import { countMatches, normalizeQuery, shownNamespaces } from "./catalogTreeFilter";
import { apiErrorMessage, artifactRef, pageAfterDelete } from "./artifactVersions";
import { useCatalogTreeExpansion } from "./useCatalogTreeExpansion";
import { findNamespacePath } from "../../types";
import {
  CATALOG_TAB_GROUP_LABELS,
  catalogSectionOfTab,
  catalogTabsInSection,
  schedulesBadge,
} from "./catalogTabs";
import {
  catalogTabLocation,
  forgetCatalogSelection,
  lastCatalogQueryByTab,
} from "./catalogLastLocation";
import { useGraphicWalkerAppearance } from "../../composables/useGraphicWalkerAppearance";
import type {
  ArtifactVersionInfo,
  CatalogTab,
  CatalogTable,
  FlowRegistration,
  FlowSchedule,
  FlowScheduleCreate,
  GlobalArtifact,
  NamespaceTree,
  VizSourceDescriptor,
} from "../../types";
import type { ContextMenuOption } from "../../components/common/ContextMenu/types";

const router = useRouter();
const route = useRoute();

const catalogStore = useCatalogStore();
const semanticModelStore = useSemanticModelStore();
const presentation = usePresentationStore();
const projectStore = useProjectStore();
const notebookStore = useNotebookStore();
const sqlEditorStore = useSqlEditorStore();
const flowStore = useFlowStore();
const notificationsStore = useNotificationsStore();
const { openFlow } = useFlowOpener();
const { renameFlow: renameRecentFlow, reconcileWithCatalog } = useRecentFlows();

// Namespace sharing (one dialog for the whole tree).
const { canManageGrants, isMultiUser } = useResourceSharing();
const authStore = useAuthStore();
const { writableSchemaNamespaces } = useWritableNamespaces();
const shareNamespace = ref<NamespaceTree | null>(null);
const showNamespaceShareDialog = ref(false);
const openNamespaceShare = (node: NamespaceTree) => {
  shareNamespace.value = node;
  showNamespaceShareDialog.value = true;
};

// Only the rail section the active tab belongs to (Data / Operate / Extensions) is
// shown; group captions are noise when the section is a single group.
const tabs = computed(() => {
  const section = catalogSectionOfTab(catalogStore.activeTab) ?? "catalog";
  const shown = catalogTabsInSection(section);
  const captioned = new Set(shown.map((t) => t.group)).size > 1;
  return shown.map((tab, i) => ({
    key: tab.key as CatalogTab,
    label: tab.label,
    icon: tab.icon,
    groupStart: i > 0 && tab.group !== shown[i - 1].group,
    groupLabel:
      captioned && (i === 0 || tab.group !== shown[i - 1].group)
        ? CATALOG_TAB_GROUP_LABELS[tab.group]
        : null,
    badge:
      tab.key === "favorites"
        ? (catalogStore.stats?.total_favorites ?? null)
        : tab.key === "schedules"
          ? schedulesBadge(catalogStore.stats !== null, catalogStore.schedules)
          : null,
    // Holds the badge's width until the count lands, so neighbouring tabs don't shift.
    badgePending:
      (tab.key === "favorites" || tab.key === "schedules") &&
      catalogStore.stats === null &&
      !catalogStore.overviewFailed,
  }));
});

// Tabs chunked per group so a section can be captioned and hover-expanded as one unit.
const tabGroups = computed(() => {
  const groups: { key: string; label: string | null; tabs: typeof tabs.value }[] = [];
  for (const tab of tabs.value) {
    if (tab.groupStart || groups.length === 0) {
      groups.push({ key: tab.key, label: tab.groupLabel, tabs: [] });
    }
    groups[groups.length - 1].tabs.push(tab);
  }
  return groups;
});

// Custom / community nodes are extension pages: no catalog tree, refresh or info controls.
const isExtensionsSection = computed(
  () => catalogSectionOfTab(catalogStore.activeTab) === "extend",
);

// "community" is a catalogTabs entry not (yet) in the CatalogTab union; guard via
// a string compare so the panel renders without widening the shared type here.
const isCommunityTab = computed(() => (catalogStore.activeTab as string) === "community");

// Pages nested under the catalog (dashboards) pin the tab they belong to via route meta
// and render in the nested <router-view> in place of the detail panels.
const nestedPageTab = computed(() => route.meta.catalogTab as CatalogTab | undefined);

// Search and filter state
const searchQuery = ref("");
const showUnavailable = ref(false);

const treeSearchFilter = computed(() => ({
  query: normalizeQuery(searchQuery.value),
  showUnavailable: showUnavailable.value,
}));
const { resetSearchOverrides } = useCatalogTreeExpansion();
watch(() => treeSearchFilter.value.query, resetSearchOverrides);

const searchMatchCount = computed(() =>
  treeSearchFilter.value.query ? countMatches(catalogStore.tree, treeSearchFilter.value) : 0,
);
// The catalogs the tree shows, under the place each lives in; headings only where more than one place shows.
const treeGroups = computed(() =>
  byPlace(shownNamespaces(catalogStore.tree, treeSearchFilter.value)),
);
const hubPresence = computed(() => hubPresenceOf(catalogStore.tree));
const hasHubRows = computed(() => hubPresence.value !== "none");
const showsNew = computed(() => offersNew(hubPresence.value, catalogStore.selectedNamespace));
// Why the tree is empty though catalogs were listed: none offered here, or all out of this Flowfile's reach.
const treeEmptyNote = computed(() => {
  if (treeGroups.value.length > 0 || catalogStore.tree.length === 0) return null;
  if (!catalogStore.tree.some(isOffered)) {
    return "This server works in its hub's catalogs, and the hub lists none for you now.";
  }
  return 'The catalogs listed are out of this Flowfile\'s reach. Tick "Show unavailable" to see them.';
});

// Only nudge toward "Show unavailable" when it would actually reveal something.
const hiddenUnavailableMatches = computed(() => {
  if (!treeSearchFilter.value.query || showUnavailable.value || searchMatchCount.value > 0) {
    return 0;
  }
  return countMatches(catalogStore.tree, { ...treeSearchFilter.value, showUnavailable: true });
});

// Client-side filter for the Favorites tab (fully-loaded list).
const favoritesSearch = ref("");
const filteredFavorites = computed(() => {
  const q = favoritesSearch.value.trim().toLowerCase();
  if (!q) return catalogStore.favorites;
  return catalogStore.favorites.filter((f) => (f.name ?? "").toLowerCase().includes(q));
});

// Modal state

// Tree panel collapse is a per-browser convenience, so it lives in localStorage.
const TREE_COLLAPSED_KEY = "flowfile-catalog-tree-collapsed";
const savedTreeCollapsed = ref(false);
try {
  savedTreeCollapsed.value = localStorage.getItem(TREE_COLLAPSED_KEY) === "true";
} catch {
  // storage unavailable — start expanded
}
// Nested pages (dashboards) want the width: their tree starts collapsed, and the
// toggle there is session-local so it never leaks into the saved preference.
const pageTreeCollapsed = ref(true);
const treeCollapsed = computed(() =>
  nestedPageTab.value ? pageTreeCollapsed.value : savedTreeCollapsed.value,
);
function setTreeCollapsed(value: boolean) {
  if (nestedPageTab.value) {
    pageTreeCollapsed.value = value;
    return;
  }
  savedTreeCollapsed.value = value;
  try {
    localStorage.setItem(TREE_COLLAPSED_KEY, String(value));
  } catch {
    // storage unavailable — the toggle still works for this session
  }
}
// Tab-bar compact mode: same per-browser convenience as the tree collapse.
const TABS_COMPACT_KEY = "flowfile-catalog-tabs-compact";
const tabsCompact = ref(false);
try {
  tabsCompact.value = localStorage.getItem(TABS_COMPACT_KEY) === "true";
} catch {
  // storage unavailable — start expanded
}
function setTabsCompact(value: boolean) {
  tabsCompact.value = value;
  try {
    localStorage.setItem(TABS_COMPACT_KEY, String(value));
  } catch {
    // storage unavailable — the toggle still works for this session
  }
}
const showCreateNamespace = ref(false);
const showExternalCatalog = ref(false);
// On a server the server calls the address and holds the sign-in, so only an administrator adds one.
const mayAddExternal = computed(() => !isMultiUser.value || authStore.isAdmin);

/** The table of a catalog kept elsewhere the URL names: `externalCatalog`, `schema` and `table`. */
const externalSelection = computed(() => {
  const q = route.query;
  if (!q.externalCatalog || !q.schema || !q.table) return null;
  return {
    catalogId: Number(q.externalCatalog),
    schemaId: Number(q.schema),
    name: String(q.table),
  };
});

function selectExternalTable(target: { catalogId: number; schemaId: number; name: string }) {
  router.push({
    name: "catalog",
    query: {
      tab: "catalog",
      externalCatalog: String(target.catalogId),
      schema: String(target.schemaId),
      table: target.name,
    },
  });
}

async function handleSyncExternal(target: { id: number; force: boolean }) {
  const result = await catalogStore.syncExternalCatalog(target.id, target.force);
  if (target.force && result?.error) ElMessage.error(result.error);
  else if (target.force && result) {
    const changed = [...result.added, ...result.back].length + result.gone.length;
    ElMessage.success(changed ? "The catalog's schemas were brought in line" : "Nothing changed");
  }
  if (target.force) {
    for (const key of Object.keys(catalogStore.externalTables)) {
      if (key.startsWith(`${target.id}:`)) {
        const schemaId = Number(key.split(":")[1]);
        void catalogStore.loadExternalTables(target.id, schemaId, true);
      }
    }
  }
}
const createSchemaParentId = ref<number | null>(null);
const showRegisterFlow = ref(false);
const registerFlowNamespaceId = ref<number | null>(null);
const showRegisterTable = ref(false);
const registerTableNamespaceId = ref<number | null>(null);
const showCreateSchedule = ref(false);
const preselectedFlowId = ref<number | null>(null);

// Saved-viz viewer modal (opened from the catalog tree's Visualizations section).
const vizViewerOpen = ref(false);
const activeVizId = ref<number | null>(null);
const vizViewerAppearance = useGraphicWalkerAppearance();
const vizViewerRef = ref<InstanceType<typeof VisualizationViewer> | null>(null);

// Flush while GW is still mounted; a failed flush gets a lose-changes confirm.
const onVizViewerBeforeClose = async (done: () => void) => {
  const clean = (await vizViewerRef.value?.flushAutosave()) ?? true;
  if (clean) {
    done();
    return;
  }
  try {
    await ElMessageBox.confirm(
      "Some chart changes couldn't be saved. Close anyway and lose them?",
      "Unsaved changes",
      { confirmButtonText: "Close", cancelButtonText: "Keep editing", type: "warning" },
    );
    done();
  } catch {
    // stay open
  }
};

const vizEditorRef = ref<InstanceType<typeof VisualizationEditor> | null>(null);

const onVizEditorBeforeClose = async (done: () => void) => {
  const editor = vizEditorRef.value;
  if (!editor?.isDirty) {
    done();
    return;
  }
  await editor.flushDraft();
  try {
    await ElMessageBox.confirm(
      "Close the chart builder? Your work is kept as a draft on this device.",
      "Close chart builder",
      { confirmButtonText: "Close", cancelButtonText: "Keep editing", type: "warning" },
    );
    done();
  } catch {
    // stay open
  }
};

// New-visualization editor (opened from a table's right-click menu)
const vizEditorOpen = ref(false);
const vizEditorSource = ref<VizSourceDescriptor | null>(null);

// Right-click context menu for catalog tables
const tableMenu = ref<{ table: CatalogTable; x: number; y: number } | null>(null);
const SINGLE_TABLE_MENU: ContextMenuOption[] = [
  { label: "View table", action: "view" },
  { label: "Use in flow", action: "read" },
  { label: "Insert into notebook", action: "notebook" },
  { label: "Query in SQL", action: "sql" },
  { label: "Create chart", action: "visuals" },
  { label: "Copy reference", action: "copy" },
];

// Cmd/Ctrl- and Shift-click pick several tables in the tree; a right-click on one acts on them all.
const tablePicks = useTablePicks();
const pickedTableIds = computed(() => tablePicks.state.value.picked);
const pickedCountLabel = computed(() =>
  pickedTableIds.value.length === 1
    ? "1 table selected"
    : `${pickedTableIds.value.length} tables selected`,
);
const tablesInTree = computed(() => {
  const byId = new Map<number, CatalogTable>();
  const visit = (node: NamespaceTree) => {
    for (const table of node.tables ?? []) byId.set(table.id, table);
    node.children.forEach(visit);
  };
  catalogStore.tree.forEach(visit);
  return byId;
});
watch(tablesInTree, (tables) => tablePicks.keepOnly(new Set(tables.keys())));
// Opening a table any way (tree, lineage, menu, link) ends a multi-selection.
watch(
  () => catalogStore.selectedTableId,
  () => tablePicks.clear(),
);

const aiSettings = useAiSettingsStore();
const aiDashboardStore = useAiDashboardStore();
// The AI dashboard builder reads this machine's tables only, at most MAX_AI_SOURCES of them.
const aiSourceIds = (ids: number[]) =>
  ids.filter((id) => {
    const table = tablesInTree.value.get(id);
    return table !== undefined && !isHubRow(table);
  });
const dashboardAi = computed(() => {
  const picked = pickedTableIds.value.length;
  const count = aiSourceIds(pickedTableIds.value).length;
  const leftOut = picked - count;
  const shown = !aiSettings.aiDisabled && aiDashboardStore.available;
  const title =
    count === 0
      ? "A hub's tables cannot be read by the AI dashboard builder"
      : count > MAX_AI_SOURCES
        ? `The AI dashboard builder reads up to ${MAX_AI_SOURCES} tables at once`
        : leftOut > 0
          ? `Builds from the ${count} of these tables on this machine; a hub's tables are left out`
          : "Open a new dashboard and build it with AI from these tables";
  return { shown, disabled: count === 0 || count > MAX_AI_SOURCES, count, leftOut, title };
});

const tableMenuOptions = computed<ContextMenuOption[]>(() => {
  const table = tableMenu.value?.table;
  if (!table) return [];
  if (pickedTableIds.value.length > 1 && tablePicks.isPicked(table.id)) {
    const { shown, disabled, count, leftOut } = dashboardAi.value;
    const picked = pickedTableIds.value.length;
    const used = leftOut > 0 ? `${count} of ${picked} tables` : `${count} tables`;
    const options: ContextMenuOption[] = [];
    if (shown) {
      options.push({
        label:
          count > MAX_AI_SOURCES
            ? `Build dashboard with AI (up to ${MAX_AI_SOURCES} tables)`
            : `Build dashboard with AI (${used})`,
        action: "dashboard-ai",
        disabled,
      });
    }
    options.push({ label: "Copy references", action: "copy-all" });
    options.push({ label: "Clear selection", action: "clear-picks" });
    return options;
  }
  if (!dashboardAi.value.shown || isHubRow(table)) return SINGLE_TABLE_MENU;
  return [...SINGLE_TABLE_MENU, { label: "Build dashboard with AI", action: "dashboard-ai" }];
});

function buildDashboardFrom(ids: number[]) {
  const tables = aiSourceIds(ids);
  if (!tables.length || tables.length > MAX_AI_SOURCES) return;
  tablePicks.clear();
  router.push({ name: "dashboard-new", query: { ai: "1", tables: tableIdsQuery(tables) } });
}

// Right-click context menu for catalog models (artifacts)
const artifactMenu = ref<{ artifact: GlobalArtifact; x: number; y: number } | null>(null);
const artifactMenuOptions = computed<ContextMenuOption[]>(() => [
  { label: "View model", action: "view" },
  {
    label: "Read in flow",
    action: "read",
    disabled: artifactMenu.value?.artifact.blob_exists === false,
  },
  { label: "Delete model", action: "delete", danger: true },
]);

// Right-click context menu for catalog flows.
const flowMenu = ref<{ flow: FlowRegistration; x: number; y: number } | null>(null);
const flowMenuOptions = computed<ContextMenuOption[]>(() => [
  { label: "Open flow in editor", action: "open", disabled: !flowMenu.value?.flow.file_exists },
  { label: "Flow overview", action: "view" },
  { label: "Run history", action: "runs" },
]);
// One-shot signal: scroll the flow detail panel to its Run History section.
const flowDetailFocusRuns = ref(false);

const showCreateVirtualTable = ref(false);

const defaultNamespaceId = computed(() => catalogStore.defaultNamespaceId);

// Polling
let pollInterval: ReturnType<typeof setInterval> | null = null;
let routeAwaitsOverview = false;
let unmounted = false;
const refreshing = ref(false);

async function pollActiveRuns() {
  const hadActiveRuns = catalogStore.activeRuns.length > 0;
  await Promise.all([catalogStore.loadActiveRuns(), catalogStore.loadSchedulerStatus()]);
  const hasActiveRuns = catalogStore.activeRuns.length > 0;

  // When runs finish, refresh related data
  if (hadActiveRuns && !hasActiveRuns) {
    // A finished run may have written tables, so the tree and table list refresh too (in place).
    const loads: Promise<void>[] = [
      catalogStore.refreshRuns(),
      catalogStore.loadSchedules(),
      catalogStore.loadStats(),
      catalogStore.loadTree(),
      catalogStore.loadAllTables(),
    ];
    if (catalogStore.selectedScheduleId !== null) {
      loads.push(catalogStore.loadScheduleRuns(catalogStore.selectedScheduleId));
      loads.push(catalogStore.loadScheduleDetail(catalogStore.selectedScheduleId));
    }
    await Promise.all(loads);
  }
}

async function refreshAll() {
  refreshing.value = true;
  try {
    if (!catalogStore.overviewLoaded) {
      await catalogStore.initialize(true);
      return;
    }
    await Promise.all([
      catalogStore.loadActiveRuns(),
      catalogStore.refreshRuns(),
      catalogStore.loadSchedules(),
      catalogStore.loadStats(),
      catalogStore.loadTree(),
      catalogStore.loadAllFlows(),
      catalogStore.loadAllTables(),
      catalogStore.loadSchedulerStatus(),
    ]);
  } finally {
    refreshing.value = false;
  }
}

async function handleRestoreVersion(version: number) {
  const table = catalogStore.selectedTable;
  if (!table) return;
  try {
    const result = await catalogStore.restoreTableVersion(table.id, version);
    ElMessage.success(
      result.new_version !== null
        ? `Restored version ${version} as version ${result.new_version}`
        : `Restored version ${version}`,
    );
  } catch (e: any) {
    if (e?.response?.status === 409) {
      ElMessage.error("The table changed since you loaded it. Refresh and try again.");
      return;
    }
    const detail = e?.response?.data?.detail;
    ElMessage.error(
      (typeof detail === "string" ? detail : detail?.message) ?? "Could not restore the version",
    );
  }
}

// --- Sample data ---

const sampleDataStore = useSampleDataStore();

// `?samples=1` (the home page's Sample data tile) opens the gallery once, then leaves the URL.
watch(
  () => route.query.samples,
  (samples) => {
    if (!samples) return;
    sampleDataStore.open();
    const rest = { ...route.query };
    delete rest.samples;
    router.replace({ name: "catalog", query: rest });
  },
  { immediate: true },
);

// --- Route-based navigation ---

// Another tab reopens where it was left; the tab already shown goes back to its root.
function handleTabClick(tab: CatalogTab) {
  const query = catalogTabLocation(tab, catalogStore.activeTab, lastCatalogQueryByTab.value);
  router.push({ name: "catalog", query });
}

function selectFlow(flowId: number) {
  // Flow detail only renders on the catalog tab, so switch to it (the tree is
  // visible on every tab).
  router.push({
    name: "catalog",
    query: { tab: "catalog", flowId: String(flowId) },
  });
}

function selectTable(tableId: number) {
  router.push({
    name: "catalog",
    query: { tab: "catalog", tableId: String(tableId) },
  });
}

function selectNamespace(namespaceId: number) {
  router.push({
    name: "catalog",
    query: { tab: "catalog", namespaceId: String(namespaceId) },
  });
}

/** A catalog (level 0) of this machine's tree: its semantic model lives on the catalog's page. */
const isCatalogId = (namespaceId: number) =>
  catalogStore.tree.some((c) => c.id === namespaceId && c.level === 0);

function selectSemanticModel(namespaceId: number, tableId: number | null = null) {
  if (isCatalogId(namespaceId)) {
    selectNamespace(namespaceId);
    return;
  }
  semanticModelStore.focusTableId = tableId;
  router.push({
    name: "catalog",
    query: { tab: "catalog", semanticNamespaceId: String(namespaceId) },
  });
}

function openVisualization(vizId: number) {
  activeVizId.value = vizId;
  vizViewerOpen.value = true;
}

function openNotebook(notebookId: number) {
  void notebookStore.openNotebook(notebookId);
  if (catalogStore.activeTab !== "notebook") {
    router.push({ name: "catalog", query: { tab: "notebook" } });
  }
}

async function handleDeleteNotebook(nb: NotebookSummary) {
  try {
    await ElMessageBox.confirm(
      `Delete notebook "${nb.name}"? This cannot be undone.`,
      "Delete notebook",
      { confirmButtonText: "Delete", cancelButtonText: "Cancel", type: "warning" },
    );
  } catch {
    return; // User cancelled
  }
  try {
    await notebookStore.deleteNotebook(nb.id);
    await Promise.all([catalogStore.loadTree(), catalogStore.loadStats()]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? e?.message ?? "Failed to delete notebook");
  }
}

function closeVizViewer() {
  vizViewerOpen.value = false;
  activeVizId.value = null;
  // Keep the namespace tree in sync if the user renamed/deleted from the viewer.
  catalogStore.loadTree().catch((err) => console.warn("[catalog] tree refresh failed", err));
}

function onTableContextMenu(payload: { table: CatalogTable; x: number; y: number }) {
  tableMenu.value = payload;
}

function onTableMenuSelect(action: string) {
  const table = tableMenu.value?.table;
  if (!table) return;
  if (action === "dashboard-ai") {
    buildDashboardFrom(tablePicks.isPicked(table.id) ? pickedTableIds.value : [table.id]);
    return;
  }
  if (action === "copy-all") {
    copyTableReferences(pickedTableIds.value);
    return;
  }
  if (action === "clear-picks") {
    tablePicks.clear();
    return;
  }
  if (action === "view") selectTable(table.id);
  else if (action === "read") createReadInFlow(table);
  else if (action === "notebook") openReadInNotebook(table);
  else if (action === "sql") handleQueryTable(tableReference(table));
  else if (action === "visuals") openCreateViz(table);
  else if (action === "copy") copyTableReference(table);
}

function tableReference(table: CatalogTable): string {
  return table.qualified_name ?? table.full_table_name ?? table.name;
}

function openReadInNotebook(table: CatalogTable) {
  // The panel hydrates on mount, but the cell must exist before we navigate.
  notebookStore.ensureHydrated();
  notebookStore.insertReadCell(tableReference(table), isHubRow(table));
  catalogStore.clearTableSelection();
  router.push({ name: "catalog", query: { tab: "notebook" } });
}

async function copyTableReference(table: CatalogTable) {
  const ref = buildTableRef(tableReference(table));
  const ok = await copyToClipboard(ref);
  if (ok) ElMessage.success(`Copied ${ref}`);
  else ElMessage.error("Failed to copy reference");
}

async function copyTableReferences(ids: number[]) {
  const refs = ids
    .map((id) => tablesInTree.value.get(id))
    .filter((t): t is CatalogTable => t !== undefined)
    .map((t) => buildTableRef(tableReference(t)));
  const ok = await copyToClipboard(refs.join("\n"));
  if (ok) ElMessage.success(`Copied ${refs.length} references`);
  else ElMessage.error("Failed to copy references");
}

function onArtifactContextMenu(payload: { artifact: GlobalArtifact; x: number; y: number }) {
  artifactMenu.value = payload;
}

function onArtifactMenuSelect(action: string) {
  const artifact = artifactMenu.value?.artifact;
  if (!artifact) return;
  if (action === "view") selectArtifact(artifact.id);
  else if (action === "read") createReadInFlowFromArtifact(artifact);
  else if (action === "delete") handleDeleteArtifact(artifact);
}

function onFlowContextMenu(payload: { flow: FlowRegistration; x: number; y: number }) {
  flowMenu.value = payload;
}

function onFlowMenuSelect(action: string) {
  const flow = flowMenu.value?.flow;
  if (!flow) return;
  if (action === "view") selectFlow(flow.id);
  else if (action === "open") {
    if (isHubRow(flow)) openHubFlowInDesigner(flow);
    else openFlowInDesigner(flow);
  } else if (action === "runs") {
    flowDetailFocusRuns.value = true;
    selectFlow(flow.id);
  }
}

const NEW_FLOW_NODE_POSITION = { x: 200, y: 200 };

// Spin up a fresh flow whose only node is a catalog reader pre-configured for the
// given table, then open it in the designer. Mirrors the setting_input the
// CatalogReader node persists for a configured table (is_setup: true).
// A hub table is named by the hub's own ids, as the reader's picker writes it.
function readerTarget(table: CatalogTable) {
  if (isHubRow(table)) return tableChoice(table);
  return {
    catalog_table_id: table.id,
    catalog_table_name: table.name,
    catalog_full_table_name: null,
    catalog_namespace_id: table.namespace_id,
  };
}

async function createReadInFlow(table: CatalogTable) {
  try {
    const flowId = await FlowApi.createFlow(null, null, null, false);
    await FlowApi.applyOperations(
      flowId,
      "Add catalog_reader node",
      addConfiguredNodeOperations(flowId, 1, "catalog_reader", NEW_FLOW_NODE_POSITION, {
        ...readerTarget(table),
        delta_version: null,
        sql_query: null,
        cache_results: false,
        is_setup: true,
        description: "",
      }),
    );
    flowStore.setFlowId(flowId);
    router.push({ name: "designer" });
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to create read flow");
  }
}

// Spin up a fresh flow whose only node is a Python Script that loads the given
// model from the catalog, then open it in the designer. Mirrors createReadInFlow
// (tables) but targets the kernel-backed python_script node where flowfile_ctx lives.
async function createReadInFlowFromArtifact(artifact: GlobalArtifact) {
  try {
    const flowId = await FlowApi.createFlow(null, null, null, false);
    const id = artifact.namespace_id;
    let nsArg = "";
    if (id !== null && id !== undefined) {
      const nsName = catalogStore.getNamespaceName(id);
      nsArg = nsName ? `, namespace=${JSON.stringify(nsName)}` : `, namespace_id=${id}`;
    }
    // Omit version so the flow always reads the latest model (picks up retrains).
    const code = `obj = flowfile_ctx.get_global("${artifact.name}"${nsArg})\nobj`;
    await FlowApi.applyOperations(
      flowId,
      "Add python_script node",
      addConfiguredNodeOperations(flowId, 1, "python_script", NEW_FLOW_NODE_POSITION, {
        cache_results: false,
        is_setup: true,
        description: "",
        depending_on_ids: [],
        output_names: ["main"],
        python_script_input: { code, kernel_id: null },
      }),
    );
    flowStore.setFlowId(flowId);
    router.push({ name: "designer" });
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to create read flow");
  }
}

// The editor asks where to save a chart of a hub table; in a hub schema it keeps the table's hub id.
function openCreateViz(table: CatalogTable) {
  vizEditorSource.value = chartSource(table);
  vizEditorOpen.value = true;
}

function onVizCreated() {
  vizEditorOpen.value = false;
  vizEditorSource.value = null;
  catalogStore.loadTree().catch((err) => console.warn("[catalog] tree refresh failed", err));
}

function selectArtifact(artifactId: number) {
  router.push({
    name: "catalog",
    query: { tab: "catalog", artifactId: String(artifactId) },
  });
}

function handleViewRun(runId: number) {
  const q: Record<string, string> = { tab: catalogStore.activeTab };
  if (catalogStore.selectedScheduleId !== null) {
    q.scheduleId = String(catalogStore.selectedScheduleId);
  } else if (catalogStore.selectedFlowId !== null) {
    q.flowId = String(catalogStore.selectedFlowId);
  }
  q.runId = String(runId);
  router.push({ name: "catalog", query: q });
}

// Set by the route watcher below, so it is false only on the entry navigation.
const navigatedWithinCatalog = ref(false);

function handleCloseDetail() {
  // The sidebar can restore straight onto a detail panel, where the previous history entry
  // belongs to another page — clear the selection rather than leaving the catalog.
  if (navigatedWithinCatalog.value) router.back();
  else router.push({ name: "catalog", query: { tab: catalogStore.activeTab } });
}

// Namespace-qualified reference so same-named models in other schemas can't bleed
// into this artifact's version list.
function selectedArtifactRef(a: GlobalArtifact): string {
  const path = a.namespace_id === null ? [] : findNamespacePath(catalogStore.tree, a.namespace_id);
  return artifactRef(a.name, path);
}

watch(
  () => {
    const a = catalogStore.selectedArtifact;
    return a ? `${a.namespace_id ?? ""}::${a.name}` : null;
  },
  () => {
    const a = catalogStore.selectedArtifact;
    if (!a) {
      catalogStore.clearArtifactVersions();
      return;
    }
    catalogStore.loadArtifactVersions(selectedArtifactRef(a), a.namespace_id, 1);
  },
  { immediate: true },
);

/**
 * Post-mutation refresh: reload the version page (stepping back when the current
 * page emptied out) and re-resolve the artifact itself, since promote mints a new
 * latest row and the panel's stat cards must stay truthful.
 */
async function refreshArtifactVersions(page?: number) {
  await catalogStore.reloadArtifactVersions(page);
  const settled = pageAfterDelete(
    catalogStore.artifactVersionsPage,
    catalogStore.artifactVersionsTotal,
  );
  if (settled !== catalogStore.artifactVersionsPage) {
    await catalogStore.reloadArtifactVersions(settled);
  }
  const previousId = catalogStore.selectedArtifactId;
  await catalogStore.refreshSelectedArtifact();
  const nextId = catalogStore.selectedArtifactId;
  if (nextId !== null && nextId !== previousId) {
    router.replace({ name: "catalog", query: { tab: "catalog", artifactId: String(nextId) } });
  }
  catalogStore.loadStats();
}

async function handleDeleteArtifactVersion(version: ArtifactVersionInfo) {
  const name = catalogStore.selectedArtifact?.name ?? "";
  try {
    await ElMessageBox.confirm(
      `Delete version v${version.version} of "${name}"? Its data file is removed permanently.`,
      "Delete version",
      { confirmButtonText: "Delete", cancelButtonText: "Cancel", type: "warning" },
    );
  } catch {
    return; // User cancelled
  }
  try {
    await catalogStore.deleteArtifactVersion(version.id);
    await refreshArtifactVersions();
  } catch (e: any) {
    ElMessage.error(apiErrorMessage(e, "Failed to delete version"));
  }
}

async function handlePromoteArtifactVersion(version: ArtifactVersionInfo) {
  const name = catalogStore.selectedArtifact?.name ?? "";
  try {
    await ElMessageBox.confirm(
      `Restore v${version.version} of "${name}"? It is copied forward as a new version, ` +
        "so nothing is deleted and you can always come back.",
      "Restore version",
      { confirmButtonText: "Restore", cancelButtonText: "Cancel", type: "warning" },
    );
  } catch {
    return; // User cancelled
  }
  try {
    const promoted = await catalogStore.promoteArtifactVersion(version.id);
    ElMessage.success(`Restored v${version.version} as v${promoted.version}`);
    await refreshArtifactVersions(1);
  } catch (e: any) {
    ElMessage.error(apiErrorMessage(e, "Failed to restore version"));
  }
}

function openCreateSchema(parentId: number) {
  createSchemaParentId.value = parentId;
  showCreateNamespace.value = true;
}

function openRegisterFlow(namespaceId: number) {
  registerFlowNamespaceId.value = namespaceId;
  showRegisterFlow.value = true;
}

function openRegisterTable(namespaceId: number) {
  registerTableNamespaceId.value = namespaceId;
  showRegisterTable.value = true;
}

/** Open register table modal from the sidebar header (no pre-selected namespace). */
function openRegisterTableGlobal() {
  registerTableNamespaceId.value =
    defaultNamespaceId.value ?? writableSchemaNamespaces.value[0]?.id ?? null;
  showRegisterTable.value = true;
}

function openRegisterFlowGlobal() {
  registerFlowNamespaceId.value = defaultNamespaceId.value ?? null;
  showRegisterFlow.value = true;
}

function quoteSqlName(name: string): string {
  return /^[a-zA-Z_]\w*$/.test(name) ? name : `"${name}"`;
}

// Quote each dotted segment of a (fully-qualified) reference so catalog.schema.table
// resolves collision-free. Splitting on '.' is safe — names can't contain a dot.
function buildTableRef(reference: string): string {
  return reference.split(".").map(quoteSqlName).join(".");
}

function handleQueryTable(reference: string) {
  sqlEditorStore.openQuery(`SELECT * FROM ${buildTableRef(reference)}`, reference.split(".").pop());
  // Clear selected table so the SQL editor panel shows
  catalogStore.clearTableSelection();
  router.push({ name: "catalog", query: { tab: "sql" } });
}

function handleEditTableSql({ table, link }: { table: CatalogTable; link: boolean }) {
  sqlEditorStore.openVirtualTable(table, { link });
  catalogStore.clearTableSelection();
  router.push({ name: "catalog", query: { tab: "sql" } });
}

// Confirm dialog with an "also delete from disk" checkbox (default on). Returns
// the checkbox state on confirm, or null when the user cancels.
async function confirmDeleteWithFile(opts: {
  title: string;
  question: string;
  fileLabel?: string;
}): Promise<{ deleteFile: boolean } | null> {
  // No file to offer (a remote row): its catalog removes the entry, never a file.
  const deleteFile = ref(opts.fileLabel !== undefined);
  const checkbox = () =>
    h(
      ElCheckbox,
      {
        modelValue: deleteFile.value,
        "onUpdate:modelValue": (v: boolean | string | number) => (deleteFile.value = Boolean(v)),
      },
      () => opts.fileLabel,
    );
  try {
    await ElMessageBox.confirm(
      () =>
        h("div", [
          h("p", { style: "margin: 0 0 12px" }, opts.question),
          opts.fileLabel === undefined ? null : checkbox(),
        ]),
      opts.title,
      { confirmButtonText: "Delete", cancelButtonText: "Cancel", type: "warning" },
    );
  } catch {
    return null; // User cancelled
  }
  return { deleteFile: deleteFile.value };
}

async function handleDeleteTable(tableId: number) {
  const result = await confirmDeleteWithFile({
    title: "Delete Table",
    question: "Delete this table from the catalog?",
    fileLabel: tableId < 0 ? undefined : "Also delete the table data from disk",
  });
  if (!result) return;
  try {
    await CatalogApi.deleteTable(tableId, result.deleteFile);
    forgetCatalogSelection("tableId", tableId);
    catalogStore.clearTableSelection();
    await Promise.all([
      catalogStore.loadTree(),
      catalogStore.loadAllTables(),
      catalogStore.loadStats(),
    ]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to delete table");
  }
}

// Delete a model (all versions). Backend hard-deletes the blobs; mirrors the
// table delete flow (confirm -> API -> clear selection -> refresh).
async function handleDeleteArtifact(artifact: GlobalArtifact) {
  try {
    await ElMessageBox.confirm(
      `Are you sure you want to delete the model "${artifact.name}"? All versions and their data will be removed.`,
      "Delete Model",
      {
        confirmButtonText: "Delete",
        cancelButtonText: "Cancel",
        type: "warning",
      },
    );
  } catch {
    return; // User cancelled
  }
  try {
    await CatalogApi.deleteArtifact(artifact.name, artifact.namespace_id);
    forgetCatalogSelection("artifactId", artifact.id);
    catalogStore.clearArtifactSelection();
    await Promise.all([catalogStore.loadTree(), catalogStore.loadStats()]);
  } catch (e: any) {
    ElMessage.error(apiErrorMessage(e, "Failed to delete model"));
  }
}

async function handleDeleteFlow(flowId: number) {
  const result = await confirmDeleteWithFile({
    title: "Delete Flow",
    question: "Delete this flow from the catalog? Run history will also be removed.",
    fileLabel: flowId < 0 ? undefined : "Also delete the flow file from disk",
  });
  if (!result) return;
  try {
    await CatalogApi.deleteFlow(flowId, result.deleteFile);
    forgetCatalogSelection("flowId", flowId);
    projectStore.onSourceChanged();
    catalogStore.selectedFlowId = null;
    await Promise.all([
      catalogStore.loadTree(),
      catalogStore.loadAllFlows(),
      catalogStore.loadFavorites(),
      catalogStore.loadFollowing(),
      catalogStore.loadStats(),
    ]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to delete flow");
  }
}

async function handleDeleteSchema(schema: NamespaceTree) {
  try {
    await ElMessageBox.confirm(`Delete the empty schema "${schema.name}"?`, "Delete schema", {
      confirmButtonText: "Delete",
      cancelButtonText: "Cancel",
      type: "warning",
    });
  } catch {
    return;
  }
  try {
    await CatalogApi.deleteNamespace(schema.id);
    ElMessage.success(`Deleted schema ${schema.name}`);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Could not delete the schema");
  }
  await Promise.all([catalogStore.loadTree(), catalogStore.loadStats()]);
  // The open catalog panel reads its schemas from the selected node, which the reload replaced
  if (catalogStore.selectedNamespaceId !== null) {
    catalogStore.selectedNamespace = catalogStore.findNamespaceInTree(
      catalogStore.selectedNamespaceId,
    );
  }
}

const cleanupInProgress = ref(false);

async function handleCleanupNamespace(node: NamespaceTree) {
  if (cleanupInProgress.value) return;
  try {
    await ElMessageBox.confirm(
      `Delete all ${node.flows.length} flow registrations in "${node.name}" and their scratch files? ` +
        "Flows with published artifacts are kept. Deleted files cannot be recovered, and a draft " +
        "that is still open re-registers here if you run it again.",
      "Clean up flows",
      { confirmButtonText: "Delete all", cancelButtonText: "Cancel", type: "warning" },
    );
  } catch {
    return;
  }
  cleanupInProgress.value = true;
  // Full-screen lock: the sweep deletes row-by-row and can take seconds on a big
  // backlog; leaving the tree clickable invites a second, racing sweep.
  const loading = ElLoading.service({
    lock: true,
    text: `Cleaning up "${node.name}"…`,
  });
  try {
    const result = await CatalogApi.cleanupNamespaceFlows(node.id);
    ElMessage.success(
      result.kept > 0
        ? `Removed ${result.deleted} flows (${result.kept} kept)`
        : `Removed ${result.deleted} flows`,
    );
    for (const flow of node.flows) forgetCatalogSelection("flowId", flow.id);
    projectStore.onSourceChanged();
    catalogStore.selectedFlowId = null;
    await Promise.all([
      catalogStore.loadTree(),
      catalogStore.loadAllFlows(),
      catalogStore.loadFavorites(),
      catalogStore.loadFollowing(),
      catalogStore.loadStats(),
    ]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Cleanup failed");
  } finally {
    loading.close();
    cleanupInProgress.value = false;
  }
}

async function handleRenameFlow(flowId: number, newName: string) {
  try {
    const updated = await CatalogApi.updateFlow(flowId, { name: newName });
    // Recents are keyed by path and the rename doesn't move the file.
    if (updated?.flow_path) renameRecentFlow(updated.flow_path, updated.name);
    void reconcileWithCatalog();
    await Promise.all([
      catalogStore.loadTree(),
      catalogStore.loadAllFlows(),
      catalogStore.loadFavorites(),
      catalogStore.loadFollowing(),
    ]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to rename flow");
  }
}

/** Move a flow to another schema: its registration changes schema, its file, id and history stay. */
async function handleMoveFlow(flowId: number, namespaceId: number) {
  try {
    await CatalogApi.updateFlow(flowId, { namespace_id: namespaceId });
    void reconcileWithCatalog();
    await Promise.all([
      catalogStore.loadTree(),
      catalogStore.loadAllFlows(),
      catalogStore.loadFavorites(),
      catalogStore.loadFollowing(),
    ]);
  } catch (e: any) {
    ElMessage.error(catalogSaveErrorMessage(e, "Failed to move flow"));
  }
}

let openingSnapshot = false;

async function openRunSnapshot(runId: number) {
  if (openingSnapshot) return;
  openingSnapshot = true;
  const loading = ElLoading.service({ text: "Opening flow version…" });
  try {
    const flowId = await CatalogApi.openRunSnapshot(runId);
    flowStore.setFlowId(flowId);
    const failure = await router.push({ name: "designer" });
    if (failure) ElMessage.error("Could not open the designer");
  } catch (e: any) {
    console.error("Failed to open run snapshot:", e);
    ElMessage.error(e?.response?.data?.detail ?? "Failed to open flow snapshot");
  } finally {
    loading.close();
    openingSnapshot = false;
  }
}

async function openFlowInDesigner(
  flow: Pick<FlowRegistration, "flow_path" | "name" | "namespace_id" | "id">,
  options: { codePane?: CodeMode } = {},
) {
  // openFlow owns the shared contract: reuse an already-open session by catalog
  // id (falling back to importFlow), set the flow id, record recents, and notify
  // on failure. We only build catalogRef (exactly like reconcileWithCatalog) and
  // navigate to the designer once the open succeeds.
  const nsPath =
    flow.namespace_id != null ? findNamespacePath(catalogStore.tree, flow.namespace_id) : [];
  const flowId = await openFlow(flow.flow_path, {
    name: flow.name,
    catalogRef: nsPath.length ? `${nsPath.join(".")}.${flow.name}` : undefined,
    catalogId: flow.id,
  });
  if (flowId !== null) {
    // Requested before the navigation so the code pane applies it as it mounts.
    if (options.codePane) useEditorStore().openCodePane(options.codePane);
    router.push({ name: "designer" });
  }
}

/** Opens `version` of a hub flow (the newest when none is given) as the person's own copy, as Open Flow does. */
async function openHubFlowInDesigner(flow: FlowRegistration, version?: number | null) {
  const wanted = version ?? flow.latest_version;
  if (!flow.flow_uuid || wanted == null) return;
  try {
    const opened = await openHubFlowVersion(flow.flow_uuid, wanted);
    const flowId = await openFlow(opened.flowPath, { name: flow.name });
    if (flowId === null) return;
    ElMessage.success(opened.message);
    router.push({ name: "designer" });
  } catch (err) {
    if (err instanceof OpenFromHubCancelled) return;
    ElMessage.error(
      err instanceof OpenFromHubRefused ? err.message : detailOf(err, "Couldn't open the flow."),
    );
  }
}

function navigateToFlow(registrationId: number) {
  router.push({
    name: "catalog",
    query: { tab: "catalog", flowId: String(registrationId) },
  });
}

function selectSchedule(scheduleId: number) {
  router.push({
    name: "catalog",
    query: { tab: catalogStore.activeTab, scheduleId: String(scheduleId) },
  });
}

function navigateToScheduleRuns(scheduleId: number) {
  selectSchedule(scheduleId);
}

function handleAddFlowSchedule(flowId: number) {
  preselectedFlowId.value = flowId;
  showCreateSchedule.value = true;
}

/**
 * `notifyChannelId` is the modal's optional "Notify on failure" pick. Wiring the
 * alert up is best-effort: the schedule already exists, so a failure there warns
 * instead of surfacing as a failed creation.
 */
async function handleCreateSchedule(body: FlowScheduleCreate, notifyChannelId?: number | null) {
  try {
    const created = await CatalogApi.createSchedule(body);
    showCreateSchedule.value = false;
    preselectedFlowId.value = null;
    if (notifyChannelId) {
      try {
        await notificationsStore.createRule({
          channel_id: notifyChannelId,
          schedule_id: created.id,
          on_failure: true,
          on_recovery: true,
          on_success: false,
        });
      } catch {
        ElMessage.warning("Schedule created, but the failure alert could not be set up.");
      }
    }
    const loads: Promise<void>[] = [catalogStore.loadSchedules(), catalogStore.loadStats()];
    if (catalogStore.selectedFlowId) {
      loads.push(catalogStore.loadFlowSchedules(catalogStore.selectedFlowId));
    }
    await Promise.all(loads);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to create schedule");
  }
}

async function handleRunNow(scheduleId: number) {
  try {
    await CatalogApi.triggerScheduleNow(scheduleId);
    await Promise.all([
      catalogStore.loadActiveRuns(),
      catalogStore.refreshRuns(),
      catalogStore.loadSchedules(),
    ]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to trigger run");
  }
}

async function handleToggleSchedule(id: number, enabled: boolean) {
  try {
    await CatalogApi.updateSchedule(id, { enabled });
    await catalogStore.loadSchedules();
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to update schedule");
  }
}

async function handleDeleteSchedule(id: number) {
  try {
    await ElMessageBox.confirm(
      "Are you sure you want to delete this schedule?",
      "Delete Schedule",
      {
        confirmButtonText: "Delete",
        cancelButtonText: "Cancel",
        type: "warning",
      },
    );
  } catch {
    return; // User cancelled
  }
  try {
    await CatalogApi.deleteSchedule(id);
    forgetCatalogSelection("scheduleId", id);
    await Promise.all([catalogStore.loadSchedules(), catalogStore.loadStats()]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to delete schedule");
  }
}

async function handleCancelScheduleRun(schedule: FlowSchedule) {
  try {
    const activeRuns = catalogStore.activeRuns.filter((r) => r.schedule_id === schedule.id);
    for (const run of activeRuns) {
      await catalogStore.cancelRun(run.id);
    }
    await Promise.all([
      catalogStore.loadActiveRuns(),
      catalogStore.loadSchedules(),
      catalogStore.refreshRuns(),
      catalogStore.loadStats(),
    ]);
    ElMessage.success("Run cancelled");
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to cancel run");
  }
}

async function handleToggleScheduleFromDetail(id: number, enabled: boolean) {
  try {
    await CatalogApi.updateSchedule(id, { enabled });
    await Promise.all([catalogStore.loadScheduleDetail(id), catalogStore.loadSchedules()]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to update schedule");
  }
}

async function handleDeleteScheduleFromDetail(id: number) {
  try {
    await ElMessageBox.confirm(
      "Are you sure you want to delete this schedule?",
      "Delete Schedule",
      {
        confirmButtonText: "Delete",
        cancelButtonText: "Cancel",
        type: "warning",
      },
    );
  } catch {
    return; // User cancelled
  }
  try {
    await CatalogApi.deleteSchedule(id);
    forgetCatalogSelection("scheduleId", id);
    catalogStore.clearScheduleSelection();
    router.push({ name: "catalog", query: { tab: catalogStore.activeTab } });
    await Promise.all([catalogStore.loadSchedules(), catalogStore.loadStats()]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to delete schedule");
  }
}

async function handleRunNowFromDetail(scheduleId: number) {
  try {
    await CatalogApi.triggerScheduleNow(scheduleId);
    await Promise.all([
      catalogStore.loadActiveRuns(),
      catalogStore.loadScheduleRuns(scheduleId),
      catalogStore.loadScheduleDetail(scheduleId),
      catalogStore.loadSchedules(),
    ]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to trigger run");
  }
}

async function handleRunFlow(flowId: number) {
  try {
    await CatalogApi.runFlow(flowId);
    await Promise.all([catalogStore.loadActiveRuns(), catalogStore.refreshRuns()]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to trigger run");
  }
}

async function handleCancelFlowRun(flowId: number) {
  try {
    const activeRuns = catalogStore.activeRuns.filter((r) => r.registration_id === flowId);
    for (const run of activeRuns) {
      await catalogStore.cancelRun(run.id);
    }
    await Promise.all([
      catalogStore.loadActiveRuns(),
      catalogStore.refreshRuns(),
      catalogStore.loadStats(),
    ]);
    ElMessage.success("Run cancelled");
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to cancel run");
  }
}

// --- Route → Store sync ---

function routeTab(): CatalogTab {
  return nestedPageTab.value ?? ((route.query.tab as CatalogTab) || "runs");
}

const SELECTION_QUERY_KEYS = [
  "flowId",
  "tableId",
  "artifactId",
  "scheduleId",
  "namespaceId",
  "semanticNamespaceId",
  "runId",
] as const;

// False until this mount applied the route: the store still holds the previous visit's selection.
const routeApplied = ref(false);

const selectionAwaitsOverview = computed(
  () =>
    (!catalogStore.overviewLoaded || !routeApplied.value) &&
    SELECTION_QUERY_KEYS.some((key) => !!route.query[key]),
);

/** Whether the overview already in the store holds every item the URL selects (a run loads by itself). */
function cachedOverviewHoldsRoute(): boolean {
  if (!catalogStore.overviewLoaded) return false;
  const id = (key: (typeof SELECTION_QUERY_KEYS)[number]) =>
    route.query[key] ? Number(route.query[key]) : null;
  const holds = (value: number | null, kind: CatalogItemKind) =>
    value === null || catalogStore.holdsItem(kind, value);
  return (
    holds(id("tableId"), "table") &&
    holds(id("namespaceId"), "namespace") &&
    holds(id("artifactId"), "artifact") &&
    holds(id("scheduleId"), "schedule") &&
    holds(id("flowId"), "flow")
  );
}

function retryOverview() {
  void catalogStore.initialize(true);
}

function retryRunDetail() {
  if (catalogStore.selectedRunId !== null)
    void catalogStore.loadRunDetail(catalogStore.selectedRunId);
}

// The run branch renders first, so a selected run takes this pane before a schedule does.
const pendingDetail = computed(() => {
  const runId = catalogStore.selectedRunId;
  if (runId !== null) {
    return {
      kind: "run",
      title: `Run #${runId}`,
      error: catalogStore.runDetailError,
      retry: () => catalogStore.loadRunDetail(runId),
    };
  }
  const scheduleId = catalogStore.selectedScheduleId;
  if (scheduleId !== null && !catalogStore.selectedSchedule) {
    return {
      kind: "schedule",
      title: "Schedule",
      error: catalogStore.scheduleDetailError,
      retry: () => catalogStore.loadScheduleDetail(scheduleId),
    };
  }
  return null;
});

function applyRouteToStore() {
  routeApplied.value = true;
  // A nested page owns its own state; only its tab is pinned.
  if (nestedPageTab.value) {
    catalogStore.activeTab = nestedPageTab.value;
    return;
  }
  const q = route.query;
  // An old address of a catalog's model opens the catalog's page, which now holds it.
  const oldCatalogModel = q.semanticNamespaceId ? Number(q.semanticNamespaceId) : null;
  if (oldCatalogModel !== null && isCatalogId(oldCatalogModel)) {
    const rest = { ...q };
    delete rest.semanticNamespaceId;
    rest.tab = "catalog";
    rest.namespaceId = String(oldCatalogModel);
    router.replace({ name: "catalog", query: rest });
    return;
  }
  const tab = routeTab();
  const flowId = q.flowId ? Number(q.flowId) : null;
  const runId = q.runId ? Number(q.runId) : null;
  const artifactId = q.artifactId ? Number(q.artifactId) : null;
  const tableId = q.tableId ? Number(q.tableId) : null;
  const scheduleId = q.scheduleId ? Number(q.scheduleId) : null;
  const scheduleFlowId = q.scheduleFlowId ? Number(q.scheduleFlowId) : null;
  const namespaceId = q.namespaceId ? Number(q.namespaceId) : null;
  const vizId = q.vizId ? Number(q.vizId) : null;

  // Update tab (set directly to avoid setActiveTab clearing selections)
  if (catalogStore.activeTab !== tab) {
    catalogStore.activeTab = tab;
    if (tab === "favorites") catalogStore.loadFavorites();
    else if (tab === "runs" && !flowId) catalogStore.loadRuns();
    else if (tab === "schedules") catalogStore.loadSchedules();
    else if (tab === "catalog") catalogStore.loadTree();
  }

  // Namespace (catalog) settings is exclusive with all other selections; selectNamespace
  // clears them, and the chain below leaves namespace untouched when one of them is in the URL.
  if (namespaceId !== null) {
    if (namespaceId !== catalogStore.selectedNamespaceId) catalogStore.selectNamespace(namespaceId);
  } else if (catalogStore.selectedNamespace) {
    catalogStore.clearNamespaceSelection();
  }

  const semanticNamespaceId = q.semanticNamespaceId ? Number(q.semanticNamespaceId) : null;
  if (semanticNamespaceId !== null) {
    if (semanticNamespaceId !== catalogStore.selectedSemanticNamespaceId)
      catalogStore.selectSemanticModel(semanticNamespaceId);
  } else if (catalogStore.selectedSemanticNamespaceId !== null) {
    catalogStore.clearSemanticSelection();
  }

  // Handle selections (mutually exclusive: table, artifact, schedule, or flow+run)
  if (tableId !== null) {
    if (tableId !== catalogStore.selectedTableId) catalogStore.selectTable(tableId);
    if (catalogStore.selectedArtifact) catalogStore.clearArtifactSelection();
    if (catalogStore.selectedScheduleId !== null) catalogStore.clearScheduleSelection();
  } else if (scheduleId !== null) {
    if (scheduleId !== catalogStore.selectedScheduleId) catalogStore.selectSchedule(scheduleId);
    if (catalogStore.selectedArtifact) catalogStore.clearArtifactSelection();
    if (catalogStore.selectedTable) catalogStore.clearTableSelection();
  } else if (artifactId !== null) {
    if (artifactId !== catalogStore.selectedArtifactId) {
      catalogStore.selectedFlowId = null;
      catalogStore.clearTableSelection();
      catalogStore.clearScheduleSelection();
      catalogStore.selectArtifact(artifactId);
    }
  } else {
    // Clear table, artifact, and schedule if not in URL
    if (catalogStore.selectedTable) catalogStore.clearTableSelection();
    if (catalogStore.selectedArtifact) catalogStore.clearArtifactSelection();
    if (catalogStore.selectedScheduleId !== null) catalogStore.clearScheduleSelection();

    // Flow selection (set manually to avoid selectFlow clearing run detail)
    if (flowId !== null) {
      if (flowId !== catalogStore.selectedFlowId) {
        catalogStore.selectedFlowId = flowId;
        catalogStore.clearTableSelection();
        catalogStore.clearArtifactSelection();
        catalogStore.clearScheduleSelection();
        catalogStore.loadFlowDetail(flowId);
      }
    } else if (catalogStore.selectedFlowId !== null) {
      catalogStore.selectedFlowId = null;
    }
  }

  // Run detail can coexist with any selection (schedule, flow, etc.)
  if (runId !== null) {
    if (runId !== catalogStore.selectedRunId) catalogStore.loadRunDetail(runId);
  } else if (catalogStore.selectedRunId !== null) {
    catalogStore.clearRunSelection();
  }

  // Deep link from the Kafka sync flow: open the schedule modal preselected to
  // the new flow, then strip the param so it doesn't re-fire on later navigation.
  if (scheduleFlowId !== null) {
    preselectedFlowId.value = scheduleFlowId;
    showCreateSchedule.value = true;
    const rest = { ...route.query };
    delete rest.scheduleFlowId;
    router.replace({ query: rest });
  }

  // Deep link from the global search: open that chart in the viewer, then strip the param the same way.
  if (vizId !== null) {
    if (Number.isFinite(vizId)) openVisualization(vizId);
    const rest = { ...route.query };
    delete rest.vizId;
    router.replace({ query: rest });
  }
}

// Watch route changes (handles browser back/forward)
watch(
  () => route.query,
  () => {
    navigatedWithinCatalog.value = true;
    applyRouteToStore();
  },
);

// Selections resolve against the tree, so after a failed first load they are restored once a retry lands.
watch(
  () => catalogStore.overviewLoaded,
  (loaded) => {
    if (!loaded || !routeAwaitsOverview) return;
    routeAwaitsOverview = false;
    applyRouteToStore();
  },
);

onMounted(async () => {
  // Pin the route's tab before the overview loads, or the store's previous (or default)
  // tab renders first and the page visibly jumps once the data arrives.
  catalogStore.activeTab = routeTab();
  // The table menu offers the AI dashboard builder only once the providers say AI is set up.
  if (!aiSettings.providers.length && !aiSettings.providersLoading) {
    aiSettings.loadProviders().catch(() => undefined);
  }
  // A cached overview that holds the route's items shows them now; a stale one refreshes underneath.
  const appliedFromCache = cachedOverviewHoldsRoute();
  if (appliedFromCache) applyRouteToStore();
  await catalogStore.initialize();
  if (unmounted) return;
  pollInterval = setInterval(pollActiveRuns, 20_000);
  if (appliedFromCache) return;
  if (catalogStore.overviewLoaded) applyRouteToStore();
  else routeAwaitsOverview = true;
});

onUnmounted(() => {
  unmounted = true;
  tablePicks.clear();
  if (pollInterval !== null) {
    clearInterval(pollInterval);
    pollInterval = null;
  }
});
</script>

<!-- Shared catalog styles: inherited by all child components via .catalog-view ancestor -->
<style>
/* ========== Back Button ========== */
.catalog-view .back-btn {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  cursor: pointer;
  transition: all var(--transition-fast);
  margin-bottom: var(--spacing-3);
}

.catalog-view .back-btn:hover {
  border-color: var(--color-primary);
  color: var(--color-primary);
}

/* ========== Meta Grid ========== */
.catalog-view .meta-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: var(--spacing-3);
  margin-bottom: var(--spacing-5);
}

.catalog-view .meta-card {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: var(--spacing-3);
  background: var(--color-background-secondary);
  border-radius: var(--border-radius-md);
  border: 1px solid var(--color-border-light);
}

.catalog-view .meta-label {
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.catalog-view .meta-value {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.catalog-view .meta-value.mono {
  font-family: var(--font-family-mono);
  font-size: var(--font-size-xs);
  word-break: break-all;
}

/* ========== Sections ========== */
.catalog-view .section {
  margin-bottom: var(--spacing-5);
}

.catalog-view .section h3 {
  display: flex;
  align-items: center;
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  margin: 0 0 var(--spacing-3) 0;
  color: var(--color-text-primary);
}

.catalog-view .section-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: var(--spacing-2);
}

.catalog-view .section-header h3 {
  margin: 0;
}

.catalog-view .section-icon {
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
  margin-right: var(--spacing-1);
}

/* ========== Summary Cards ========== */
.catalog-view .summary-cards {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: var(--spacing-3);
  margin-bottom: var(--spacing-4);
}

.catalog-view .summary-cards-3 {
  grid-template-columns: repeat(3, 1fr);
}

.catalog-view .summary-card {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  padding: var(--spacing-3);
  background: var(--color-background-secondary);
  border-radius: var(--border-radius-md);
  border: 1px solid var(--color-border-light);
}

.catalog-view .summary-icon {
  font-size: var(--font-size-lg);
  color: var(--color-primary);
}

.catalog-view .success-icon {
  color: var(--color-success);
}

.catalog-view .failure-icon {
  color: var(--color-danger);
}

.catalog-view .running-icon {
  color: var(--color-info);
}

.catalog-view .enabled-icon {
  color: var(--color-success);
}

.catalog-view .summary-info {
  display: flex;
  flex-direction: column;
}

.catalog-view .summary-value {
  font-size: var(--font-size-lg);
  font-weight: var(--font-weight-bold);
  color: var(--color-text-primary);
  line-height: 1.2;
}

.catalog-view .summary-label {
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
}

/* ========== Status Badges ========== */
.catalog-view .status-badge {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 2px 8px;
  border-radius: var(--border-radius-full);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
}

.catalog-view .status-badge.success,
.catalog-view .status-badge.active {
  background: color-mix(in srgb, var(--color-success) 12%, transparent);
  color: var(--color-success);
}

.catalog-view .status-badge.failure {
  background: color-mix(in srgb, var(--color-danger) 12%, transparent);
  color: var(--color-danger);
}

.catalog-view .status-badge.pending {
  background: color-mix(in srgb, var(--color-warning) 12%, transparent);
  color: var(--color-warning);
}

.catalog-view .status-badge.running {
  background: color-mix(in srgb, var(--color-info) 12%, transparent);
  color: var(--color-info);
}

.catalog-view .status-badge.enabled {
  background: color-mix(in srgb, var(--color-success) 12%, transparent);
  color: var(--color-success);
}

.catalog-view .status-badge.paused {
  background: rgba(156, 163, 175, 0.15);
  color: var(--color-text-muted);
}

.catalog-view .status-badge.deleted {
  background: color-mix(in srgb, var(--color-danger) 12%, transparent);
  color: var(--color-danger);
}

.catalog-view .status-badge.unavailable {
  background: color-mix(in srgb, var(--color-warning) 12%, transparent);
  color: var(--color-warning);
}

/* ========== Notification channel tags ========== */
/* Shared by the Alerts panel and every rules list, so it lives here rather than in
   one component's scoped block (scoped styles don't cross component boundaries). */
.catalog-view .channel-tag {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  flex-shrink: 0;
  padding: 2px 8px;
  border-radius: var(--border-radius-full);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  background: rgba(156, 163, 175, 0.15);
  color: var(--color-text-muted);
}

.catalog-view .channel-tag.slack {
  background: rgba(74, 21, 75, 0.12);
  color: #6d28d9;
}

.catalog-view .channel-tag.discord {
  background: rgba(88, 101, 242, 0.14);
  color: #4c51cf;
}

.catalog-view .channel-tag.teams {
  background: rgba(70, 90, 200, 0.14);
  color: #3f4aa8;
}

.catalog-view .channel-tag.generic {
  background: color-mix(in srgb, var(--color-info) 12%, transparent);
  color: var(--color-info);
}

/* Brand hues legible on dark backgrounds (the light values sink into them). */
[data-theme="dark"] .catalog-view .channel-tag.slack {
  background: rgba(124, 58, 237, 0.22);
  color: #b794f4;
}

[data-theme="dark"] .catalog-view .channel-tag.discord {
  background: rgba(88, 101, 242, 0.22);
  color: #a5b0fb;
}

[data-theme="dark"] .catalog-view .channel-tag.teams {
  background: rgba(75, 83, 188, 0.25);
  color: #a3aaf0;
}

/* Small "what does this mean?" affordance next to a table header or label;
   pair with an el-tooltip. Shared across the alerts tables. The tooltip stamps
   `el-tooltip__trigger` onto the <i> itself, which drags in the global
   `[class*=" el-"]` app-font rule — restore the icon font explicitly. */
.catalog-view .header-help {
  margin-left: 4px;
  color: var(--color-text-muted);
  opacity: 0.8;
  cursor: help;
  font-family: var(--fa-style-family-classic, "Font Awesome 6 Free");
  font-weight: 400;
}

/* Muted one-line empty text for lists inside a section (rules, history). */
.catalog-view .rules-empty {
  margin: 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-muted);
}

/* ========== Catalog dialog family ==========
   Shared chrome for CreateScheduleModal / CreateChannelModal (both carry the
   .catalog-dialog class and render in place, so .catalog-view reaches them):
   rounded dialog, compact form rhythm, icon header, type-card picker. */
.catalog-view .catalog-dialog .el-dialog {
  border-radius: var(--border-radius-lg);
  overflow: hidden;
}

.catalog-view .catalog-dialog .el-dialog__header {
  margin-right: 0;
  padding-bottom: var(--spacing-2);
  border-bottom: 1px solid var(--el-border-color-lighter);
}

.catalog-view .catalog-dialog .el-dialog__body {
  padding-top: var(--spacing-3);
  padding-bottom: var(--spacing-1);
}

/* :where keeps this overridable by scoped per-panel rules (options-panel, value-row). */
.catalog-view .catalog-dialog :where(.el-form-item) {
  margin-bottom: var(--spacing-3);
}

.catalog-view .catalog-dialog .el-form-item__label {
  padding-bottom: 3px;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--el-text-color-regular);
  line-height: 1.3;
}

.catalog-view .dialog-header {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
}

.catalog-view .dialog-header-icon {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 32px;
  height: 32px;
  flex-shrink: 0;
  border-radius: var(--border-radius-md);
  background: var(--el-color-primary-light-9);
  color: var(--el-color-primary);
  font-size: 15px;
}

.catalog-view .dialog-header-text {
  display: flex;
  flex-direction: column;
  line-height: 1.25;
}

.catalog-view .dialog-title {
  font-size: var(--font-size-xl);
  font-weight: var(--font-weight-semibold);
  color: var(--el-text-color-primary);
}

.catalog-view .dialog-subtitle {
  font-size: var(--font-size-sm);
  color: var(--el-text-color-secondary);
}

.catalog-view .type-cards {
  display: flex;
  flex-direction: column;
  gap: 6px;
  width: 100%;
}

.catalog-view .type-card {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  width: 100%;
  padding: var(--spacing-2) var(--spacing-3);
  border: 1px solid var(--el-border-color);
  border-radius: var(--border-radius-md);
  background: var(--el-bg-color);
  cursor: pointer;
  text-align: left;
  transition:
    border-color 0.15s ease,
    background 0.15s ease,
    box-shadow 0.15s ease;
}

.catalog-view .type-card:hover {
  border-color: var(--el-color-primary-light-5);
  background: var(--el-fill-color-light);
}

.catalog-view .type-card.active {
  border-color: var(--el-color-primary);
  background: var(--el-color-primary-light-9);
  box-shadow: inset 0 0 0 1px var(--el-color-primary);
}

.catalog-view .type-card-icon {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 30px;
  height: 30px;
  flex-shrink: 0;
  border-radius: var(--border-radius-md);
  background: var(--el-fill-color);
  color: var(--el-text-color-regular);
  font-size: 14px;
  transition:
    background 0.15s ease,
    color 0.15s ease;
}

.catalog-view .type-card.active .type-card-icon {
  background: var(--el-color-primary);
  color: #fff;
}

.catalog-view .type-card-text {
  display: flex;
  flex-direction: column;
  gap: 2px;
  flex: 1;
  min-width: 0;
}

.catalog-view .type-card-title {
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-medium);
  color: var(--el-text-color-primary);
}

.catalog-view .type-card-sub {
  font-size: var(--font-size-sm);
  color: var(--el-text-color-secondary);
}

.catalog-view .type-card-check {
  color: var(--el-color-primary);
  font-size: 16px;
  flex-shrink: 0;
}

.catalog-view .catalog-dialog .hint-text {
  font-size: var(--font-size-sm);
  color: var(--el-text-color-secondary);
  margin-top: 4px;
}

/* ========== Overview Table ========== */
.catalog-view .overview-table,
.catalog-view .runs-table,
.catalog-view .schedules-table {
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  overflow: hidden;
}

.catalog-view .table-header {
  display: grid;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  background: var(--color-background-secondary);
  border-bottom: 1px solid var(--color-border-light);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-muted);
  text-transform: uppercase;
  letter-spacing: 0.03em;
}

.catalog-view .table-row {
  display: grid;
  gap: var(--spacing-2);
  padding: var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
  font-size: var(--font-size-sm);
  align-items: center;
  cursor: pointer;
  transition: background var(--transition-fast);
}

.catalog-view .table-row:last-child {
  border-bottom: none;
}

.catalog-view .table-row:hover {
  background: var(--color-background-hover);
}

.catalog-view .table-row.row-disabled {
  opacity: 0.6;
}

/* ========== Common Column Styles ========== */
.catalog-view .col-trigger {
  display: flex;
  align-items: center;
  gap: 6px;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.catalog-view .trigger-icon {
  color: var(--color-text-muted);
  font-size: var(--font-size-xs);
}

.catalog-view .type-icon {
  color: var(--color-text-muted);
  font-size: var(--font-size-xs);
}

.catalog-view .col-started,
.catalog-view .col-duration,
.catalog-view .col-last {
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.catalog-view .col-nodes {
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  font-family: var(--font-family-mono);
}

.catalog-view .col-type {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.catalog-view .col-actions {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
}

.catalog-view .col-flow {
  min-width: 0;
}

/* ========== Flow Name / Link / Snapshot ========== */
.catalog-view .flow-name {
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.catalog-view .flow-link {
  cursor: pointer;
  transition: color var(--transition-fast);
  user-select: none;
}

.catalog-view .flow-link:hover {
  color: var(--color-primary);
}

.catalog-view .snapshot-link {
  color: var(--color-primary);
  cursor: pointer;
  font-size: var(--font-size-xs);
  user-select: none;
  /* Oversized hit target: sloppy trackpad clicks that drift a few px must
     still release inside the element, or no click event fires at all. */
  display: inline-block;
  padding: var(--spacing-1) var(--spacing-2);
  margin: calc(-1 * var(--spacing-1)) calc(-1 * var(--spacing-2));
}

.catalog-view .no-snapshot {
  color: var(--color-text-muted);
}

/* ========== Description Editing ========== */
.catalog-view .col-description {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  min-width: 0;
}

.catalog-view .col-description .btn-icon-inline {
  opacity: 0;
  transition: opacity var(--transition-fast);
  flex-shrink: 0;
}

.catalog-view .table-row:hover .col-description .btn-icon-inline {
  opacity: 1;
}

.catalog-view .btn-icon-inline {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 24px;
  height: 24px;
  border: none;
  background: transparent;
  color: var(--color-text-muted);
  cursor: pointer;
  border-radius: var(--border-radius-md);
  transition: all var(--transition-fast);
  flex-shrink: 0;
}

.catalog-view .btn-icon-inline:hover {
  background: var(--color-background-hover);
  color: var(--color-primary);
}

.catalog-view .description-text {
  cursor: pointer;
  transition: color var(--transition-fast);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.catalog-view .description-text:hover {
  color: var(--color-text-primary);
}

.catalog-view .description-text.placeholder {
  font-style: italic;
  opacity: 0.6;
}

.catalog-view .edit-description-input {
  width: 100%;
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid var(--color-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
  outline: none;
}

/* ========== Pagination ========== */
.catalog-view .pagination-bar {
  display: flex;
  align-items: center;
  justify-content: center;
  gap: var(--spacing-2);
  padding: var(--spacing-4) 0;
}

.catalog-view .page-btn {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 32px;
  height: 32px;
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.catalog-view .page-btn:hover:not(:disabled) {
  border-color: var(--color-primary);
  color: var(--color-primary);
}

.catalog-view .page-btn:disabled {
  opacity: 0.4;
  cursor: not-allowed;
}

.catalog-view .page-info {
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
  padding: 0 var(--spacing-2);
}

/* ========== Empty State (catalog variant) ========== */
.catalog-view .empty-state {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-5) var(--spacing-4);
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
  text-align: center;
}

.catalog-view .empty-state-icon,
.catalog-view .empty-icon {
  font-size: var(--font-size-xl);
  opacity: 0.4;
}

.catalog-view .empty-state h3 {
  margin: 0 0 var(--spacing-2);
  font-size: var(--font-size-lg);
  color: var(--color-text-primary);
}

.catalog-view .empty-state p {
  margin: 0;
  font-size: var(--font-size-sm);
}

/* ========== Text Status Colors ========== */
.catalog-view .text-success {
  color: var(--color-success);
}

.catalog-view .text-danger {
  color: var(--color-danger);
}

.catalog-view .text-pending {
  color: var(--color-warning);
}

/* ========== Mono ========== */
.catalog-view .mono {
  font-family: var(--font-family-mono);
  font-size: var(--font-size-xs);
}

/* ========== Info Card (CatalogView + StatsPanel) ========== */
.catalog-view .info-card {
  padding: var(--spacing-4);
  background: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
}

.catalog-view .info-card-header {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  margin-bottom: var(--spacing-2);
  color: var(--color-primary);
}

.catalog-view .info-card-header h4 {
  margin: 0;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.catalog-view .info-card p {
  margin: 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
  line-height: 1.5;
}

/* Overview placeholders, shown before the first overview lands */
.catalog-view .skeleton-block {
  border-radius: var(--border-radius-md);
  background: color-mix(in srgb, var(--color-text-muted) 12%, transparent);
  animation: catalog-skeleton-pulse 1.4s ease-in-out infinite;
}

.catalog-view .skeleton-value {
  display: inline-block;
  width: 2.5em;
  height: 1em;
  vertical-align: middle;
  border-radius: var(--border-radius-sm, 4px);
  background: color-mix(in srgb, var(--color-text-muted) 18%, transparent);
  animation: catalog-skeleton-pulse 1.4s ease-in-out infinite;
}

.catalog-view .skeleton-list {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.catalog-view .skeleton-row {
  height: 36px;
}

.catalog-view .overview-error {
  display: flex;
  align-items: center;
  justify-content: center;
  flex-wrap: wrap;
  gap: var(--spacing-3);
  padding: var(--spacing-5) var(--spacing-4);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  text-align: center;
}

.catalog-view .detail-pending {
  max-width: 1800px;
  margin: 0 auto;
}

.catalog-view .detail-pending-header {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  margin-bottom: var(--spacing-5);
}

.catalog-view .detail-pending-header h2 {
  margin: 0;
  font-size: var(--font-size-xl);
  font-weight: var(--font-weight-semibold);
}

.catalog-view .detail-pending-meta {
  height: 140px;
}

@keyframes catalog-skeleton-pulse {
  0%,
  100% {
    opacity: 1;
  }
  50% {
    opacity: 0.45;
  }
}

@media (prefers-reduced-motion: reduce) {
  .catalog-view .skeleton-block,
  .catalog-view .skeleton-value {
    animation: none;
  }
}
</style>

<style scoped>
.catalog-view {
  display: flex;
  flex-direction: column;
  height: 100%;
  background-color: var(--color-background-primary);
  font-family: var(--font-family-base);
}

/* ========== Tab Bar ========== */
.catalog-tabs {
  display: flex;
  gap: 2px;
  padding: var(--spacing-2) var(--spacing-4);
  background: var(--color-background-secondary);
  border-bottom: 1px solid var(--color-border-primary);
  container: catalog-tabs / inline-size;
}

.catalog-tab {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-4);
  border: none;
  background: transparent;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  cursor: pointer;
  border-radius: var(--border-radius-md);
  transition: all var(--transition-fast);
}

.catalog-tab:hover {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}

.catalog-tab.active {
  background: var(--color-background-primary);
  color: var(--color-primary);
  box-shadow: var(--shadow-xs);
}

.tab-badge {
  background: var(--color-primary);
  color: var(--color-text-inverse);
  font-size: 11px;
  padding: 0 6px;
  border-radius: var(--border-radius-full);
  min-width: 18px;
  text-align: center;
  line-height: 18px;
}

.tab-badge--pending {
  height: 18px;
  background: color-mix(in srgb, var(--color-text-muted) 18%, transparent);
}

.tab-group-divider {
  width: 1px;
  align-self: stretch;
  margin: var(--spacing-1) var(--spacing-1);
  background: var(--color-border-primary);
}

/* Whisper-quiet group caption at the start of each tab cluster. */
.tab-group-label {
  flex-shrink: 0;
  align-self: center;
  margin: 0 2px 0 var(--spacing-2);
  font-size: 9px;
  font-weight: var(--font-weight-semibold);
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--color-text-tertiary);
  opacity: 0.7;
  white-space: nowrap;
  user-select: none;
  pointer-events: none;
}

/* The captions are a luxury: in a bar narrower than this they'd push its
   right-side controls out, so the dividers carry the grouping alone. */
@container catalog-tabs (max-width: 1454px) {
  .tab-group-label {
    display: none;
  }
}

.tab-spacer {
  flex: 1;
}

.tab-group {
  display: flex;
  align-items: center;
  gap: 2px;
}

/* Compact: labels fold away (the active tab keeps its own) while the section
   captions and dividers stay; hovering a section unfolds that section's labels. */
.catalog-tabs.is-compact .catalog-tab {
  padding-left: var(--spacing-3);
  padding-right: var(--spacing-3);
}
.catalog-tabs.is-compact .tab-label {
  display: inline-block;
  max-width: 0;
  opacity: 0;
  overflow: hidden;
  white-space: nowrap;
  /* Fold back after a short hold so a mouse slip off the section doesn't snap it shut. */
  transition:
    max-width var(--transition-fast) 400ms,
    opacity var(--transition-fast) 400ms,
    margin-left var(--transition-fast) 400ms;
}
.catalog-tabs.is-compact .catalog-tab.active .tab-label,
.catalog-tabs.is-compact .tab-group:hover .tab-label {
  max-width: 140px;
  opacity: 1;
  transition-delay: 0s;
}
/* Fold the icon→label gap along with the label so a folded tab has no orphan gap. */
.catalog-tabs.is-compact .catalog-tab {
  gap: 0;
}
.catalog-tabs.is-compact .catalog-tab.active .tab-label,
.catalog-tabs.is-compact .tab-group:hover .tab-label {
  margin-left: var(--spacing-2);
}
.catalog-tabs.is-compact .catalog-tab .tab-badge {
  margin-left: var(--spacing-1-5);
}
.catalog-tabs.is-compact .tab-group-label {
  display: inline;
}

/* Beside the open dock the bar is too narrow for every label: fold them as compact mode does. */
@container catalog-tabs (max-width: 1100px) {
  .catalog-tab {
    gap: 0;
    padding-left: var(--spacing-3);
    padding-right: var(--spacing-3);
  }
  .tab-label {
    display: inline-block;
    max-width: 0;
    opacity: 0;
    overflow: hidden;
    white-space: nowrap;
  }
  .catalog-tab.active .tab-label,
  .tab-group:hover .tab-label {
    max-width: 140px;
    opacity: 1;
    margin-left: var(--spacing-2);
  }
  .catalog-tab .tab-badge {
    margin-left: var(--spacing-1-5);
  }
}

.info-btn {
  color: var(--color-text-muted);
}

.info-btn:hover {
  color: var(--color-primary);
}

/* ========== Content Layout ========== */
.catalog-content {
  display: flex;
  flex: 1;
  overflow: hidden;
}

.catalog-sidebar {
  width: 340px;
  min-width: 280px;
  border-right: 1px solid var(--color-border-primary);
  display: flex;
  flex-direction: column;
  overflow-y: auto;
}

.sidebar-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: var(--spacing-3) var(--spacing-4);
  border-bottom: 1px solid var(--color-border-light);
}

.sidebar-header h3 {
  margin: 0;
  margin-right: auto;
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.tree-collapse-btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 28px;
  height: 28px;
  margin-right: var(--spacing-2);
  padding: 0;
  border: none;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-tertiary);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.tree-collapse-btn:hover {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}

/* Collapsed: a 40px rail with one expand affordance; everything else is hidden. */
.catalog-sidebar.is-collapsed {
  width: 40px;
  min-width: 40px;
  overflow: hidden;
}

.catalog-sidebar.is-collapsed > :not(.tree-rail) {
  display: none;
}

.tree-rail {
  display: flex;
  flex-direction: column;
  align-items: center;
  gap: var(--spacing-3);
  width: 100%;
  height: 100%;
  padding: var(--spacing-3) 0;
  border: none;
  background: transparent;
  color: var(--color-text-tertiary);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.tree-rail:hover {
  background: var(--color-background-hover);
  color: var(--color-text-primary);
}

.tree-rail-label {
  writing-mode: vertical-rl;
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  letter-spacing: 0.06em;
  text-transform: uppercase;
}

.sidebar-new-btn .caret {
  font-size: 0.7em;
  opacity: 0.85;
}

.catalog-detail {
  flex: 1;
  overflow-y: auto;
  padding: var(--spacing-4) var(--spacing-6);
}

.catalog-detail.is-presenting {
  padding: 0;
}

/* ========== Sidebar Filters ========== */
.sidebar-filters {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
}

.search-input {
  flex: 1;
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
  min-width: 0;
}

.search-input:focus {
  outline: none;
  border-color: var(--color-primary);
}

.search-empty {
  margin: 0 0 var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  line-height: 1.5;
}

.tree-place {
  margin: var(--spacing-3) 0 var(--spacing-1);
  padding: 0 var(--spacing-2);
  font-size: var(--font-size-xs);
  font-weight: 600;
  letter-spacing: 0.02em;
  text-transform: uppercase;
  color: var(--color-text-muted);
}

.tree-place:first-of-type {
  margin-top: 0;
}

.unavailable-toggle {
  display: flex;
  align-items: center;
  gap: 4px;
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  white-space: nowrap;
  cursor: pointer;
}

.unavailable-toggle input {
  margin: 0;
}

.picked-bar {
  position: sticky;
  top: 0;
  z-index: 1;
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  margin-bottom: var(--spacing-2);
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid var(--color-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  font-size: var(--font-size-xs);
}

.picked-count {
  flex: 1;
  min-width: 0;
  color: var(--color-text-secondary);
}

/* ========== Tree / List Containers ========== */
.tree-container,
.list-container {
  flex: 1;
  overflow-y: auto;
  padding: var(--spacing-2);
}

/* ========== States ========== */
.loading-state {
  padding: var(--spacing-6);
  text-align: center;
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
}

.empty-state .muted {
  margin-top: var(--spacing-1);
  font-size: var(--font-size-xs);
}

/* ========== Favorites Panel ========== */
.favorites-panel {
  max-width: 1000px;
  margin: 0 auto;
}

.favorites-panel h2 {
  margin: 0 0 var(--spacing-5) 0;
  font-size: var(--font-size-xl);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.favorites-panel .empty-icon {
  font-size: 48px;
  color: var(--color-primary);
  opacity: 0.5;
  margin-bottom: var(--spacing-4);
}

.favorites-panel .empty-state h3 {
  margin: 0 0 var(--spacing-2);
  font-size: var(--font-size-lg);
  color: var(--color-text-primary);
}

.favorites-panel .empty-state p {
  margin: 0;
  font-size: var(--font-size-sm);
}

.favorites-filter-bar {
  margin-bottom: var(--spacing-3);
}

.favorites-list {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}
</style>
