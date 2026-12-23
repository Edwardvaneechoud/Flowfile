<template>
  <div class="dash-library">
    <div class="dash-library-header">
      <div>
        <h2>Dashboards</h2>
        <p class="dash-library-sub">Compose multiple saved visualizations on a canvas.</p>
      </div>
      <div class="dash-library-actions">
        <el-input
          v-model="search"
          size="small"
          placeholder="Filter by name"
          class="dash-library-search"
          clearable
        >
          <template #prefix>
            <el-icon><Search /></el-icon>
          </template>
        </el-input>
        <el-button
          v-if="aiDashboardStore.available"
          size="small"
          data-testid="dashboard-ai-new"
          title="Ask a question over your tables; the AI builds a dashboard that answers it"
          @click="onNewWithAi"
        >
          <span class="material-icons dash-library-ai-icon" aria-hidden="true">auto_awesome</span>
          <span>Build with AI</span>
        </el-button>
        <el-button type="primary" size="small" @click="onNew">
          <el-icon><Plus /></el-icon>
          <span>New dashboard</span>
        </el-button>
      </div>
    </div>

    <div v-if="store.loadingLibrary" class="dash-library-state">
      <el-skeleton :rows="6" animated />
    </div>

    <div v-else-if="!filtered.length" class="dash-library-state">
      <el-empty
        :description="
          search
            ? 'No dashboards match your filter.'
            : 'No dashboards yet. Start one and drop saved visualizations onto the canvas.'
        "
      >
        <el-button v-if="!search" type="primary" @click="onNew">New dashboard</el-button>
      </el-empty>
    </div>

    <div v-else class="dash-library-grid">
      <DashboardCard
        v-for="d in filtered"
        :key="d.id"
        :dashboard="d"
        :charts="chartsReady ? previewCharts : undefined"
        @view="onView(d)"
        @edit="onEdit(d)"
        @delete="onDelete(d)"
        @share="onShare(d)"
      />
    </div>

    <ShareDialog
      v-if="shareDashboard"
      v-model="showShareDialog"
      resource-type="dashboard"
      :resource-id="shareDashboard.id"
      :resource-name="shareDashboard.name"
      :can-manage-grants="canManageGrants(shareDashboard)"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from "vue";
import { useRouter } from "vue-router";
import { ElMessage, ElMessageBox } from "element-plus";
import { Plus, Search } from "@element-plus/icons-vue";
import { useDashboardsStore } from "../../stores/dashboards-store";
import { useCatalogStore } from "../../stores/catalog-store";
import { useAiDashboardStore } from "../../stores/ai-dashboard-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import DashboardCard from "./DashboardCard.vue";
import type { PreviewChart } from "./layoutPreview";
import ShareDialog from "../../components/sharing/ShareDialog.vue";
import { useResourceSharing } from "../../composables/useResourceSharing";
import type { Dashboard } from "../../types";

const router = useRouter();
const store = useDashboardsStore();
const catalogStore = useCatalogStore();
const aiDashboardStore = useAiDashboardStore();
const search = ref("");

const chartsReady = ref(catalogStore.visualizationLibrary.length > 0);
const previewCharts = computed<Record<number, PreviewChart>>(() => {
  const out: Record<number, PreviewChart> = {};
  for (const v of catalogStore.visualizationLibrary) {
    out[v.id] = { thumbnail: v.thumbnail_data_url, chartType: v.chart_type };
  }
  return out;
});

const { canManageGrants } = useResourceSharing();
const shareDashboard = ref<Dashboard | null>(null);
const showShareDialog = ref(false);
const onShare = (d: Dashboard) => {
  shareDashboard.value = d;
  showShareDialog.value = true;
};

const filtered = computed(() => {
  const q = search.value.trim().toLowerCase();
  if (!q) return store.library;
  return store.library.filter(
    (d) =>
      d.name.toLowerCase().includes(q) ||
      (d.description ?? "").toLowerCase().includes(q) ||
      (d.namespace_name ?? "").toLowerCase().includes(q),
  );
});

onMounted(() => {
  useAiSettingsStore()
    .loadProviders()
    .catch(() => undefined);
  store.loadLibrary().catch(() => {
    ElMessage.error(store.error ?? "Failed to load dashboards");
  });
  // Chart previews are a nicety: a failed library load just leaves the bar sketches.
  if (!chartsReady.value) {
    catalogStore
      .loadVisualizationLibrary()
      .catch(() => undefined)
      .finally(() => (chartsReady.value = true));
  }
});

const onNew = () => {
  router.push({ name: "dashboard-new" });
};

const onNewWithAi = () => {
  router.push({ name: "dashboard-new", query: { ai: "1" } });
};

const onView = (d: Dashboard) => {
  router.push({ name: "dashboard-view", params: { id: d.id } });
};

const onEdit = (d: Dashboard) => {
  router.push({ name: "dashboard-edit", params: { id: d.id } });
};

const onDelete = async (d: Dashboard) => {
  // The charts made on a dashboard are its own and go with it.
  const own = catalogStore.visualizationLibrary.filter((v) => v.dashboard_id === d.id).length;
  const charts = own ? ` and the ${own === 1 ? "chart" : `${own} charts`} made on it` : "";
  try {
    await ElMessageBox.confirm(
      `Delete dashboard "${d.name}"${charts}? This cannot be undone.`,
      "Delete dashboard",
      { type: "warning", confirmButtonText: "Delete", cancelButtonText: "Cancel" },
    );
  } catch {
    return;
  }
  try {
    await store.deleteDashboard(d.id);
    if (own) catalogStore.loadVisualizationLibrary().catch(() => undefined);
    ElMessage.success(`Deleted "${d.name}"`);
  } catch {
    ElMessage.error(store.error ?? "Failed to delete");
  }
};
</script>

<style scoped>
.dash-library-ai-icon {
  margin-right: 4px;
  font-size: 15px;
  color: var(--color-ai-text);
}
.dash-library {
  display: flex;
  flex-direction: column;
  gap: 16px;
  padding: 16px 24px;
  height: 100%;
  overflow-y: auto;
}
.dash-library-header {
  display: flex;
  align-items: flex-end;
  justify-content: space-between;
  gap: 16px;
  flex-wrap: wrap;
}
.dash-library-header h2 {
  margin: 0 0 4px 0;
  font-size: 18px;
  font-weight: 600;
}
.dash-library-sub {
  margin: 0;
  font-size: 12px;
  color: var(--el-text-color-secondary);
}
.dash-library-actions {
  display: flex;
  align-items: center;
  gap: 8px;
}
.dash-library-search {
  width: 240px;
}
.dash-library-state {
  padding: 24px 0;
}
.dash-library-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
  gap: 16px;
}
</style>
