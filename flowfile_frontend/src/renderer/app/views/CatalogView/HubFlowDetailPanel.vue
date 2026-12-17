<template>
  <div class="hub-flow-bar" data-testid="hub-flow-detail">
    <p class="home" data-testid="hub-flow-home">{{ home }}</p>
    <div class="bar-actions">
      <p v-if="error" class="status error" data-testid="hub-flow-error">{{ error }}</p>
      <p v-else-if="!loading && versions.length === 0" class="status">No published version.</p>
      <el-select
        v-else
        v-model="selectedVersion"
        size="small"
        class="version-select"
        :loading="loading"
        :placeholder="loading ? 'Loading versions...' : 'Version'"
        data-testid="hub-flow-version"
      >
        <el-option
          v-for="version in versions"
          :key="version.version"
          :value="version.version"
          :label="versionLabel(version)"
          :data-testid="`hub-flow-version-${version.version}`"
        >
          <span class="option-label">{{ versionLabel(version) }}</span>
          <span v-if="version.message?.trim()" class="option-message">{{ version.message }}</span>
        </el-option>
      </el-select>
      <button
        class="btn btn-primary btn-sm"
        :disabled="selectedVersion === null"
        title="Opens your own copy of the picked version; publish it back from the designer"
        data-testid="hub-flow-open"
        @click="open()"
      >
        <i class="fa-solid fa-up-right-from-square"></i>
        Open in Designer
      </button>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref, watch } from "vue";
import { listHubFlowVersions, type HubFlowVersion } from "../../api/hubFlows.api";
import { authorLabel, publishedTime } from "../../features/designer/hubFlows";
import { detailOf } from "../../utils/apiDetail";
import { findNamespacePath, type FlowRegistration } from "../../types";
import { useCatalogStore } from "../../stores/catalog-store";
import { rootOf } from "./hubRows";

// A hub flow's line on its page: where it lives, a pick of its versions, and Open for the one picked.
const props = defineProps<{ flow: FlowRegistration }>();

const emit = defineEmits<{ (e: "open", version: number): void }>();
const catalogStore = useCatalogStore();

const versions = ref<HubFlowVersion[]>([]);
const selectedVersion = ref<number | null>(null);
const loading = ref(false);
const error = ref("");

const home = computed(() => {
  const ns = props.flow.namespace_id;
  const where = (ns != null && rootOf(catalogStore.tree, ns)?.place) || "the hub";
  const schema = ns != null ? findNamespacePath(catalogStore.tree, ns).join(".") : "";
  return schema ? `On ${where}, in ${schema}` : `On ${where}`;
});

let loadSeq = 0;

async function load(flowUuid: string | null | undefined) {
  const seq = ++loadSeq;
  versions.value = [];
  selectedVersion.value = null;
  error.value = "";
  loading.value = Boolean(flowUuid);
  if (!flowUuid) return;
  try {
    const listed = await listHubFlowVersions(flowUuid);
    // The panel serves every hub flow picked, so an answer for a flow no longer shown is dropped.
    if (seq !== loadSeq) return;
    versions.value = listed;
    selectedVersion.value = listed[0]?.version ?? null;
  } catch (err) {
    if (seq === loadSeq) error.value = detailOf(err, "Couldn't list the flow's versions.");
  } finally {
    if (seq === loadSeq) loading.value = false;
  }
}

watch(() => props.flow.flow_uuid, load, { immediate: true });

function versionLabel(version: HubFlowVersion): string {
  return `v${version.version} · ${authorLabel(version)} · ${publishedTime(version.published_at)}`;
}

function open() {
  if (selectedVersion.value !== null) emit("open", selectedVersion.value);
}
</script>

<style scoped>
.hub-flow-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-3);
  flex-wrap: wrap;
  margin-bottom: var(--spacing-4);
}

.home {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.bar-actions {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.version-select {
  width: 300px;
}

.status {
  margin: 0;
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
}

.status.error {
  color: var(--color-danger);
}

.option-message {
  margin-left: var(--spacing-3);
  color: var(--color-text-muted);
  font-size: var(--font-size-xs);
}
</style>
