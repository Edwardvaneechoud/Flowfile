<template>
  <!-- TODO(ux): add role='tablist' / role='tab' / aria-selected to the
       sidebar tab buttons. Same applies to SaveDialog/OpenDialog. -->
  <el-dialog
    v-model="isVisible"
    title="Create Flow"
    width="70%"
    :close-on-click-modal="false"
    custom-class="high-z-index-dialog"
  >
    <div class="create-dialog-body">
      <aside class="create-dialog-sidebar">
        <button
          class="sidebar-btn"
          :class="{ active: createMode === 'file' }"
          @click="createMode = 'file'"
        >
          <i class="fa-solid fa-folder"></i>
          <span>{{ fileTabLabel(isMultiUser) }}</span>
        </button>
        <button
          v-if="ownCatalogOffered"
          class="sidebar-btn"
          :class="{ active: createMode === 'catalog' }"
          @click="createMode = 'catalog'"
        >
          <i class="fa-solid fa-book"></i>
          <span>Catalog</span>
        </button>
      </aside>

      <section class="create-dialog-main">
        <!-- File System tab -->
        <div v-show="createMode === 'file'" class="create-panel">
          <file-browser
            :allowed-file-types="ALLOWED_SAVE_EXTENSIONS"
            mode="create"
            context="flows"
            :is-visible="isVisible && createMode === 'file'"
            dense
            @create-file="handleCreateAtPath"
            @overwrite-file="handleCreateAtPath"
          />
          <catalog-register-row
            v-if="registersFromFileTab"
            ref="filePicker"
            v-model="registerInCatalog"
            v-model:namespace-id="selectedNamespaceId"
            @picked="catalogPicker?.keepSelection()"
          />
          <span v-else-if="!ownCatalogOffered" class="form-hint" data-testid="own-catalog-note">
            {{ OWN_CATALOG_NOT_OFFERED }}
          </span>
          <span v-else class="form-hint" data-testid="workspace-file-note">
            {{ projectName ? projectFileNote(projectName) : WORKSPACE_FILE_NOTE }}
          </span>
        </div>

        <!-- Catalog tab -->
        <div v-show="createMode === 'catalog'" class="create-panel">
          <div class="catalog-create-form">
            <div class="form-group">
              <label>Flow name</label>
              <el-input
                v-model="catalogFlowName"
                placeholder="my_flow"
                data-tutorial="create-catalog-name"
              />
              <span class="form-hint"
                >File will be created as <code>{{ catalogFilePath }}</code></span
              >
            </div>
            <div class="form-group">
              <label>Namespace</label>
              <catalog-namespace-picker
                ref="catalogPicker"
                v-model="selectedNamespaceId"
                :hide-system-namespaces="true"
                :writable-only="true"
                :save-places="true"
              />
              <span
                v-if="selectedRefusal"
                class="form-hint place-refusal"
                data-testid="create-dialog-place-refusal"
              >
                {{ selectedRefusal }}
              </span>
              <span
                v-else-if="selectedPlace?.note"
                class="form-hint"
                data-testid="create-dialog-place-note"
              >
                {{ selectedPlace.note }}
              </span>
            </div>
          </div>
        </div>
      </section>
    </div>
    <template #footer>
      <div class="dialog-footer">
        <el-button @click="isVisible = false">Cancel</el-button>
        <el-button
          v-if="createMode === 'catalog'"
          type="primary"
          :disabled="!canCreateInCatalog"
          @click="handleCreateInCatalog"
        >
          Create in Catalog
        </el-button>
      </div>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { ref, watch, computed } from "vue";
import { ElMessage } from "element-plus";
import FileBrowser from "../../../components/common/FileBrowser/fileBrowser.vue";
import { createFlow } from "../../../components/nodes/nodeLogic";
import { getCatalogFlowsDirectory } from "../../../api/file.api";
import { ALLOWED_SAVE_EXTENSIONS } from "../../../components/common/FileBrowser/constants";
import { basenameNoExt } from "../../../composables/useRecentFlows";
import CatalogNamespacePicker from "./CatalogNamespacePicker.vue";
import CatalogRegisterRow from "./CatalogRegisterRow.vue";
import { useOwnCatalog } from "../../../composables/useOwnCatalog";
import { OWN_CATALOG_NOT_OFFERED } from "../../../views/CatalogView/hubRows";
import {
  fileTabLabel,
  fileTabRegisters,
  projectFileNote,
  WORKSPACE_FILE_NOTE,
} from "../../../components/common/FileBrowser/workspaceRoots";
import { useMultiUser } from "../../../composables/useMultiUser";
import { useProjectStore } from "../../../stores/project-store";
import { rememberSchema } from "../savePlaces";

const { isMultiUser } = useMultiUser();
const projectStore = useProjectStore();

const props = defineProps({
  visible: {
    type: Boolean,
    default: false,
  },
});

const emit = defineEmits(["create-complete", "create-cancelled", "update:visible"]);

const isVisible = ref(props.visible);

const createMode = ref<"file" | "catalog">("file");
// Where this Flowfile's own catalog takes no flows a new flow is a file only.
const { ownCatalogOffered, refreshOwnCatalog } = useOwnCatalog();
const registersFromFileTab = computed(() =>
  fileTabRegisters(isMultiUser.value, ownCatalogOffered.value),
);
// With a project open, a flow the file tab makes is in none of its versions, so the dialog opens on the Catalog tab.
const projectName = computed(() =>
  ownCatalogOffered.value && !registersFromFileTab.value
    ? (projectStore.activeProject?.name ?? null)
    : null,
);

// Catalog options
const registerInCatalog = ref(true);
const selectedNamespaceId = ref<number | null>(null);
const catalogFlowName = ref("");
const catalogFlowsDir = ref("");
const filePicker = ref<InstanceType<typeof CatalogRegisterRow> | null>(null);
const catalogPicker = ref<InstanceType<typeof CatalogNamespacePicker> | null>(null);
const selectedPlace = computed(
  () => catalogPicker.value?.placeOf(selectedNamespaceId.value) ?? null,
);
// Why a new flow cannot be made in the picked schema: its place's refusal, else that the person may not write it.
const selectedRefusal = computed(
  () => catalogPicker.value?.refusalOf(selectedNamespaceId.value) ?? null,
);

// Dotted catalog reference ("General.default.my_flow") for the recents list;
// undefined when the namespace path can't be resolved.
const catalogRefFor = (flowName: string): string | undefined => {
  const picker = catalogPicker.value ?? filePicker.value;
  const nsPath = picker?.getNamespacePath(selectedNamespaceId.value);
  return nsPath ? `${nsPath}.${flowName}` : undefined;
};

watch(
  () => props.visible,
  (newValue) => {
    isVisible.value = newValue;
  },
);

watch(isVisible, async (newValue) => {
  if (newValue !== props.visible) {
    emit("update:visible", newValue);
  }
  if (!newValue) {
    emit("create-cancelled");
    return;
  }
  if (!(await refreshOwnCatalog())) createMode.value = "file";
  else if (projectName.value) createMode.value = "catalog";
  // The picker keeps its tree between opens; read it again so a new flow starts where it should.
  void catalogPicker.value?.reload();
  try {
    catalogFlowsDir.value = await getCatalogFlowsDirectory();
  } catch (error) {
    console.error("Error fetching catalog flows directory:", error);
  }
});

const isValidSaveExtension = (filePath: string): boolean => {
  const name = filePath.toLowerCase();
  return ALLOWED_SAVE_EXTENSIONS.some((ext) => name.endsWith(`.${ext}`));
};

const handleCreateAtPath = async (flowPath: string) => {
  if (flowPath.toLowerCase().endsWith(".flowfile")) {
    ElMessage.error({
      message: "The .flowfile format is deprecated. Please use .yaml or .yml instead.",
      duration: 5000,
    });
    return;
  }
  if (!isValidSaveExtension(flowPath)) {
    ElMessage.error({
      message: "Invalid file extension. Please use .yaml or .yml",
      duration: 5000,
    });
    return;
  }

  try {
    // Unchecking must actually opt out: a null namespace_id alone still routes
    // into auto-registration on the backend.
    const registers = registerInCatalog.value && registersFromFileTab.value;
    const namespaceId = registers ? selectedNamespaceId.value : null;
    const newFlowId = await createFlow(flowPath, null, namespaceId, registers);
    if (registers && namespaceId !== null) rememberSchema(namespaceId);
    ElMessage.success("Flow created");
    isVisible.value = false;
    const catalogRef =
      registers && selectedNamespaceId.value !== null
        ? catalogRefFor(basenameNoExt(flowPath))
        : undefined;
    emit("create-complete", newFlowId, catalogRef);
  } catch (error: any) {
    console.error("Error creating flow:", error);
    ElMessage.error({
      message: error?.response?.data?.detail || error?.message || "Failed to create flow",
      duration: 5000,
    });
  }
};

const catalogFilePath = computed(() => {
  const dir = catalogFlowsDir.value || "~/.flowfile/flows";
  const name = catalogFlowName.value.trim() || "flow";
  const sep = dir.includes("\\") ? "\\" : "/";
  const hasExt = /\.(yaml|yml|json)$/i.test(name);
  return `${dir}${sep}${name}${hasExt ? "" : ".yaml"}`;
});

const canCreateInCatalog = computed(() => {
  if (selectedRefusal.value) return false;
  return catalogFlowName.value.trim().length > 0 && selectedNamespaceId.value !== null;
});

const handleCreateInCatalog = async () => {
  if (!canCreateInCatalog.value) return;
  try {
    const newFlowId = await createFlow(catalogFilePath.value, null, selectedNamespaceId.value);
    rememberSchema(selectedNamespaceId.value);
    ElMessage.success("Flow created and registered in catalog");
    isVisible.value = false;
    const catalogRef = catalogRefFor(basenameNoExt(catalogFlowName.value.trim()));
    // Reset catalog name so the next invocation starts clean
    catalogFlowName.value = "";
    emit("create-complete", newFlowId, catalogRef);
  } catch (error: any) {
    console.error("Error creating flow in catalog:", error);
    ElMessage.error({
      message: error?.response?.data?.detail || error?.message || "Failed to create flow",
      duration: 5000,
    });
  }
};

defineExpose({
  open: () => {
    isVisible.value = true;
  },
  close: () => {
    isVisible.value = false;
  },
});
</script>

<style scoped>
.create-dialog-body {
  display: flex;
  min-height: 420px;
  gap: var(--spacing-4);
}

.create-dialog-sidebar {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  width: 160px;
  padding-right: var(--spacing-3);
  border-right: 1px solid var(--color-border-light);
  flex-shrink: 0;
}

.sidebar-btn {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  background: transparent;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  text-align: left;
  cursor: pointer;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  transition: all var(--transition-fast);
}

.sidebar-btn:hover {
  background-color: var(--color-background-tertiary);
}

.sidebar-btn.active {
  background-color: var(--color-accent-subtle, #e8f0fe);
  border-color: var(--color-accent, #1976d2);
  color: var(--color-accent, #1976d2);
  font-weight: var(--font-weight-medium);
}

.sidebar-btn i {
  width: 16px;
  text-align: center;
}

.create-dialog-main {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.create-panel {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
}

/* Cap the browser (default 70vh) so the one-line register row below it stays
   visible without scrolling the dialog. */
.create-panel :deep(.file-browser) {
  height: 52vh;
}

.catalog-create-form {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
  padding: var(--spacing-2);
}

.dialog-footer {
  display: flex;
  justify-content: flex-end;
  gap: var(--spacing-2);
}

.form-group {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.form-group label {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.form-hint {
  font-size: var(--font-size-xs, 11px);
  color: var(--color-text-muted, #999);
}

.place-refusal {
  color: var(--color-warning, #c77700);
}

.form-hint code {
  background-color: var(--color-background-tertiary);
  padding: 1px var(--spacing-1);
  border-radius: var(--border-radius-sm);
  font-family: var(--font-family-mono);
}
</style>
