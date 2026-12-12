<template>
  <div class="flow-picker">
    <div class="flow-picker-pane">
      <div class="pane-header">Namespace</div>
      <div v-if="treeLoading" class="pane-status">Loading namespaces...</div>
      <div v-else-if="treeError" class="pane-status error">{{ treeError }}</div>
      <div v-else class="pane-body">
        <namespace-tree-item
          v-for="node in tree"
          :key="node.id"
          :node="node"
          :selected-id="selectedNamespaceId"
          :initially-expanded="true"
          :save-places="savePlaces ? places : undefined"
          @select="handlePersonSelect"
        />
      </div>
    </div>
    <div class="flow-picker-pane">
      <div class="pane-header">Flows</div>
      <div v-if="!selectedNamespaceId" class="pane-status">
        Select a namespace to see its flows.
      </div>
      <div v-else-if="flowsLoading" class="pane-status">Loading flows...</div>
      <div v-else-if="flowsError" class="pane-status error">{{ flowsError }}</div>
      <div v-else-if="flows.length === 0" class="pane-status">
        This namespace has no registered flows.
      </div>
      <div v-else class="pane-body flow-list">
        <button
          v-for="flow in flows"
          :key="flow.id"
          type="button"
          class="flow-row"
          :class="{ selected: flow.id === modelValue }"
          @click="handleSelectFlow(flow)"
        >
          <i class="fa-regular fa-file-lines flow-icon"></i>
          <div class="flow-meta">
            <div class="flow-name">{{ flow.name }}</div>
            <div class="flow-path">{{ flow.flow_path }}</div>
          </div>
        </button>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref, watch, onMounted } from "vue";
import NamespaceTreeItem from "./NamespaceTreeItem.vue";
import { CatalogApi } from "../../../api";
import { filterSelectableNamespaces, findNamespacePath } from "../../../types";
import type { FlowRegistration, NamespaceTree, SavePlace } from "../../../types";
import { withoutHubRows } from "../../../views/CatalogView/hubRows";
import {
  byNamespace,
  findSchema,
  lastSchema,
  rememberSchema,
  startSchema,
  type PlaceMap,
} from "../savePlaces";

const props = defineProps<{
  modelValue: number | null;
  // When true, hide system-managed schemas so only "default" + user-created
  // namespaces are offered as a store target.
  hideSystemNamespaces?: boolean;
  // Read what each schema means for a saved flow (GET /catalog/save-places); the dialog then decides where to start.
  savePlaces?: boolean;
}>();

const emit = defineEmits<{
  (e: "update:modelValue", value: number | null): void;
  (e: "select-flow", payload: { flow: FlowRegistration; namespaceName: string | null }): void;
  (
    e: "select-namespace",
    payload: {
      namespaceId: number | null;
      namespaceName: string | null;
      namespacePath: string | null;
      place: SavePlace | null;
      // The schema's `can_write`: false where the person may not write it, absent where core does not say.
      canWrite?: boolean;
    },
  ): void;
  (e: "flows-loaded", flows: FlowRegistration[]): void;
  (e: "places-loaded", places: PlaceMap): void;
}>();

const tree = ref<NamespaceTree[]>([]);
const treeLoading = ref(false);
const treeError = ref<string | null>(null);

const selectedNamespaceId = ref<number | null>(null);
const flows = ref<FlowRegistration[]>([]);
const flowsLoading = ref(false);
const flowsError = ref<string | null>(null);

const places = ref<PlaceMap>(new Map());
// Set by a person's click in the tree, so the dialog's start never overrides it; cleared by each refresh.
const touched = ref(false);
let treeLoad: Promise<void> = Promise.resolve();
let placesLoad: Promise<void> = Promise.resolve();
// Counts the loads, so only the latest one writes the tree and the places.
let loadSeq = 0;

const findNamespaceName = (nodes: NamespaceTree[], targetId: number): string | null => {
  for (const node of nodes) {
    if (node.id === targetId) return node.name;
    if (node.children?.length) {
      const hit = findNamespaceName(node.children, targetId);
      if (hit) return hit;
    }
  }
  return null;
};

/**
 * Pick a sensible default namespace on mount so the "save as new" path has a
 * pre-filled target — mirrors ``CatalogNamespacePicker``'s default logic:
 * prefer ``General > Local Flows``, fall back to ``General > default``.
 */
const findDefaultNamespace = (nodes: NamespaceTree[]): NamespaceTree | null => {
  for (const node of nodes) {
    if (node.name === "General" && node.parent_id === null) {
      const local = node.children.find((c) => c.name === "Local Flows");
      if (local) return local;
      const def = node.children.find((c) => c.name === "default");
      if (def) return def;
    }
  }
  return null;
};

const loadTree = async (seq: number) => {
  treeLoading.value = true;
  treeError.value = null;
  try {
    const fetched = withoutHubRows(await CatalogApi.getNamespaceTree());
    if (seq !== loadSeq) return;
    tree.value = props.hideSystemNamespaces ? filterSelectableNamespaces(fetched) : fetched;
    if (!props.savePlaces && selectedNamespaceId.value === null) {
      const defaultNs = findDefaultNamespace(tree.value);
      if (defaultNs) {
        handleSelectNamespace(defaultNs.id);
      }
    }
  } catch (err: unknown) {
    if (seq !== loadSeq) return;
    console.error("Failed to load namespace tree", err);
    treeError.value = "Failed to load namespaces";
  } finally {
    if (seq === loadSeq) treeLoading.value = false;
  }
};

const loadPlaces = async (seq: number) => {
  if (!props.savePlaces) return;
  let answer: PlaceMap;
  try {
    answer = byNamespace(await CatalogApi.getSavePlaces());
  } catch {
    answer = new Map();
  }
  if (seq !== loadSeq) return;
  places.value = answer;
  emit("places-loaded", places.value);
};

// The tree is drawn as soon as it arrives; the places load beside it and never hold it.
const startLoads = () => {
  const seq = ++loadSeq;
  treeLoad = loadTree(seq);
  placesLoad = loadPlaces(seq);
  return treeLoad;
};

const loadFlows = async (namespaceId: number) => {
  flowsLoading.value = true;
  flowsError.value = null;
  try {
    const fetched = await CatalogApi.getFlows(namespaceId);
    // Hide ghost rows whose backing file was deleted — they can't be a valid
    // overwrite target and otherwise linger in the list after a rename.
    flows.value = fetched.filter((f) => f.file_exists);
    emit("flows-loaded", flows.value);
  } catch (err: unknown) {
    console.error("Failed to load catalog flows", err);
    flowsError.value = "Failed to load flows";
    flows.value = [];
    emit("flows-loaded", []);
  } finally {
    flowsLoading.value = false;
  }
};

const handleSelectNamespace = (namespaceId: number) => {
  selectedNamespaceId.value = namespaceId;
  // Changing namespace invalidates any previously picked flow.
  if (props.modelValue !== null) {
    emit("update:modelValue", null);
  }
  const path = findNamespacePath(tree.value, namespaceId);
  emit("select-namespace", {
    namespaceId,
    namespaceName: findNamespaceName(tree.value, namespaceId),
    namespacePath: path.length ? path.join(".") : null,
    place: places.value.get(namespaceId) ?? null,
    canWrite: findSchema(tree.value, namespaceId)?.can_write,
  });
  loadFlows(namespaceId);
};

const handlePersonSelect = (namespaceId: number) => {
  touched.value = true;
  rememberSchema(namespaceId);
  handleSelectNamespace(namespaceId);
};

const clearSelection = () => {
  selectedNamespaceId.value = null;
  flows.value = [];
  if (props.modelValue !== null) emit("update:modelValue", null);
  emit("select-namespace", {
    namespaceId: null,
    namespaceName: null,
    namespacePath: null,
    place: null,
  });
  emit("flows-loaded", []);
};

const handleSelectFlow = (flow: FlowRegistration) => {
  emit("update:modelValue", flow.id);
  const namespaceName =
    flow.namespace_id != null ? findNamespaceName(tree.value, flow.namespace_id) : null;
  emit("select-flow", { flow, namespaceName });
};

watch(
  () => props.modelValue,
  (newValue) => {
    // Clear namespace-level selection if the parent resets modelValue.
    if (newValue === null && flows.value.every((f) => f.id !== newValue)) {
      // intentionally no-op: namespace stays selected so the flow list is still visible.
    }
  },
);

onMounted(startLoads);

// Reload the namespace tree and the places, and re-fetch the selected namespace's flows; waits for the tree only.
const refresh = async () => {
  touched.value = false;
  await startLoads();
  if (selectedNamespaceId.value !== null) {
    await loadFlows(selectedNamespaceId.value);
  }
};

/** Resolves once the latest tree load has settled, whether it worked or not; the places may still be out. */
const treeReady = async (): Promise<void> => {
  await Promise.allSettled([treeLoad]);
};

/** Resolves once the latest tree and places loads have settled, whether they worked or not. */
const ready = async (): Promise<void> => {
  await Promise.allSettled([treeLoad, placesLoad]);
};

const holds = (namespaceId: number): boolean =>
  findNamespacePath(tree.value, namespaceId).length > 0;

/**
 * Select where the dialog starts (`startSchema`): the flow's own schema `own`, else the last schema used in the
 * session, else the preferred one, else General's default when not refused, else the first schema, refused or not, so
 * its refusal shows. `usable` leaves out schemas the person may not write. A schema the person picked themselves
 * stays. Answers the schema selected.
 */
const startAt = (own: number | null, usable?: (node: NamespaceTree) => boolean): number | null => {
  if (touched.value) return selectedNamespaceId.value;
  const id = startSchema({
    own,
    places: places.value,
    tree: tree.value,
    touched: false,
    last: lastSchema(),
    usable,
  });
  if (id === null) clearSelection();
  else handleSelectNamespace(id);
  return id;
};

/** Select a schema the tree offers, as a click on it does; false when the tree does not hold it. */
const selectNamespace = (namespaceId: number): boolean => {
  if (!findNamespacePath(tree.value, namespaceId).length) return false;
  handleSelectNamespace(namespaceId);
  return true;
};

const placeOf = (namespaceId: number | null): SavePlace | null =>
  namespaceId === null ? null : (places.value.get(namespaceId) ?? null);

defineExpose({
  reload: startLoads,
  refresh,
  selectNamespace,
  treeReady,
  ready,
  holds,
  startAt,
  placeOf,
});
</script>

<style scoped>
.flow-picker {
  display: flex;
  gap: var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background-color: var(--color-background-primary);
  overflow: hidden;
  min-height: 320px;
}

.flow-picker-pane {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  background-color: var(--color-background-primary);
}

.flow-picker-pane + .flow-picker-pane {
  border-left: 1px solid var(--color-border-light);
}

.pane-header {
  padding: var(--spacing-2) var(--spacing-3);
  font-size: var(--font-size-xs, 11px);
  font-weight: var(--font-weight-medium);
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--color-text-muted);
  border-bottom: 1px solid var(--color-border-light);
  background-color: var(--color-background-muted, #f9f9fb);
}

.pane-body {
  padding: var(--spacing-2);
  overflow-y: auto;
  max-height: 320px;
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.pane-status {
  padding: var(--spacing-3);
  text-align: center;
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
}

.pane-status.error {
  color: var(--color-danger, #e53935);
}

.flow-list {
  gap: var(--spacing-1);
}

.flow-row {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2);
  border: 1px solid transparent;
  border-radius: var(--border-radius-sm);
  background: transparent;
  text-align: left;
  cursor: pointer;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  transition: background-color var(--transition-fast);
}

.flow-row:hover {
  background-color: var(--color-background-tertiary);
}

.flow-row.selected {
  background-color: var(--color-accent-subtle, #e8f0fe);
  border-color: var(--color-accent, #1976d2);
  color: var(--color-accent, #1976d2);
  font-weight: var(--font-weight-medium);
}

.flow-icon {
  font-size: 13px;
  color: var(--color-text-secondary);
  flex-shrink: 0;
}

.flow-row.selected .flow-icon {
  color: var(--color-accent, #1976d2);
}

.flow-meta {
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.flow-name {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.flow-path {
  font-size: var(--font-size-xs, 11px);
  color: var(--color-text-muted);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  font-family: var(--font-family-mono);
}
</style>
