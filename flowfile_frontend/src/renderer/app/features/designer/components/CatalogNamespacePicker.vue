<template>
  <!-- TODO(ux): collapse branches by default; only auto-expand the branch
       containing the selected default namespace. Currently every branch is
       expanded, which becomes unwieldy for non-trivial catalogs.
       TODO(ux): replace string-based default lookup ('General'/'Local
       Flows') with a backend is_default boolean flag on CatalogNamespace —
       the current approach silently breaks if namespaces are renamed. -->
  <div class="namespace-picker">
    <div v-if="loading" class="ns-loading">Loading namespaces...</div>
    <div v-else-if="error" class="ns-error">{{ error }}</div>
    <div v-else class="ns-tree">
      <namespace-tree-item
        v-for="node in tree"
        :key="node.id"
        :node="node"
        :selected-id="selectedId"
        :initially-expanded="true"
        :writable-only="writableOnly"
        :save-places="placesShown ? places : undefined"
        @select="handlePersonSelect"
      />
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref, onMounted, watch } from "vue";
import NamespaceTreeItem from "./NamespaceTreeItem.vue";
import { CatalogApi } from "../../../api";
import {
  filterSelectableNamespaces,
  findDefaultSaveNamespace,
  findNamespacePath,
} from "../../../types";
import type { NamespaceTree, SavePlace } from "../../../types";
import {
  byNamespace,
  lastSchema,
  rememberSchema,
  schemaRefusal,
  startSchema,
  type PlaceMap,
} from "../savePlaces";
import { useWritableNamespaces } from "../../../composables/useWritableNamespaces";
import { isHubRow, isOffered, withoutHubRows } from "../../../views/CatalogView/hubRows";

const { isWritableNamespace } = useWritableNamespaces();

const props = defineProps<{
  modelValue: number | null;
  // When true, hide system-managed schemas (e.g. Unnamed/Local Flows) so only
  // "default" + user-created namespaces are offered as a store target.
  hideSystemNamespaces?: boolean;
  // Save-target mode: disable read-only (use-grant) schemas and skip them for
  // the default selection. Leave unset for browse/read use (Open dialog).
  writableOnly?: boolean;
  // The connected hub's namespaces instead of this machine's, each with the negative of its hub id.
  hub?: boolean;
  // Read what each schema means for a saved flow and start where a new flow should go; only with `writableOnly`,
  // never for a hub's tree.
  savePlaces?: boolean;
}>();

const emit = defineEmits<{
  (e: "update:modelValue", value: number | null): void;
  (e: "select", namespaceId: number): void;
}>();

const tree = ref<NamespaceTree[]>([]);
const loading = ref(false);
const error = ref<string | null>(null);
const selectedId = ref<number | null>(props.modelValue);
const placesShown = computed(() => Boolean(props.savePlaces && props.writableOnly && !props.hub));
const places = ref<PlaceMap>(new Map());
// Set by a person's click, so a reload's start never overrides it; cleared by each reload.
const touched = ref(false);
let loads: Promise<unknown> = Promise.resolve();

watch(
  () => props.modelValue,
  (newValue) => {
    selectedId.value = newValue;
  },
);

const loadTree = async () => {
  loading.value = true;
  error.value = null;
  try {
    const whole = await CatalogApi.getNamespaceTree();
    // A save target is this machine's catalog; the Open dialog browses the hub's beside it.
    const fetched = props.hub
      ? whole.filter(isHubRow)
      : props.writableOnly
        ? withoutHubRows(whole)
        : whole.filter(isOffered);
    tree.value = props.hideSystemNamespaces ? filterSelectableNamespaces(fetched) : fetched;
    // Auto-select the most appropriate "General" child when nothing is selected.
    if (selectedId.value === null && !props.hub && !placesShown.value) {
      const defaultNs = findDefaultSaveNamespace(
        tree.value,
        (c) => !props.writableOnly || isWritableNamespace(c),
      );
      if (defaultNs) {
        selectedId.value = defaultNs.id;
        emit("update:modelValue", defaultNs.id);
        emit("select", defaultNs.id);
      }
    }
  } catch (err: any) {
    console.error("Failed to load namespace tree", err);
    error.value = "Failed to load namespaces";
  } finally {
    loading.value = false;
  }
};

const loadPlaces = async () => {
  if (!placesShown.value) return;
  try {
    places.value = byNamespace(await CatalogApi.getSavePlaces());
  } catch {
    places.value = new Map();
  }
};

const handleSelect = (namespaceId: number) => {
  selectedId.value = namespaceId;
  emit("update:modelValue", namespaceId);
  emit("select", namespaceId);
};

const handlePersonSelect = (namespaceId: number) => {
  touched.value = true;
  if (placesShown.value) rememberSchema(namespaceId);
  handleSelect(namespaceId);
};

/** Keep the current selection through this load's start, as a person's click in the tree does. */
const keepSelection = () => {
  touched.value = true;
};

/**
 * Where a new flow starts (`startSchema`): the last schema used in the session, else the preferred one, else General's
 * default when not refused, else the first schema, refused or not, so its refusal shows.
 */
const applyStart = () => {
  if (!placesShown.value || touched.value) return;
  const id = startSchema({
    own: null,
    places: places.value,
    tree: tree.value,
    touched: false,
    last: lastSchema(),
    usable: (node) => isWritableNamespace(node),
  });
  if (id !== null) handleSelect(id);
  else if (selectedId.value !== null) {
    selectedId.value = null;
    emit("update:modelValue", null);
  }
};

const load = async () => {
  touched.value = false;
  loads = Promise.allSettled([loadTree(), loadPlaces()]);
  await loads;
  applyStart();
};

/** Resolves once the latest tree and places loads have settled. */
const ready = async (): Promise<void> => {
  await loads;
};

const placeOf = (id: number | null): SavePlace | null =>
  id === null ? null : (places.value.get(id) ?? null);

/** Why a new flow cannot be saved in the schema `id` (`schemaRefusal`); null outside a save dialog's places. */
const refusalOf = (id: number | null): string | null =>
  placesShown.value ? schemaRefusal(tree.value, places.value, id) : null;

// Dotted ancestry label for a namespace (e.g. "General.default"), used to
// build catalog references like "General.default.my_flow" for the recents list.
const getNamespacePath = (id: number | null): string | null => {
  if (id === null) return null;
  const path = findNamespacePath(tree.value, id);
  return path.length ? path.join(".") : null;
};

// The hub's own id of a namespace in the tree, which the hub's routes take; null for none or a local row.
const hubIdOf = (id: number | null): number | null => (id !== null && id < 0 ? -id : null);

onMounted(() => {
  void load();
});

defineExpose({
  reload: load,
  getNamespacePath,
  hubIdOf,
  placeOf,
  refusalOf,
  ready,
  keepSelection,
});
</script>

<style scoped>
.namespace-picker {
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background-color: var(--color-background-primary);
  padding: var(--spacing-2);
  max-height: 320px;
  overflow-y: auto;
  font-family: var(--font-family-base);
}

.ns-loading,
.ns-error {
  padding: var(--spacing-3);
  text-align: center;
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
}

.ns-error {
  color: var(--color-danger, #e53935);
}

.ns-tree {
  display: flex;
  flex-direction: column;
  gap: 2px;
}
</style>
