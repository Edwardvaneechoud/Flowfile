<template>
  <!-- TODO(ux): non-selectable group rows (level 0) should visually differ
       from selectable schemas (level 1); users currently click them
       expecting selection and nothing happens. -->
  <div class="ns-tree-item">
    <div
      class="ns-row"
      :class="{ selected: selectedId === node.id, selectable: isSelectable, disabled: isReadOnly }"
      :title="readOnlyTitle"
      @click="handleRowClick"
    >
      <i
        v-if="node.children && node.children.length > 0"
        :class="expanded ? 'fa-solid fa-chevron-down' : 'fa-solid fa-chevron-right'"
        class="chevron"
        @click.stop="toggle"
      ></i>
      <span v-else class="chevron-placeholder"></span>
      <span
        class="ns-label"
        :class="{ refused: refusal !== null }"
        :title="isReadOnly ? undefined : (refusal ?? undefined)"
      >
        <i
          :class="node.level === 0 ? 'fa-solid fa-box-archive' : 'fa-solid fa-layer-group'"
          class="ns-icon"
        ></i>
        <span class="ns-name">{{ node.name }}</span>
        <span v-if="place?.label" class="ns-tag" data-testid="ns-place-label">{{
          place.label
        }}</span>
        <i v-if="isReadOnly || refusal !== null" class="fa-solid fa-lock ns-lock"></i>
      </span>
    </div>
    <div v-if="expanded && node.children && node.children.length > 0" class="ns-children">
      <namespace-tree-item
        v-for="child in node.children"
        :key="child.id"
        :node="child"
        :selected-id="selectedId"
        :initially-expanded="initiallyExpanded"
        :writable-only="writableOnly"
        :inherited-access="node.access ?? inheritedAccess"
        :save-places="savePlaces"
        @select="$emit('select', $event)"
      />
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from "vue";
import type { NamespaceTree, SavePlace } from "../../../types";
import type { AccessInfo } from "../../../types/sharing.types";
import { useWritableNamespaces } from "../../../composables/useWritableNamespaces";
import { refusalOf } from "../savePlaces";

const props = defineProps<{
  node: NamespaceTree;
  selectedId: number | null;
  initiallyExpanded?: boolean;
  // Save-target mode: grey out and block selecting read-only (use-grant) schemas.
  // Leave unset for browse/read pickers (Open dialog) — a use grant is a valid read target.
  writableOnly?: boolean;
  // Parent namespace's access stamp: the backend stamps direct grants only, so an
  // unstamped schema inherits its catalog's grant level.
  inheritedAccess?: AccessInfo | null;
  // What each schema means for a saved flow, by id: a label beside the name, and a refused schema (its place's refusal,
  // or `can_write: false`) drawn muted with a lock and the refusal as its title. It stays selectable, so the dialog can
  // show why.
  savePlaces?: Map<number, SavePlace>;
}>();

const emit = defineEmits<{
  (e: "select", namespaceId: number): void;
}>();

const { isWritableNamespace } = useWritableNamespaces();

const expanded = ref(props.initiallyExpanded ?? false);

// In save-target mode, read-only schemas stay visible so the hierarchy is
// legible, but are greyed out and not selectable.
const isReadOnly = computed(
  () =>
    (props.writableOnly ?? false) &&
    props.node.level === 1 &&
    !isWritableNamespace({
      access: props.node.access ?? props.inheritedAccess,
      source: props.node.source,
      can_write: props.node.can_write,
    }),
);
// Why a greyed schema cannot be picked: a use grant needs manage, otherwise the catalog marks it not writable.
const readOnlyTitle = computed(() => {
  if (!isReadOnly.value) return undefined;
  const access = props.node.access ?? props.inheritedAccess;
  return access && !access.is_owner && access.access_level === "use"
    ? "Read-only — you need edit (manage) access to save here"
    : "You cannot save in this schema. Pick another one.";
});
// Only a schema is picked: a flow or table lives in a schema, and a catalog row opens and closes.
const isSelectable = computed(() => props.node.level === 1 && !isReadOnly.value);

const place = computed(() => props.savePlaces?.get(props.node.id) ?? null);
// Only in a save dialog (`savePlaces` given): a schema the person may not write is refused as a refused place is.
const refusal = computed(() =>
  props.savePlaces && props.node.level === 1 ? refusalOf(props.node, place.value) : null,
);

const toggle = () => {
  expanded.value = !expanded.value;
};

const handleRowClick = () => {
  if (isSelectable.value) {
    emit("select", props.node.id);
  } else if (props.node.level !== 1) {
    toggle();
  }
};
</script>

<style scoped>
.ns-tree-item {
  display: flex;
  flex-direction: column;
}

.ns-row {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: 6px var(--spacing-2);
  border-radius: var(--border-radius-sm);
  cursor: pointer;
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  transition: background-color var(--transition-fast);
}

.ns-row.selectable:hover {
  background-color: var(--color-background-tertiary);
}

.ns-row.disabled {
  opacity: 0.55;
  cursor: not-allowed;
}

.ns-lock {
  font-size: 10px;
  color: var(--color-text-muted);
}

.ns-label {
  flex: 1;
  min-width: 0;
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.ns-label.refused .ns-name,
.ns-label.refused .ns-icon {
  color: var(--color-text-muted);
}

.ns-tag {
  flex-shrink: 0;
  padding: 0 6px;
  border-radius: var(--border-radius-sm);
  font-size: var(--font-size-xs, 11px);
  color: var(--color-accent, #1976d2);
  background-color: var(--color-accent-subtle, #e8f0fe);
}

.ns-row.selected {
  background-color: var(--color-accent-subtle, #e8f0fe);
  color: var(--color-accent, #1976d2);
  font-weight: var(--font-weight-medium);
}

.chevron,
.chevron-placeholder {
  width: 12px;
  text-align: center;
  font-size: 10px;
  color: var(--color-text-muted);
}

.chevron {
  cursor: pointer;
}

.ns-icon {
  font-size: 12px;
  color: var(--color-text-secondary);
}

.ns-row.selected .ns-icon {
  color: var(--color-accent, #1976d2);
}

.ns-name {
  flex: 1;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.ns-children {
  margin-left: var(--spacing-4);
  display: flex;
  flex-direction: column;
  gap: 2px;
}
</style>
