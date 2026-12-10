<script setup lang="ts">
// "Add a table" in the dock, and the table an answer card asks for: a searchable list of the catalog
// tables the person may read, each named catalog.schema.table. A pick adds the table and keeps the
// list open for the next.
import { computed, onMounted, ref } from "vue";
import type { AskTable } from "../../stores/assistant-ask-store";
import { useCatalogStore } from "../../stores/catalog-store";
import type { CatalogTable } from "../../types";
import { isHubRow } from "../../views/CatalogView/hubRows";
import { pickerOrder } from "./answerCard";

const props = withDefaults(
  defineProps<{
    takenIds: number[];
    full: boolean;
    maxSources: number;
    // The Done link that closes the list; Escape closes it either way.
    showDone?: boolean;
    autofocus?: boolean;
    // Something is being answered, so no row can be picked.
    disabled?: boolean;
    // The schemas whose tables are listed first.
    firstSchemaIds?: number[];
    // The search field's name, which tells this list from another one shown at the same time.
    label?: string;
  }>(),
  {
    showDone: true,
    autofocus: true,
    disabled: false,
    firstSchemaIds: () => [],
    label: "Find a table",
  },
);
const emit = defineEmits<{
  (e: "pick", table: AskTable): void;
  (e: "close"): void;
}>();

// Rows shown at once; typing narrows the rest.
const SHOWN = 50;

const catalogStore = useCatalogStore();
const query = ref("");
const loading = ref(false);
const searchInput = ref<HTMLInputElement | null>(null);

onMounted(async () => {
  if (props.autofocus) searchInput.value?.focus();
  if (catalogStore.allTables.length > 0) return;
  loading.value = true;
  try {
    await catalogStore.loadAllTables();
  } finally {
    loading.value = false;
  }
});

const nameOf = (table: CatalogTable): string =>
  table.qualified_name ?? table.full_table_name ?? table.name;

// A hub's rows are read by that hub, so the ask on this machine cannot take them.
const tables = computed(() =>
  pickerOrder(
    catalogStore.allTables
      .filter((table) => !isHubRow(table))
      .map((table) => ({ table, name: nameOf(table), schemaId: table.namespace_id })),
    props.firstSchemaIds,
  ),
);

const matching = computed(() => {
  const words = query.value.trim().toLowerCase().split(/\s+/).filter(Boolean);
  return tables.value.filter(({ name }) => words.every((w) => name.toLowerCase().includes(w)));
});
const shown = computed(() => matching.value.slice(0, SHOWN));
const hidden = computed(() => matching.value.length - shown.value.length);

const virtual = (table: CatalogTable): boolean => table.table_type === "virtual";

const unpickable = (table: CatalogTable): boolean =>
  props.disabled || props.full || virtual(table) || props.takenIds.includes(table.id);

const pick = (table: CatalogTable, name: string): void => {
  if (unpickable(table)) return;
  emit("pick", { key: `picked:table:${table.id}`, id: table.id, label: name });
};

const onKeydown = (event: KeyboardEvent): void => {
  if (event.key === "Escape") {
    event.stopPropagation();
    emit("close");
  }
};
</script>

<template>
  <div class="ask-table-picker" data-testid="ask-table-picker" @keydown="onKeydown">
    <div class="ask-table-picker__head">
      <input
        ref="searchInput"
        v-model="query"
        type="search"
        class="assistant-field ask-table-picker__search"
        :placeholder="label"
        :aria-label="label"
        data-testid="ask-table-search"
      />
      <button
        v-if="showDone"
        type="button"
        class="assistant-link"
        data-testid="ask-table-done"
        @click="emit('close')"
      >
        Done
      </button>
    </div>
    <p v-if="full" class="assistant-status">At most {{ maxSources }} files and tables.</p>
    <p v-if="loading" class="assistant-status">Loading the catalog…</p>
    <p v-else-if="tables.length === 0" class="assistant-status">No tables you can read.</p>
    <p v-else-if="matching.length === 0" class="assistant-status">No table matches.</p>
    <ul v-else class="ask-table-picker__list">
      <li v-for="{ table, name } in shown" :key="table.id">
        <button
          type="button"
          class="ask-table-picker__row"
          :disabled="unpickable(table)"
          :title="virtual(table) ? 'The assistant does not read virtual tables.' : name"
          data-testid="ask-table-option"
          @click="pick(table, name)"
        >
          <i class="fa-solid fa-table" aria-hidden="true"></i>
          <span class="ask-table-picker__name">{{ name }}</span>
          <span v-if="takenIds.includes(table.id)" class="ask-table-picker__added">Added</span>
        </button>
      </li>
    </ul>
    <p v-if="hidden > 0" class="assistant-status">{{ hidden }} more. Type to narrow.</p>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.ask-table-picker {
  display: flex;
  flex-basis: 100%;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
}

.ask-table-picker__head {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.ask-table-picker__search {
  flex: 1;
  min-width: 0;
}

.ask-table-picker__list {
  max-height: 200px;
  margin: 0;
  padding: 0;
  overflow-y: auto;
  list-style: none;
}

.ask-table-picker__row {
  display: flex;
  align-items: center;
  gap: var(--spacing-1-5);
  width: 100%;
  padding: var(--spacing-1) var(--spacing-1-5);
  border: none;
  border-radius: var(--border-radius-sm);
  background: transparent;
  color: var(--color-text-primary);
  font: inherit;
  font-size: var(--font-size-sm);
  text-align: left;
  cursor: pointer;
}

.ask-table-picker__row:hover:not(:disabled),
.ask-table-picker__row:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.ask-table-picker__row:disabled {
  color: var(--color-text-tertiary);
  cursor: default;
}

.ask-table-picker__row i {
  color: var(--color-text-tertiary);
}

.ask-table-picker__name {
  flex: 1;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ask-table-picker__added {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}
</style>
