<template>
  <section v-if="flows.length" class="namespace-flows" data-testid="namespace-flows">
    <h3 class="group-title">Flows</h3>
    <ul class="list">
      <li v-for="{ flow, schema } in shown" :key="flow.id">
        <button
          type="button"
          class="box flow-row"
          data-testid="namespace-flow"
          @click="emit('view-flow', flow.id)"
        >
          <i class="fa-solid fa-diagram-project flow-row__icon" aria-hidden="true"></i>
          <span class="flow-row__text">
            <span class="flow-row__line">
              <span class="name">{{ flow.name }}</span>
              <span v-if="schema" class="hint">{{ schema }}</span>
            </span>
            <span
              v-if="flow.summary"
              class="hint flow-row__summary"
              data-testid="namespace-flow-summary"
              >{{ flow.summary }}</span
            >
          </span>
        </button>
      </li>
    </ul>
    <button
      v-if="shown.length < flows.length"
      type="button"
      class="btn btn-ghost btn-sm show-all"
      data-testid="namespace-flows-all"
      @click="all = true"
    >
      Show all {{ flows.length }} flows
    </button>
  </section>
</template>

<script setup lang="ts">
/** The flows of a catalog, or of one schema, each with the summary of its description. */
import { computed, ref, watch } from "vue";
import { SYSTEM_NAMESPACE_NAMES } from "../../types/catalog.types";
import type { FlowRegistration, NamespaceTree } from "../../types/catalog.types";

const FIRST = 8;

const props = defineProps<{ namespace: NamespaceTree }>();
const emit = defineEmits<{ "view-flow": [flowId: number] }>();

const all = ref(false);
watch(
  () => props.namespace.id,
  () => {
    all.value = false;
  },
);

// A flow whose file is gone stays out, as in the tree; core also lists a schema's flows on its catalog.
const flows = computed(() => {
  const rows = new Map<number, { flow: FlowRegistration; schema: string | null }>();
  const add = (node: NamespaceTree, schema: string | null) => {
    for (const flow of node.flows) {
      if (flow.file_exists && !rows.has(flow.id)) rows.set(flow.id, { flow, schema });
    }
  };
  // The schemas Flowfile fills by itself come last.
  const system = (node: NamespaceTree) => Number(SYSTEM_NAMESPACE_NAMES.has(node.name));
  const schemas = [...props.namespace.children].sort((a, b) => system(a) - system(b));
  for (const schema of schemas) add(schema, schema.name);
  add(props.namespace, null);
  return [...rows.values()];
});
const shown = computed(() => (all.value ? flows.value : flows.value.slice(0, FIRST)));
</script>

<style scoped src="./semantic/semantic.css"></style>

<style scoped>
.namespace-flows {
  margin-top: var(--spacing-6);
}

.flow-row {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-3);
  width: 100%;
  padding: var(--spacing-2) var(--spacing-4);
  color: var(--color-text-primary);
  font: inherit;
  text-align: left;
  cursor: pointer;
}

.flow-row:hover {
  background: var(--color-background-hover);
}

.flow-row:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: 1px;
}

.flow-row__icon {
  margin-top: 3px;
  color: var(--color-text-muted);
}

.flow-row__text {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-width: 0;
}

.flow-row__line {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 0 var(--spacing-2);
}

.flow-row__summary {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.show-all {
  margin-top: var(--spacing-2);
}
</style>
