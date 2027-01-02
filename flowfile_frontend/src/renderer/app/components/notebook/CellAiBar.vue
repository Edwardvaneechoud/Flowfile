<script setup lang="ts">
// The AI bar under a notebook cell's code, shown while the cell's presentation has it open.
import { computed, nextTick } from "vue";
import CodeHelpBar from "../../features/ai/code/CodeHelpBar.vue";
import type { CodeHelpContext } from "../../features/ai/code/codeHelp";
import { cellPresentation, closeCellAi, takeCellAiStart } from "./cellPresentation";
import { getCellView } from "./editorViews";

const props = defineProps<{
  ownerId: string;
  cell: { id: string; code: string; output?: { error: string | null } | null };
  /** What the AI is told about this cell and the ones around it. */
  codeHelp: () => CodeHelpContext | Promise<CodeHelpContext>;
  /** The cell holds only a new step's starting text. */
  untouched?: boolean;
}>();
const emit = defineEmits<{ (e: "use", code: string): void }>();

// Keyed by the live props: Vue reuses cell instances across owners when two notebooks share ids.
const pres = computed(() => cellPresentation(props.ownerId, props.cell.id));

/** The bar that held the focus is gone: go on in the cell's editor. */
const onClosed = () => {
  closeCellAi(props.ownerId, props.cell.id);
  void nextTick(() => {
    if (document.activeElement === document.body) {
      getCellView(props.ownerId, props.cell.id)?.focus();
    }
  });
};
</script>

<template>
  <CodeHelpBar
    v-if="pres.aiOpen"
    :key="`${ownerId}:${cell.id}`"
    :context="codeHelp"
    :code="cell.code"
    :untouched="untouched"
    :error="cell.output?.error"
    :start="pres.aiStart"
    :take-start="() => takeCellAiStart(ownerId, cell.id)"
    closable
    autofocus
    @use="(code: string) => emit('use', code)"
    @close="onClosed"
  />
</template>
