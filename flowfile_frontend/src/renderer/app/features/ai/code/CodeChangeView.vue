<script setup lang="ts">
// Code the AI wrote, with the lines it takes out and puts in marked; plain code when the editor was empty.
import { computed } from "vue";
import StagedCodeBlock from "../StagedCodeBlock.vue";
import { changeLines } from "./codeHelp";

const props = defineProps<{ before: string; after: string; language: "python" | "sql" }>();

const lines = computed(() => changeLines(props.before, props.after));
const code = computed(() => ({
  language: props.language,
  code: lines.value.map((line) => line.text).join("\n"),
}));
const tones = computed(() => lines.value.map((line) => line.tone));
</script>

<template>
  <div
    class="code-change"
    role="region"
    tabindex="0"
    aria-label="Changed code"
    data-testid="code-change"
  >
    <StagedCodeBlock class="code-change__code" :code="code" :tones="tones" />
  </div>
</template>

<style scoped>
.code-change {
  /* The theme's light syntax colours, a step darker so they hold on the tints. */
  --color-accent-purple: var(--color-accent-purple-hover);
  --color-warning-hover: var(--color-warning-dark);
  --color-text-muted: var(--color-text-secondary);
  max-height: 280px;
  margin-top: 9px;
  overflow: auto;
  border-block: 1px solid var(--hair, var(--color-border-light));
  background: var(--color-background-primary);
}
.code-change:focus-visible {
  outline: 2px solid var(--color-ai-text);
  outline-offset: -2px;
}
/* The frame is this view's own, not the block's. */
.code-change .code-change__code {
  max-height: none;
  overflow: visible;
  border: 0;
  border-radius: 0;
}
.code-change :deep(.cm-editor.cm-editor) {
  background: transparent !important;
  font-size: 12px;
}
.code-change :deep(.cm-gutters) {
  display: none;
}
.code-change :deep(.cm-content.cm-lineWrapping) {
  padding: 0;
  white-space: pre-wrap;
}
/* Every line wraps; Safari's engine still keeps room for a scrollbar. */
.code-change :deep(.cm-scroller) {
  overflow: hidden;
  line-height: 19px;
}
/* The editor's cursor stops beside the hidden indentation: a wrapped line would break at them. */
.code-change :deep(.cm-widgetBuffer) {
  display: none;
}
.code-change :deep(.staged-code__line) {
  position: relative;
  padding-right: 10px;
}
.code-change :deep(.staged-code__line:first-child) {
  padding-top: 5px;
}
.code-change :deep(.staged-code__line:last-child) {
  padding-bottom: 5px;
}
.code-change :deep(.staged-code__line::before) {
  position: absolute;
  left: 0;
  width: var(--rail, 28px);
  text-align: center;
}
.code-change :deep(.staged-code__line--added::before) {
  content: "+";
  color: var(--color-success-dark);
}
.code-change :deep(.staged-code__line--removed::before) {
  content: "−";
  color: var(--color-danger-dark);
}
.code-change :deep(.staged-code__line--removed),
.code-change :deep(.staged-code__line--removed span) {
  color: var(--color-text-secondary) !important;
}
</style>
