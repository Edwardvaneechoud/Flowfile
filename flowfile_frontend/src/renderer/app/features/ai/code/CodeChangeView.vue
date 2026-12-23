<script setup lang="ts">
// Code the AI wrote, with the lines it takes out and puts in marked; plain code when the editor was empty.
import { computed } from "vue";
import { Codemirror } from "vue-codemirror";
import { python } from "@codemirror/lang-python";
import { sql } from "@codemirror/lang-sql";
import { RangeSetBuilder, countColumn } from "@codemirror/state";
import { Decoration, EditorView } from "@codemirror/view";
import { flowfileEditorTheme } from "@/utils/codemirrorTheme";
import { changeLines } from "./codeHelp";

const props = defineProps<{ before: string; after: string; language: "python" | "sql" }>();

const lines = computed(() => changeLines(props.before, props.after));
const shown = computed(() => lines.value.map((line) => line.text).join("\n"));

/** Marks what a line does; its indentation shows as padding, so a wrapped part stays under it. */
const marks = computed(() => {
  const tones = lines.value.map((line) => line.tone);
  return EditorView.decorations.of((view) => {
    const builder = new RangeSetBuilder<Decoration>();
    for (let n = 1; n <= view.state.doc.lines; n++) {
      const line = view.state.doc.line(n);
      const lead = /^[ \t]*/.exec(line.text)![0];
      const indent = countColumn(lead, view.state.tabSize);
      builder.add(
        line.from,
        line.from,
        Decoration.line({
          class: `code-change__line code-change__${tones[n - 1] ?? "same"}`,
          attributes: { style: `padding-left: calc(var(--rail, 28px) + ${indent}ch)` },
        }),
      );
      if (lead) builder.add(line.from, line.from + lead.length, Decoration.replace({}));
    }
    return builder.finish();
  });
});

const extensions = computed(() => [
  props.language === "sql" ? sql() : python(),
  flowfileEditorTheme(),
  EditorView.lineWrapping,
  marks.value,
]);
</script>

<template>
  <div
    class="code-change"
    role="region"
    tabindex="0"
    aria-label="Changed code"
    data-testid="code-change"
  >
    <codemirror
      :model-value="shown"
      :extensions="extensions"
      :tab-size="language === 'sql' ? 2 : 4"
      :disabled="true"
    />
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
.code-change :deep(.code-change__line) {
  position: relative;
  padding-right: 10px;
}
.code-change :deep(.code-change__line:first-child) {
  padding-top: 5px;
}
.code-change :deep(.code-change__line:last-child) {
  padding-bottom: 5px;
}
.code-change :deep(.code-change__line::before) {
  position: absolute;
  left: 0;
  width: var(--rail, 28px);
  text-align: center;
}
/* Twice the class: the editor clears its active line's background with !important. */
.code-change :deep(.cm-content .code-change__added.code-change__added) {
  background-color: color-mix(in srgb, var(--color-success) 11%, transparent) !important;
}
.code-change :deep(.code-change__added::before) {
  content: "+";
  color: var(--color-success-dark);
}
.code-change :deep(.cm-content .code-change__removed.code-change__removed) {
  background-color: color-mix(in srgb, var(--color-danger) 9%, transparent) !important;
}
.code-change :deep(.code-change__removed::before) {
  content: "−";
  color: var(--color-danger-dark);
}
.code-change :deep(.code-change__removed),
.code-change :deep(.code-change__removed span) {
  color: var(--color-text-secondary) !important;
}
</style>
