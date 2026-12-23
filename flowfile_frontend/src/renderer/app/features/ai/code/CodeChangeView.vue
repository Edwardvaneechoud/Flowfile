<script setup lang="ts">
// Code the AI wrote, with the lines it takes out and puts in marked; plain code when the editor was empty.
import { computed } from "vue";
import { Codemirror } from "vue-codemirror";
import { python } from "@codemirror/lang-python";
import { sql } from "@codemirror/lang-sql";
import { RangeSetBuilder } from "@codemirror/state";
import { Decoration, EditorView } from "@codemirror/view";
import { flowfileEditorTheme } from "@/utils/codemirrorTheme";
import { changeLines } from "./codeHelp";

const props = defineProps<{ before: string; after: string; language: "python" | "sql" }>();

const lines = computed(() => changeLines(props.before, props.after));
const shown = computed(() => lines.value.map((line) => line.text).join("\n"));

const marks = computed(() => {
  const tones = lines.value.map((line) => line.tone);
  return EditorView.decorations.of((view) => {
    const builder = new RangeSetBuilder<Decoration>();
    for (let n = 1; n <= Math.min(view.state.doc.lines, tones.length); n++) {
      const tone = tones[n - 1];
      if (tone === "same") continue;
      const line = view.state.doc.line(n);
      builder.add(line.from, line.from, Decoration.line({ class: `code-change__${tone}` }));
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
  <div class="code-change" data-testid="code-change">
    <codemirror :model-value="shown" :extensions="extensions" :disabled="true" />
  </div>
</template>

<style scoped>
.code-change {
  max-height: 320px;
  overflow: auto;
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  font-size: 12px;
}
.code-change :deep(.code-change__removed) {
  background-color: color-mix(in srgb, var(--color-danger) 12%, transparent);
  box-shadow: inset 2px 0 0 var(--color-danger);
  text-decoration: line-through;
  text-decoration-color: color-mix(in srgb, var(--color-danger) 50%, transparent);
}
.code-change :deep(.code-change__added) {
  background-color: color-mix(in srgb, var(--color-success) 14%, transparent);
  box-shadow: inset 2px 0 0 var(--color-success);
}
</style>
