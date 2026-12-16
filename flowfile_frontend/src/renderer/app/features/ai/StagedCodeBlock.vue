<script setup lang="ts">
// The code a staged node runs, read-only, with the lines a change touched marked.
import { computed } from "vue";
import { Codemirror } from "vue-codemirror";
import { python } from "@codemirror/lang-python";
import { sql } from "@codemirror/lang-sql";
import { RangeSetBuilder } from "@codemirror/state";
import { Decoration, EditorView } from "@codemirror/view";
import { flowfileEditorTheme } from "@/utils/codemirrorTheme";
import type { NodeCode } from "./stagedCode";

const props = withDefaults(
  defineProps<{ code: NodeCode; marked?: number[]; tone?: "removed" | "added" }>(),
  { marked: () => [], tone: "added" },
);

const markLines = (lines: number[], cls: string) =>
  EditorView.decorations.of((view) => {
    const builder = new RangeSetBuilder<Decoration>();
    const mark = Decoration.line({ class: cls });
    for (const n of [...lines].sort((x, y) => x - y)) {
      if (n < 1 || n > view.state.doc.lines) continue;
      const line = view.state.doc.line(n);
      builder.add(line.from, line.from, mark);
    }
    return builder.finish();
  });

const extensions = computed(() => [
  props.code.language === "sql" ? sql() : python(),
  flowfileEditorTheme(),
  EditorView.lineWrapping,
  markLines(props.marked, `staged-code__line--${props.tone}`),
]);
</script>

<template>
  <div class="staged-code" :data-tone="tone" data-testid="ai-diff-code">
    <codemirror :model-value="code.code" :extensions="extensions" :disabled="true" />
  </div>
</template>

<style scoped>
.staged-code {
  max-height: 240px;
  overflow: auto;
  border: 1px solid var(--color-border-primary, #e1e4e8);
  border-radius: 4px;
  font-size: 11px;
}

.staged-code[data-tone="removed"] {
  border-left: 3px solid var(--color-danger, #c53030);
}

.staged-code[data-tone="added"] {
  border-left: 3px solid var(--color-success, #28a745);
}

.staged-code :deep(.staged-code__line--removed) {
  background-color: rgba(197, 48, 48, 0.16);
}

.staged-code :deep(.staged-code__line--added) {
  background-color: rgba(40, 167, 69, 0.18);
}
</style>
