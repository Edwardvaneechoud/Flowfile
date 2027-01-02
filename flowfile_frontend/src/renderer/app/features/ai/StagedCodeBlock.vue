<script setup lang="ts">
// The code a staged node runs, read-only, with the lines a change touched marked.
import { computed } from "vue";
import { Codemirror } from "vue-codemirror";
import { python } from "@codemirror/lang-python";
import { sql } from "@codemirror/lang-sql";
import { RangeSetBuilder, countColumn } from "@codemirror/state";
import { Decoration, EditorView } from "@codemirror/view";
import { flowfileEditorTheme } from "@/utils/codemirrorTheme";
import type { NodeCode } from "./stagedCode";

type LineTone = "same" | "removed" | "added";

const props = withDefaults(
  defineProps<{
    code: NodeCode;
    marked?: number[];
    tone?: "removed" | "added";
    /** A tone per line of one text that holds the removed and the added lines both; replaces `marked`. */
    tones?: LineTone[] | null;
  }>(),
  { marked: () => [], tone: "added", tones: null },
);

/** A class per toned line; with `tones` the indentation shows as padding, so a wrapped part stays under it. */
const lineMarks = computed(() => {
  const merged = props.tones !== null;
  const tones: (LineTone | undefined)[] = props.tones ?? [];
  if (!merged) for (const n of props.marked) tones[n - 1] = props.tone;
  return EditorView.decorations.of((view) => {
    const builder = new RangeSetBuilder<Decoration>();
    for (let n = 1; n <= view.state.doc.lines; n++) {
      const tone = tones[n - 1] ?? (merged ? "same" : null);
      if (!tone) continue;
      const line = view.state.doc.line(n);
      const lead = merged ? /^[ \t]*/.exec(line.text)![0] : "";
      const indent = countColumn(lead, view.state.tabSize);
      builder.add(
        line.from,
        line.from,
        Decoration.line({
          class: `staged-code__line staged-code__line--${tone}`,
          attributes: merged
            ? { style: `padding-left: calc(var(--rail, 28px) + ${indent}ch)` }
            : undefined,
        }),
      );
      if (lead) builder.add(line.from, line.from + lead.length, Decoration.replace({}));
    }
    return builder.finish();
  });
});

const extensions = computed(() => [
  props.code.language === "sql" ? sql() : python(),
  flowfileEditorTheme(),
  EditorView.lineWrapping,
  lineMarks.value,
]);
</script>

<template>
  <div class="staged-code" :data-tone="tones ? undefined : tone" data-testid="ai-diff-code">
    <codemirror
      :model-value="code.code"
      :extensions="extensions"
      :tab-size="tones && code.language !== 'sql' ? 4 : 2"
      :disabled="true"
    />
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

/* Twice the class: the editor clears its active line's background with !important. */
.staged-code :deep(.cm-content .staged-code__line--removed.staged-code__line--removed) {
  background-color: color-mix(in srgb, var(--color-danger) 9%, transparent) !important;
}

.staged-code :deep(.cm-content .staged-code__line--added.staged-code__line--added) {
  background-color: color-mix(in srgb, var(--color-success) 11%, transparent) !important;
}
</style>
