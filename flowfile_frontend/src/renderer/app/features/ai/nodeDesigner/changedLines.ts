// The lines of process an applied AI change wrote, marked in the Code pane for a moment.
import { RangeSetBuilder, type Extension } from "@codemirror/state";
import { Decoration, EditorView } from "@codemirror/view";

const mark = Decoration.line({ class: "cm-ai-changed" });

const theme = EditorView.baseTheme({
  ".cm-ai-changed": {
    backgroundColor: "color-mix(in srgb, var(--color-success, #16a34a) 14%, transparent)",
    transition: "background-color 0.6s",
  },
});

/** Marks the 1-based `lines` of the editor's document; lines past its end are left alone. */
export function changedLines(lines: number[]): Extension {
  const wanted = [...new Set(lines)].sort((a, b) => a - b);
  return [
    theme,
    EditorView.decorations.compute(["doc"], (state) => {
      const builder = new RangeSetBuilder<Decoration>();
      for (const number of wanted) {
        if (number < 1 || number > state.doc.lines) continue;
        const line = state.doc.line(number);
        builder.add(line.from, line.from, mark);
      }
      return builder.finish();
    }),
  ];
}
