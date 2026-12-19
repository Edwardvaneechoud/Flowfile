import type { DryRunResponse } from "../../api/nodeDesigner";

export type RunTone = "idle" | "running" | "ok" | "error";

export interface RunSummary {
  tone: RunTone;
  text: string;
}

interface RunState {
  running: boolean;
  result: DryRunResponse | null;
  error: string | null;
}

const plural = (count: number, word: string) => `${count} ${word}${count === 1 ? "" : "s"}`;

export interface OutputSummary extends RunSummary {
  name: string;
}

/** One line per declared output, in handle order, as each Output node on the graph shows it. */
export function outputSummaries(run: RunState, names: string[], count: number): OutputSummary[] {
  return Array.from({ length: count }, (_, index) => {
    const output =
      run.result?.outputs.find((candidate) => candidate.name === names[index]) ??
      run.result?.outputs[index];
    const name = count === 1 ? "Output" : names[index] || output?.name || `Output ${index}`;
    if (run.running) return { name, tone: "running", text: "Running…" };
    if (run.error || run.result?.error) return { name, tone: "error", text: "Failed" };
    if (!run.result) return { name, tone: "idle", text: "Not run yet" };
    if (!output) return { name, tone: "idle", text: "No output" };
    return {
      name,
      tone: "ok",
      text: `${plural(output.row_count, "row")} · ${plural(output.columns.length, "column")}`,
    };
  });
}

/** One line for the last test run, as the result bar shows it. */
export function runSummary(run: RunState): RunSummary {
  if (run.running) return { tone: "running", text: "Running…" };
  if (run.error || run.result?.error) return { tone: "error", text: "Failed" };
  if (!run.result) return { tone: "idle", text: "Not run yet" };
  const outputs = run.result.outputs;
  if (!outputs.length) return { tone: "ok", text: "No output" };
  const first = outputs[0];
  const size = `${plural(first.row_count, "row")} · ${plural(first.columns.length, "column")}`;
  return {
    tone: "ok",
    text: outputs.length === 1 ? size : `${plural(outputs.length, "output")} · first ${size}`,
  };
}
