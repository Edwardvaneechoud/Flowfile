import { readFileSync } from "fs";
import { describe, expect, it } from "vitest";
import { isGraphDiff, type GraphDiffPayload } from "./aiDiffTypes";
import { besideTheSteps, historyLabelOf } from "./diffWords";

// What core puts on a change, written and checked by core's own suite (tests/ai/test_diff_words.py).
const CASES_FILE = new URL(
  "../../../../../../flowfile_core/tests/ai/diff_words_cases.json",
  import.meta.url,
);

type Words = Required<
  Pick<GraphDiffPayload, "rationale" | "summary" | "stopped_early" | "app_note" | "model_note">
>;

const cases = JSON.parse(readFileSync(CASES_FILE, "utf-8")) as {
  name: string;
  words: Words;
  history_label: string;
}[];

const diffOf = (words: Partial<Words>): GraphDiffPayload => ({
  diff_id: "d",
  session_id: "s",
  flow_id: 1,
  rationale: null,
  additions: [],
  modifications: [],
  connections_added: [],
  deletions: [{ delete_node_id: 2, audit_id: null }],
  connections_removed: [],
  ...words,
});

describe("the words core puts on a change", () => {
  it.each(cases.map((c) => [c.name, c] as const))("%s", (_name, { words, history_label }) => {
    const summary = words.summary as string;
    const beside = (words.rationale as string).slice(summary.length).trim();
    const fromCore = diffOf(words);
    expect(isGraphDiff(fromCore)).toBe(true);
    expect(besideTheSteps(fromCore)).toBe(beside);
    expect(historyLabelOf(fromCore)).toBe(history_label);

    const older = diffOf({ rationale: words.rationale });
    expect(besideTheSteps(older)).toBe(beside);
    expect(historyLabelOf(older)).toBe(history_label);
  });
});
