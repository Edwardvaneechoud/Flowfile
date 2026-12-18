import { describe, expect, it } from "vitest";
import type { NodeDesignFormChange, NodeDesignQuestion } from "../../../api/ai.api";
import { newDesignerState, type DesignerState } from "../../../pages/nodeDesigner/designerState";
import {
  answerProblems,
  answersLine,
  answersOf,
  applyInPlace,
  decisionsOf,
  draftStatus,
  handEdits,
  freeTextShown,
  initialPicks,
  inputsLosingRows,
  locate,
  nodeJson,
  onTestSetupOf,
  promptPlaceholder,
  proposalLine,
  rowTarget,
  replyLine,
  selectionOf,
} from "./nodeDesign";

const questions: NodeDesignQuestion[] = [
  {
    id: "changes",
    text: "Which other changes should it make?",
    type: "multi",
    options: [
      { id: "uppercase", label: "Uppercase", default: true },
      { id: "hyphens", label: "Remove hyphens", default: false },
    ],
    free_text: null,
    destructive: false,
  },
  {
    id: "destination",
    text: "Where should the result go?",
    type: "single",
    options: [
      { id: "replace", label: "Replace selected column", default: false },
      { id: "new_column", label: "Add a new column", default: true },
    ],
    free_text: {
      label: "Column name",
      when_option: "new_column",
      default: "clean_code",
      placeholder: null,
    },
    destructive: false,
  },
  {
    id: "drop",
    text: "Drop the original column?",
    type: "single",
    options: [
      { id: "yes", label: "Yes", default: true },
      { id: "no", label: "No", default: false },
    ],
    free_text: null,
    destructive: true,
  },
];

function stateWith(): DesignerState {
  const state = newDesignerState();
  state.sections = [
    {
      name: "options",
      title: "Options",
      description: null,
      hidden: false,
      layout: "vertical",
      components: [
        {
          component_type: "ColumnSelector",
          name: "column",
          label: "Column",
          required: true,
          multiple: false,
          data_types: "ALL",
        },
        {
          component_type: "ToggleSwitch",
          name: "upper",
          label: "Upper",
          default: true,
          description: null,
        },
      ],
    },
  ] as DesignerState["sections"];
  return state;
}

describe("question cards", () => {
  it("open with the safe choices ticked and a destructive one left for the person", () => {
    const picks = initialPicks(questions);
    expect(picks.changes.options).toEqual(["uppercase"]);
    expect(picks.destination).toEqual({ options: ["new_column"], text: "clean_code" });
    expect(picks.drop.options).toEqual([]);
  });

  it("need an explicit choice for a destructive question and the dependent field filled", () => {
    const picks = initialPicks(questions);
    picks.destination.text = " ";
    const problems = answerProblems(questions, picks);
    expect(problems.drop).toMatch(/nothing is picked for you/);
    expect(problems.destination).toBe("Fill in “Column name”.");
    expect(problems.changes).toBeUndefined();
  });

  it("show the dependent field only while its option is chosen", () => {
    expect(freeTextShown(questions[1], { options: ["new_column"], text: "" })).toBe(true);
    expect(freeTextShown(questions[1], { options: ["replace"], text: "" })).toBe(false);
  });

  it("send the labels and the text typed, and keep them as decisions", () => {
    const picks = initialPicks(questions);
    picks.drop.options = ["no"];
    expect(answersOf(questions, picks)).toEqual([
      { question: "Which other changes should it make?", choices: ["Uppercase"], text: null },
      {
        question: "Where should the result go?",
        choices: ["Add a new column"],
        text: "clean_code",
      },
      { question: "Drop the original column?", choices: ["No"], text: null },
    ]);
    expect(decisionsOf(questions, picks)[1]).toBe(
      "Where should the result go? Add a new column (clean_code)",
    );
    expect(answersLine(questions, picks)).toBe("Uppercase · Add a new column, clean_code · No");
  });
});

describe("applying a checked draft", () => {
  it("keeps the draft object and changes only the fields that differ", () => {
    const target = stateWith();
    const sections = target.sections;
    const candidate = JSON.parse(JSON.stringify(target)) as DesignerState;
    candidate.title = "Clean codes";
    candidate.example_inputs = null;

    const changed = applyInPlace(target, candidate);

    expect(changed).toEqual(["title"]);
    expect(target.title).toBe("Clean codes");
    expect(target.sections).toBe(sections);
  });

  it("copies what it puts, so the reply cannot change the draft later", () => {
    const target = stateWith();
    const candidate = JSON.parse(JSON.stringify(target)) as DesignerState;
    candidate.tags = ["text"];
    applyInPlace(target, candidate);
    candidate.tags.push("more");
    expect(target.tags).toEqual(["text"]);
  });
});

describe("the test setup a test run writes into the draft", () => {
  const clone = (state: DesignerState) => JSON.parse(JSON.stringify(state)) as DesignerState;

  it("is no change of the node, while a form edit is", () => {
    const sent = stateWith();
    const ran = clone(sent);
    ran.example_inputs = [{ data: { a: [1] } }];
    ran.example_settings = { options: { upper: true } };
    expect(nodeJson(ran)).toBe(nodeJson(sent));
    ran.intro = "Typed by hand.";
    expect(nodeJson(ran)).not.toBe(nodeJson(sent));
  });

  it("moves a proposal's own test tables and values onto the test setup as it is now", () => {
    const sent = stateWith();
    sent.example_inputs = [{ data: { a: [1] } }, { data: {} }];
    sent.example_settings = { options: { upper: false } };
    const candidate = clone(sent);
    candidate.title = "Clean codes";
    candidate.example_inputs = [{ data: { a: [1] } }, { data: { b: ["x"] } }];
    candidate.example_settings = { options: { upper: false, column: "b" } };
    const now = clone(sent);
    now.example_inputs = [{ data: { mine: [7] } }, { data: {} }];
    now.example_settings = { options: { upper: true } };

    const moved = onTestSetupOf(candidate, sent, now);

    expect(moved.title).toBe("Clean codes");
    expect(moved.example_inputs).toEqual([{ data: { mine: [7] } }, { data: { b: ["x"] } }]);
    expect(moved.example_settings).toEqual({ options: { upper: true, column: "b" } });
    expect(onTestSetupOf(candidate, sent, sent)).toEqual(candidate);
  });

  it("keeps the test setup as it is now when the proposal sets none", () => {
    const sent = stateWith();
    const candidate = clone(sent);
    candidate.title = "Clean codes";
    const now = clone(sent);
    now.example_inputs = [{ data: { mine: [7] } }];
    now.example_settings = { options: { upper: true } };

    const moved = onTestSetupOf(candidate, sent, now);

    expect(moved.example_inputs).toEqual(now.example_inputs);
    expect(moved.example_settings).toEqual(now.example_settings);
  });
});

describe("finding things by name", () => {
  it("locates a control and a group", () => {
    const state = stateWith();
    expect(locate(state.sections, "options", "upper")).toEqual({ section: 0, control: 1 });
    expect(locate(state.sections, "options", null)).toEqual({ section: 0, control: null });
    expect(locate(state.sections, "options", "gone")).toBeNull();
  });

  it("names the selection as the turn sends it", () => {
    const state = stateWith();
    expect(selectionOf(state.sections, 0, 1)).toEqual({ section: "options", control: "upper" });
    expect(selectionOf(state.sections, 0, null)).toEqual({ section: "options", control: null });
    expect(selectionOf(state.sections, null, null)).toBeNull();
  });

  it("shows a removed row nowhere", () => {
    const row: NodeDesignFormChange = {
      kind: "removed",
      target: "control",
      section: "options",
      control: "upper",
      label: "",
      details: [],
    };
    expect(rowTarget(row)).toBeNull();
    expect(rowTarget({ ...row, kind: "added" })).toEqual({ section: "options", control: "upper" });
  });
});

describe("the rest", () => {
  it("names the draft's status and the prompt", () => {
    expect(draftStatus(null, false)).toBe("New");
    expect(draftStatus(null, true)).toBe("Unsaved");
    expect(draftStatus("a.py", false)).toBe("Editing");
    expect(draftStatus("a.py", true)).toBe("Unsaved");
    expect(promptPlaceholder(null, 0)).toBe("What should this node do?");
    expect(promptPlaceholder("a.py", 0)).toBe("What would you like to change?");
  });

  it("lists the test inputs a smaller count would drop with rows", () => {
    expect(inputsLosingRows(1, [{ rows: [1] }, { rows: [] }, { rows: [1, 2] }])).toEqual([2]);
    expect(inputsLosingRows(3, [{ rows: [1] }])).toEqual([]);
  });

  it("words a reply as one plain line for the chat and later requests", () => {
    const base = {
      request_id: "r",
      draft_id: "1",
      revision: 0,
      message: "",
      questions: [],
      matches: [],
      proposal: null,
      base_fingerprint: "fp",
      reason: null,
      record_id: null,
      provider: null,
      model: null,
      sent: null,
    };
    expect(replyLine({ ...base, kind: "answer", message: "It trims text." })).toBe(
      "It trims text.",
    );
    expect(
      replyLine({
        ...base,
        kind: "question",
        message: "One thing first.",
        questions: [{ text: "Which column?" }, { text: "Keep the original?" }],
      } as never),
    ).toBe("One thing first. Which column? Keep the original?");
    expect(
      replyLine({
        ...base,
        kind: "match",
        message: "",
        matches: [{ name: "Trim" }, { name: "Strip" }],
      } as never),
    ).toBe("These nodes may do this already: Trim, Strip");
    expect(
      replyLine({ ...base, kind: "proposal", proposal: { summary: "Adds a column." } } as never),
    ).toBe("Adds a column.");
    expect(
      replyLine({ ...base, kind: "new_node", message: "A node that removes @ from text." }),
    ).toBe("A node that removes @ from text. I asked whether to start a new node.");
    expect(replyLine({ ...base, kind: "new_node", message: " " })).toBe(
      "This sounds like a different node. I asked whether to start a new node.",
    );
  });
});

describe("hand edits", () => {
  it("names the fields and the controls that differ, not the derived or test parts", () => {
    const before = stateWith();
    const after = JSON.parse(JSON.stringify(before)) as DesignerState;
    after.intro = "Typed by hand.";
    after.class_name = "Other";
    after.example_inputs = [{ data: { a: [1] } }];
    (after.sections[0].components[1] as { label: string | null }).label = "Uppercase";

    expect(handEdits(before, after)).toEqual(["intro", "options.upper"]);
  });
});

describe("proposalLine", () => {
  it("says what became of a proposal before its summary", () => {
    const summary = "Adds an Output column.";
    expect(proposalLine(summary, "waiting")).toBe(
      "I proposed, not applied yet: Adds an Output column.",
    );
    expect(proposalLine(summary, "applied")).toBe(
      "I proposed and the person applied: Adds an Output column.",
    );
    expect(proposalLine(summary, "discarded")).toBe(
      "I proposed, and the person discarded it: Adds an Output column.",
    );
    expect(proposalLine(summary, "not_applied")).toBe(
      "I proposed, and it was not applied: Adds an Output column.",
    );
    expect(proposalLine(summary, "undone")).toBe(
      "I proposed, the person applied it and then undid it: Adds an Output column.",
    );
  });
});
