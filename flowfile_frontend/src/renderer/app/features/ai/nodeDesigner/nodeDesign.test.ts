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
  promptPlaceholder,
  rowTarget,
  selectionOf,
  turnsOf,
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

  it("keeps the last turns that say something", () => {
    const turns = turnsOf([
      { role: "user", text: "a" },
      { role: "assistant", text: "" },
      { role: "assistant", text: "b" },
    ]);
    expect(turns).toEqual([
      { role: "user", content: "a" },
      { role: "assistant", content: "b" },
    ]);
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
