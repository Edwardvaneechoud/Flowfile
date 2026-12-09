// The fact form under an answer: the draft fills the place and the words, a save says where it went,
// and with AI not set up the words are left to the person.
import { describe, expect, it, vi } from "vitest";
import type { KnowledgePlace } from "../../api/assistant.api";

vi.mock("../../api/assistant.api", () => ({ AssistantApi: {} }));
vi.mock("../../api/ai.api", () => ({ judgeRecord: vi.fn() }));

import { createFactForm } from "./answerKnowledge";

const PLACES: KnowledgePlace[] = [
  { kind: "column", table_id: 4, column: "status", label: "orders.status" },
  { kind: "schema", table_id: 4, column: null, label: "the sales schema's instructions" },
];

describe("createFactForm", () => {
  it("drafts the place and the words from the reason, then says it waits for review", async () => {
    const api = {
      draftFact: vi.fn().mockResolvedValue({ place_index: 1, text: "Status P means paid." }),
      saveFact: vi
        .fn()
        .mockResolvedValue({ status: "waiting", label: "the sales schema's instructions" }),
    };
    const form = createFactForm(api, () => PLACES);

    const opening = form.openFromReason("P is paid, not pending");
    expect(form.state.step).toBe("drafting");
    await opening;
    expect(api.draftFact).toHaveBeenCalledWith("P is paid, not pending");
    expect(form.state).toMatchObject({
      step: "editing",
      placeIndex: 1,
      text: "Status P means paid.",
    });

    form.setText("Status P means paid, never pending.");
    await form.save();
    expect(api.saveFact).toHaveBeenCalledWith({
      kind: "schema",
      table_id: 4,
      column: null,
      text: "Status P means paid, never pending.",
    });
    expect(form.state.step).toBe("saved");
    expect(form.state.saved).toBe("Waiting for review: the sales schema's instructions.");
  });

  it("tells core the words were drafted when the draft is saved unchanged", async () => {
    const api = {
      draftFact: vi.fn().mockResolvedValue({ place_index: 0, text: "Status P means paid." }),
      saveFact: vi.fn().mockResolvedValue({ status: "accepted", label: "orders.status" }),
    };
    const form = createFactForm(api, () => PLACES);

    await form.openFromReason("P is paid");
    await form.save();
    expect(api.saveFact).toHaveBeenCalledWith({
      kind: "column",
      table_id: 4,
      column: "status",
      text: "Status P means paid.",
      drafted: true,
    });
  });

  it("leaves the place and the words to the person when no draft comes back", async () => {
    const api = {
      draftFact: vi.fn().mockResolvedValue({ place_index: null, text: null }),
      saveFact: vi.fn().mockResolvedValue({ status: "accepted", label: "orders.status" }),
    };
    const form = createFactForm(api, () => PLACES);

    await form.openFromReason("P is paid");
    expect(form.state).toMatchObject({ step: "editing", placeIndex: null, text: "" });
    expect(form.canSave.value).toBe(false);
    await form.save();
    expect(api.saveFact).not.toHaveBeenCalled();

    form.setPlace(0);
    form.setText("P means paid.");
    expect(form.canSave.value).toBe(true);
    await form.save();
    expect(form.state.saved).toBe("Saved: orders.status.");
  });
});
