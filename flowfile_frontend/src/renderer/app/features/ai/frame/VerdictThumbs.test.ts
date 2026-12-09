// @vitest-environment happy-dom
// The one Right / Not right control: which thumb is pressed, its ids, the verdict core keeps, and "why".
import { describe, expect, it, vi } from "vitest";
import { createPinia } from "pinia";
import { mountIn, settle, text } from "../../../__fixtures__/mount";

const mocks = vi.hoisted(() => ({ judgeRecord: vi.fn() }));

vi.mock("../../../api/ai.api", () => ({
  judgeRecord: mocks.judgeRecord,
  AiDisabledError: class AiDisabledError extends Error {},
}));

import VerdictThumbs from "./VerdictThumbs.vue";

const pick = (el: HTMLElement, id: string) =>
  el.querySelector<HTMLButtonElement | HTMLTextAreaElement>(`[data-testid='${id}']`);

describe("VerdictThumbs", () => {
  it("presses the verdict kept and posts the one clicked", async () => {
    mocks.judgeRecord.mockResolvedValue(undefined);
    const onJudged = vi.fn();
    const el = await mountIn(VerdictThumbs, {
      props: { recordId: "r1", verdict: null, testid: "paste", onJudged },
      pinia: createPinia(),
    });
    expect(text(pick(el, "paste-verdict"))).toBe("Was this right?");
    expect(pick(el, "paste-right")?.getAttribute("aria-pressed")).toBe("false");

    (pick(el, "paste-right") as HTMLButtonElement).click();
    await settle();
    expect(mocks.judgeRecord).toHaveBeenCalledWith("r1", "right", null);
    expect(onJudged).toHaveBeenCalledWith("right", null);
    expect(pick(el, "paste-right")?.getAttribute("aria-pressed")).toBe("true");
    expect(text(pick(el, "paste-verdict"))).toBe("You marked this right.");
  });

  it("says a verdict came before the last run, presses no thumb, and judges this result on a press", async () => {
    mocks.judgeRecord.mockReset().mockResolvedValue(undefined);
    const el = await mountIn(VerdictThumbs, {
      props: { recordId: "r3", verdict: "right", beforeRerun: true, testid: "answer" },
      pinia: createPinia(),
    });
    expect(text(pick(el, "answer-verdict"))).toBe("Judged right before the last run.");
    expect(pick(el, "answer-right")?.getAttribute("aria-pressed")).toBe("false");

    (pick(el, "answer-right") as HTMLButtonElement).click();
    await settle();
    expect(mocks.judgeRecord).toHaveBeenCalledWith("r3", "right", null);
    expect(text(pick(el, "answer-verdict"))).toBe("You marked this right.");
    expect(pick(el, "answer-right")?.getAttribute("aria-pressed")).toBe("true");
  });

  it("takes the verdict back when the lit thumb is pressed again, and says what the thumbs do until one is given", async () => {
    mocks.judgeRecord.mockReset().mockResolvedValue(undefined);
    const onJudged = vi.fn();
    const hint = "Right keeps this answer for a year.";
    const el = await mountIn(VerdictThumbs, {
      props: { recordId: "r4", verdict: "right", hint, testid: "answer", onJudged },
      pinia: createPinia(),
    });
    expect(pick(el, "answer-hint")).toBeNull();

    (pick(el, "answer-right") as HTMLButtonElement).click();
    await settle();
    expect(mocks.judgeRecord).toHaveBeenCalledWith("r4", null, null);
    expect(onJudged).toHaveBeenCalledWith(null, null);
    expect(pick(el, "answer-right")?.getAttribute("aria-pressed")).toBe("false");
    expect(text(pick(el, "answer-verdict"))).toBe("Was this right?");
    expect(text(pick(el, "answer-hint"))).toBe(hint);
  });

  it("asks why on Not right and keeps the reason", async () => {
    mocks.judgeRecord.mockReset().mockResolvedValue(undefined);
    const el = await mountIn(VerdictThumbs, {
      props: { recordId: "r2", verdict: null, testid: "answer" },
      pinia: createPinia(),
    });
    (pick(el, "answer-not-right") as HTMLButtonElement).click();
    await settle();
    expect(mocks.judgeRecord).toHaveBeenLastCalledWith("r2", "not_right", null);

    const why = pick(el, "answer-why") as HTMLTextAreaElement;
    why.value = "  it counted refunds  ";
    why.dispatchEvent(new Event("input"));
    (pick(el, "answer-why-save") as HTMLButtonElement).click();
    await settle();
    expect(mocks.judgeRecord).toHaveBeenLastCalledWith("r2", "not_right", "it counted refunds");
    expect(text(pick(el, "answer-verdict"))).toContain("“it counted refunds”");
  });
});
