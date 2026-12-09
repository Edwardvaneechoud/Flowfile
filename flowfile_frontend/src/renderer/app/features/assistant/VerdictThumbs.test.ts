// @vitest-environment happy-dom
// The one Right / Not right control: which thumb is pressed, its ids, and what a click sends.
import { describe, expect, it, vi } from "vitest";
import { mountIn, settle } from "../../__fixtures__/mount";
import VerdictThumbs from "./VerdictThumbs.vue";

describe("VerdictThumbs", () => {
  it("presses the verdict kept and sends the one clicked", async () => {
    const onJudge = vi.fn();
    const el = await mountIn(VerdictThumbs, {
      props: { verdict: "right", testid: "paste", onJudge },
    });
    const right = el.querySelector<HTMLButtonElement>("[data-testid='paste-right']");
    const notRight = el.querySelector<HTMLButtonElement>("[data-testid='paste-not-right']");
    expect(right?.getAttribute("aria-pressed")).toBe("true");
    expect(notRight?.getAttribute("aria-pressed")).toBe("false");
    expect(notRight?.getAttribute("aria-label")).toBe("Not right");

    notRight?.click();
    await settle();
    expect(onJudge).toHaveBeenCalledWith("not_right");
  });
});
