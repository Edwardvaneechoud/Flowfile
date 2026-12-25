// @vitest-environment happy-dom
import { describe, expect, it } from "vitest";
import { mountIn } from "../../__fixtures__/mount";
import type { KernelInfo } from "../../types";
import KernelCard from "./KernelCard.vue";

const card = async (kernel: Partial<KernelInfo>): Promise<HTMLElement> =>
  mountIn(KernelCard, {
    props: {
      kernel: { id: "k1", name: "etl", state: "idle", packages: ["humanize"], ...kernel },
      busy: false,
      memoryInfo: null,
    },
  });

describe("KernelCard", () => {
  it("says that a running kernel keeps its packages until it is stopped", async () => {
    const host = await card({ restart_needed: true });
    expect(host.querySelector(".kernel-card__packages")?.textContent).toContain("humanize");
    expect(host.querySelector(".kernel-card__restart")?.textContent).toContain(
      "until you stop it and start it again",
    );
  });

  it("says nothing of it otherwise", async () => {
    const host = await card({ restart_needed: false });
    expect(host.querySelector(".kernel-card__restart")).toBeNull();
  });
});
