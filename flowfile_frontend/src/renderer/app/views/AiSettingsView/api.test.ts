import { describe, expect, it, vi } from "vitest";

const answers = vi.hoisted(() => ({}) as Record<string, unknown>);
vi.mock("../../services/axios.config", () => ({
  default: { get: vi.fn(async (url: string) => ({ data: answers[url] })) },
}));

import { fetchAiProviders, fetchMyAiPolicy, fetchServerAiPolicy } from "./api";

const note = {
  title: "OpenAI answers on this server",
  note: "Keys are added on the AI page.",
  tone: "info",
  link: { label: "The AI page", url: "https://controller.invalid/ai" },
};

describe("what core answers, as the AI settings read it", () => {
  it("keeps who set the policy and the note with its link", async () => {
    answers["/ai/policy"] = { applies: true, may_use: true, set_by: "the controller", note };
    answers["/system/ai_policy"] = { policy: {}, set_by: "the controller", note };
    for (const read of [fetchMyAiPolicy, fetchServerAiPolicy]) {
      expect(await read()).toMatchObject({ setBy: "the controller", note });
    }
  });

  it("reads a core that answers no note as none", async () => {
    answers["/ai/policy"] = { applies: false };
    expect(await fetchMyAiPolicy()).toMatchObject({ applies: false, setBy: null, note: null });
  });

  it("says which provider the server's extension gives", async () => {
    const openai = { provider: "openai", status: "server", credential: null, from_extension: true };
    answers["/ai/providers"] = [openai, { ...openai, from_extension: undefined }];
    expect((await fetchAiProviders()).map((p) => p.fromExtension)).toEqual([true, false]);
  });
});
