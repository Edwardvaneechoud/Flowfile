// The one sentence for an AI error: core's new "not set up" body, its old plain string, and AI turned off.
import { describe, expect, it } from "vitest";
import { AI_DISABLED_DETAIL } from "../../../views/AiSettingsView/aiProviderTypes";
import { AI_OFF_TEXT, NOT_SET_UP_TEXT, aiErrorText, aiNotSetUp } from "./aiError";

const refused = (status: number, data: unknown) => ({ response: { status, data } });

describe("aiErrorText", () => {
  it("reads core's AI_NOT_SET_UP body, at the top or under detail", () => {
    const body = { code: "AI_NOT_SET_UP", message: "AI is not set up yet.", local_available: true };
    expect(aiNotSetUp(refused(409, body))).toEqual({ localAvailable: true });
    expect(aiNotSetUp(refused(409, { detail: body }))).toEqual({ localAvailable: true });
    expect(aiErrorText(refused(409, body))).toBe(NOT_SET_UP_TEXT);
  });

  it("reads the old plain-string 409, from axios and from a stream, never as 'HTTP 409'", () => {
    const old =
      "Provider 'openai' is not configured. Save an API key via POST /ai/providers/openai.";
    expect(aiNotSetUp(refused(409, { detail: old }))).toEqual({ localAvailable: false });
    const stream = Object.assign(new Error(old), { status: 409, detail: old });
    expect(aiErrorText(stream)).toBe(NOT_SET_UP_TEXT);
    expect(
      aiNotSetUp(refused(409, { detail: "The last run has no failed node to explain." })),
    ).toBe(null);
  });

  it("says AI is turned off for the 503", () => {
    expect(aiErrorText(refused(503, { detail: AI_DISABLED_DETAIL }))).toBe(AI_OFF_TEXT);
    const stream = Object.assign(new Error(AI_DISABLED_DETAIL), {
      status: 503,
      detail: AI_DISABLED_DETAIL,
    });
    expect(aiErrorText(stream)).toBe(AI_OFF_TEXT);
  });
});
