import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { fakeStorage } from "../../__fixtures__/mount";
import {
  allowRuns,
  forgetAllowedRuns,
  rekeyAllowedRuns,
  RUN_PERMISSION_KEY,
  runsAllowed,
} from "./runPermission";

beforeEach(() => vi.stubGlobal("sessionStorage", fakeStorage()));
afterEach(() => vi.unstubAllGlobals());

describe("the runs a person allowed for the session", () => {
  it("allows one flow at a time and keeps it in the session's storage only", () => {
    expect(runsAllowed(3)).toBe(false);
    allowRuns(3);
    allowRuns(3);
    expect([runsAllowed(3), runsAllowed(4)]).toEqual([true, false]);
    expect(sessionStorage.getItem(RUN_PERMISSION_KEY)).toBe("[3]");
  });

  it("follows a flow to its new id after a Save As", () => {
    allowRuns(3);
    allowRuns(5);
    rekeyAllowedRuns(3, 8);
    rekeyAllowedRuns(4, 9);
    expect([3, 5, 8, 9].map(runsAllowed)).toEqual([false, true, true, false]);
  });

  it("forgets everything when the session ends", () => {
    allowRuns(3);
    forgetAllowedRuns();
    expect(runsAllowed(3)).toBe(false);
  });

  it("reads anything it did not write as nothing allowed", () => {
    for (const kept of ["{", '{"3": true}', '["3", -1, 0, 2.5]', "null"]) {
      sessionStorage.setItem(RUN_PERMISSION_KEY, kept);
      expect(runsAllowed(3)).toBe(false);
    }
  });

  it("allows nothing where the window has no session storage", () => {
    vi.stubGlobal("sessionStorage", undefined);
    allowRuns(3);
    expect(runsAllowed(3)).toBe(false);
    forgetAllowedRuns();
  });
});
