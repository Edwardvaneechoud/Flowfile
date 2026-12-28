// What the server's extension says about the project is an extra: any failure to read it is no note, not an error.
import { expect, it, vi } from "vitest";

const get = vi.hoisted(() => vi.fn());
vi.mock("../services/axios.config", () => ({ default: { get } }));

import { ProjectApi } from "./project.api";

it("answers the note with its link, and stops waiting for a slow server", async () => {
  const said = { note: "No review is open.", link: { label: "Open", url: "https://git.invalid/" } };
  get.mockResolvedValue({ data: said });

  expect(await ProjectApi.getNote()).toEqual(said);
  expect(get).toHaveBeenCalledWith("/project/note", { timeout: 8000 });
});

it("is no note when the server says nothing, fails or does not know the route", async () => {
  get.mockResolvedValue({ data: { note: null, link: null } });
  expect(await ProjectApi.getNote()).toBeNull();

  for (const failure of [{ response: { status: 404 } }, { code: "ECONNABORTED" }, new Error("x")]) {
    get.mockRejectedValue(failure);
    expect(await ProjectApi.getNote()).toBeNull();
  }
});
