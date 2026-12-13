import { describe, expect, it } from "vitest";

import { desktop, none, server } from "../../../__fixtures__/hubConnection";
import {
  editingPill,
  hubAddress,
  hubIdentity,
  hubIdentityInitial,
  hubIdentityTitle,
} from "./hubIdentity";

describe("the header's who and where", () => {
  it("says nothing on a desktop with no hub", () => {
    expect(hubIdentity(none)).toBeNull();
    expect(hubIdentity(null)).toBeNull();
  });

  it("names who is signed in and the hub's organisation, linking back to the hub", () => {
    expect(hubIdentity(desktop)).toEqual({
      who: "Ana Lima",
      where: "Acme Data",
      url: "https://hub.acme.test:8443",
    });
  });

  it("names the hub by its address when it does not answer its name", () => {
    const unreachable = { ...desktop, org_name: null, reachable: false };
    expect(hubIdentity(unreachable)?.where).toBe("hub.acme.test:8443");
  });

  it("names only the hub when the connection does not say who", () => {
    const identity = hubIdentity({ ...desktop, account: null })!;
    expect(identity.who).toBeNull();
    expect(hubIdentityTitle(identity)).toBe("Connected to Acme Data. Open the hub.");
  });

  it("says who, through which hub, and what a click does", () => {
    expect(hubIdentityTitle(hubIdentity(desktop)!)).toBe(
      "Signed in as Ana Lima through Acme Data. Open the hub.",
    );
  });

  it("puts who is signed in in the circle, else the hub's name", () => {
    expect(hubIdentityInitial(hubIdentity(desktop)!)).toBe("A");
    expect(
      hubIdentityInitial(hubIdentity({ ...desktop, account: null, org_name: "oneding" })!),
    ).toBe("O");
  });

  it("keeps an address it cannot parse as given", () => {
    expect(hubAddress("not a url")).toBe("not a url");
    expect(hubAddress("http://127.0.0.1:63580")).toBe("127.0.0.1:63580");
  });
});

describe("the header's pill of what the editor works on", () => {
  it("names the branch of the project open on a joined server", () => {
    const pill = editingPill({ ...server, editing: "feature/sales", editing_kind: "branch" });
    expect(pill).toMatchObject({ label: "feature/sales", kind: "branch" });
    expect(pill?.title).toContain("once the branch is merged");
  });

  it("names the live flows with the server's word", () => {
    const pill = editingPill({ ...server, editing: "Production", editing_kind: "live" });
    expect(pill).toMatchObject({ label: "Production", kind: "live" });
    expect(pill?.title).toBe("You are working on the live flows. What you save here is what runs.");
  });

  it("shows nothing off a joined server, or when the server does not say", () => {
    expect(editingPill({ ...desktop, editing: "main", editing_kind: "branch" })).toBeNull();
    expect(editingPill(server)).toBeNull();
    expect(editingPill(null)).toBeNull();
  });
});
