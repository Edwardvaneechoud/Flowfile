import { describe, expect, it } from "vitest";
import { navSections } from "./NavigationRoutes";
import {
  activeKey,
  destination,
  sectionOfRow,
  visibleSections,
  type NavContext,
} from "./sidebarNav";

const desktop: NavContext = {
  isAdmin: true,
  isDesktopShell: true,
  isMultiUser: false,
  hubJoined: false,
  showsProject: true,
};
const serverAdmin: NavContext = { ...desktop, isDesktopShell: false, isMultiUser: true };
const serverUser: NavContext = { ...serverAdmin, isAdmin: false, showsProject: false };

const keys = (ctx: NavContext) =>
  Object.fromEntries(
    visibleSections(navSections, ctx).map((s) => [s.key, s.items.map((i) => i.key)]),
  );
const row = (ctx: NavContext, key: string) =>
  visibleSections(navSections, ctx)
    .flatMap((s) => s.items)
    .find((i) => i.key === key);

describe("visibleSections", () => {
  it("lists one row per page on the desktop", () => {
    expect(keys(desktop)).toEqual({
      main: ["home", "designer"],
      catalog: ["catalog", "sql", "notebook", "visuals"],
      operate: ["runs", "schedules", "alerts", "apis"],
      extend: ["nodeDesigner", "customNodes", "community"],
      settings: ["connections", "ai", "compute", "preferences", "project"],
    });
  });

  it("adds the server's pages for an administrator of a multi-user server", () => {
    expect(keys(serverAdmin).settings).toEqual([
      "connections",
      "ai",
      "compute",
      "preferences",
      "project",
      "workspace",
      "groups",
      "admin",
    ]);
  });

  it("leaves out user management, and the project until the server offers it, for anyone else", () => {
    expect(keys(serverUser).settings).toEqual([
      "connections",
      "ai",
      "compute",
      "preferences",
      "workspace",
      "groups",
    ]);
    expect(keys({ ...serverUser, showsProject: true }).settings).toContain("project");
  });

  it("has no workspace on a pip install, which is no server", () => {
    expect(keys({ ...desktop, isDesktopShell: false }).settings).not.toContain("workspace");
  });

  it("keeps on a row only the tabs the person may open", () => {
    const tabs = (ctx: NavContext, key: string) => row(ctx, key)?.tabs?.map((t) => t.key);
    expect(tabs(serverAdmin, "compute")).toEqual(["kernels", "backends"]);
    expect(tabs(serverAdmin, "preferences")).toEqual(["hub", "privacy", "backups"]);
    expect(tabs(serverUser, "compute")).toEqual(["kernels"]);
    expect(tabs(serverUser, "preferences")).toEqual(["privacy"]);
    expect(tabs({ ...serverUser, hubJoined: true }, "preferences")).toEqual(["hub", "privacy"]);
  });

  it("gives every row a key of its own", () => {
    const all = navSections.flatMap((s) => s.items.map((i) => i.key));
    expect(new Set(all).size).toBe(all.length);
  });
});

describe("activeKey", () => {
  const shown = visibleSections(navSections, serverAdmin);

  it("lights the row that holds the page's tab", () => {
    expect(activeKey(shown, "catalog", "sql")).toBe("sql");
    expect(activeKey(shown, "catalog", "favorites")).toBe("catalog");
    expect(activeKey(shown, "catalog", "community")).toBe("community");
    expect(activeKey(shown, "compute", "backends")).toBe("compute");
    expect(activeKey(shown, "compute", "backups")).toBe("preferences");
  });

  it("lights a row without tabs on every tab of its page", () => {
    expect(activeKey(shown, "connections", "database")).toBe("connections");
    expect(activeKey(shown, "ai", "assistant")).toBe("ai");
    expect(activeKey(shown, "designer", undefined)).toBe("designer");
  });

  it("falls back to the page's first row for a tab no row names", () => {
    expect(activeKey(shown, "catalog", "dashboards")).toBe("catalog");
    expect(activeKey(shown, "catalog", undefined)).toBe("catalog");
    expect(activeKey(visibleSections(navSections, serverUser), "compute", "backends")).toBe(
      "compute",
    );
  });

  it("lights nothing on a page the menu does not list", () => {
    expect(activeKey(shown, "templates", undefined)).toBeNull();
  });
});

describe("the menu folded to icons", () => {
  const shown = visibleSections(navSections, serverAdmin);

  it("gives every headed section an icon to stand for its rows, and the top rows none", () => {
    for (const section of navSections) {
      expect(Boolean(section.icon), section.key).toBe(section.labelKey !== null);
    }
  });

  it("lights the section the current row is in", () => {
    expect(sectionOfRow(shown, "sql")).toBe("catalog");
    expect(sectionOfRow(shown, "runs")).toBe("operate");
    expect(sectionOfRow(shown, "nodeDesigner")).toBe("extend");
    expect(sectionOfRow(shown, "preferences")).toBe("settings");
    expect(sectionOfRow(shown, "home")).toBe("main");
    expect(sectionOfRow(shown, null)).toBeNull();
  });
});

describe("destination", () => {
  it("opens a page's first tab the person may see", () => {
    expect(destination(row(serverAdmin, "preferences")!, undefined, {})).toEqual({
      name: "compute",
      query: { tab: "hub" },
    });
    expect(destination(row(serverUser, "preferences")!, undefined, {})).toEqual({
      name: "compute",
      query: { tab: "privacy" },
    });
    expect(destination(row(desktop, "connections")!, undefined, {})).toEqual({
      name: "connections",
      query: { tab: "overview" },
    });
    expect(destination(row(desktop, "home")!, undefined, {})).toEqual({ name: "home" });
  });

  it("reopens a catalog tab where it was left, and its root when it is the tab shown", () => {
    const byTab = { sql: { tab: "sql", tableId: "7" } };
    const sql = row(desktop, "sql")!;
    expect(destination(sql, "runs", byTab).query).toEqual({ tab: "sql", tableId: "7" });
    expect(destination(sql, "sql", byTab).query).toEqual({ tab: "sql" });
    expect(destination(row(desktop, "catalog")!, "favorites", byTab).query).toEqual({
      tab: "catalog",
    });
  });
});
