import type { NavItem, NavSection } from "./NavigationRoutes";
import { showsTab } from "../../../views/ComputeView/computeTabs";
import {
  catalogTabLocation,
  type CatalogLocationsByTab,
} from "../../../views/CatalogView/catalogLastLocation";

/** What decides which rows a person sees. */
export interface NavContext {
  isAdmin: boolean;
  isDesktopShell: boolean;
  isMultiUser: boolean;
  hubJoined: boolean;
  // The answer of project-store's showsProjectTab.
  showsProject: boolean;
}

function visibleItem(item: NavItem, ctx: NavContext): NavItem | null {
  if ((item.hideInElectron || item.dockerOnly) && ctx.isDesktopShell) return null;
  if (item.name === "project" && !ctx.showsProject) return null;
  // A workspace is a server's (docker or server mode); a pip install has none.
  if (item.name === "workspace" && !ctx.isMultiUser) return null;
  if (!showsTab(item, ctx.isAdmin, ctx.hubJoined)) return null;
  if (!item.tabs) return item;
  const tabs = item.tabs.filter((t) => showsTab(t, ctx.isAdmin, ctx.hubJoined));
  return tabs.length ? { ...item, tabs } : null;
}

/** The sections a person sees: each row with only the tabs they may open, empty sections left out. */
export function visibleSections(sections: NavSection[], ctx: NavContext): NavSection[] {
  return sections
    .map((section) => ({
      ...section,
      items: section.items.flatMap((item) => visibleItem(item, ctx) ?? []),
    }))
    .filter((section) => section.items.length > 0);
}

/**
 * The row lit for a route: the one holding its tab, else the row of that route that takes every
 * tab, else the route's first row (a tab no row names), else none.
 */
export function activeKey(
  sections: NavSection[],
  routeName: string | null | undefined,
  tab: string | null | undefined,
): string | null {
  const onRoute = sections.flatMap((s) => s.items).filter((item) => item.name === routeName);
  const holdsTab = tab ? onRoute.find((item) => item.tabs?.some((t) => t.key === tab)) : undefined;
  return (holdsTab ?? onRoute.find((item) => !item.tabs) ?? onRoute[0])?.key ?? null;
}

/** The section a row is in: the one lit in the menu folded to icons. */
export function sectionOfRow(sections: NavSection[], rowKey: string | null): string | null {
  if (rowKey === null) return null;
  return sections.find((s) => s.items.some((item) => item.key === rowKey))?.key ?? null;
}

export interface NavDestination {
  name: string;
  query?: Record<string, string>;
}

/** Where a row leads. A catalog row reopens where its tab was left, or the tab's root when it is the one shown. */
export function destination(
  item: NavItem,
  currentCatalogTab: string | null | undefined,
  byTab: CatalogLocationsByTab,
): NavDestination {
  const tab = item.tabs?.[0]?.key;
  if (!tab) return item.query ? { name: item.name, query: item.query } : { name: item.name };
  if (item.name === "catalog") {
    return { name: item.name, query: catalogTabLocation(tab, currentCatalogTab, byTab) };
  }
  return { name: item.name, query: { tab } };
}
