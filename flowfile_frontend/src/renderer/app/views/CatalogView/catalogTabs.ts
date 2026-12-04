// Single source of truth for the Catalog sections shown in the CatalogView
// header tab bar and the side menu's rows (NavigationRoutes). Keep this file
// dependency-free (pure data) so it can be imported from the sidebar without
// risking an import cycle.

export const CATALOG_TAB_KEYS = [
  "catalog",
  "favorites",
  "sql",
  "notebook",
  "visuals",
  "runs",
  "schedules",
  "alerts",
  "apis",
  "customNodes",
  "community",
] as const;

export type CatalogTabKey = (typeof CATALOG_TAB_KEYS)[number];

/** The APIs tab's sub-views, the ?apiView= query values. */
export const API_VIEWS = ["endpoints", "consumers", "delta-sharing"] as const;

export type ApiView = (typeof API_VIEWS)[number];

export type CatalogTabGroup = "browse" | "analyze" | "operate" | "extend";

/** The side menu's section labels (i18n keys), keyed by tab group; browse and analyze share the Catalog section. */
export const CATALOG_TAB_GROUP_KEYS: Record<CatalogTabGroup, string> = {
  browse: "menu.catalog",
  analyze: "menu.catalog",
  operate: "menu.catalogGroupOperate",
  extend: "menu.catalogGroupExtend",
};

/** Tab-bar group captions (plain text, like each tab's `label`). */
export const CATALOG_TAB_GROUP_LABELS: Record<CatalogTabGroup, string> = {
  browse: "Browse",
  analyze: "Analyze",
  operate: "Operate",
  extend: "Extend",
};

export interface CatalogTabDef {
  key: CatalogTabKey; // also the ?tab= query value
  label: string; // header tab label
  icon: string; // FontAwesome class
  sidebarKey: string; // i18n key for the side menu's row label
  group: CatalogTabGroup; // tab-bar cluster; a divider renders between groups
}

// Ordered as a workflow: find data, work with it, operate/monitor it, extend
// the platform. Reordering is safe — every consumer addresses tabs by key.
export const catalogTabs: CatalogTabDef[] = [
  {
    key: "catalog",
    label: "Catalog",
    icon: "fa-solid fa-folder-tree",
    sidebarKey: "menu.catalogBrowse",
    group: "browse",
  },
  {
    key: "favorites",
    label: "Favorites",
    icon: "fa-solid fa-star",
    sidebarKey: "menu.catalogFavorites",
    group: "browse",
  },
  {
    key: "sql",
    label: "SQL",
    icon: "fa-solid fa-code",
    sidebarKey: "menu.catalogSql",
    group: "analyze",
  },
  {
    key: "notebook",
    label: "Notebook",
    icon: "fa-solid fa-book",
    sidebarKey: "menu.catalogNotebook",
    group: "analyze",
  },
  {
    key: "visuals",
    label: "Dashboards",
    icon: "fa-solid fa-chart-pie",
    sidebarKey: "menu.catalogVisuals",
    group: "analyze",
  },
  {
    key: "runs",
    label: "Run History",
    icon: "fa-solid fa-clock-rotate-left",
    sidebarKey: "menu.catalogRuns",
    group: "operate",
  },
  {
    key: "schedules",
    label: "Schedules",
    icon: "fa-solid fa-calendar-days",
    sidebarKey: "menu.catalogSchedules",
    group: "operate",
  },
  {
    key: "alerts",
    label: "Alerts",
    icon: "fa-solid fa-bell",
    sidebarKey: "menu.catalogAlerts",
    group: "operate",
  },
  {
    key: "apis",
    label: "APIs",
    icon: "fa-solid fa-plug",
    sidebarKey: "menu.catalogApis",
    group: "operate",
  },
  {
    key: "customNodes",
    label: "Custom Nodes",
    icon: "fa-solid fa-cube",
    sidebarKey: "menu.catalogCustomNodes",
    group: "extend",
  },
  {
    key: "community",
    label: "Community Nodes",
    icon: "fa-solid fa-store",
    sidebarKey: "menu.catalogCommunity",
    group: "extend",
  },
];

// Page sections: the catalog's own tabs are browse/analyze/operate; the extend tabs are the
// side menu's Extend rows and render without the catalog tree or its controls.
// CatalogView's tab bar shows one section at a time.
export type CatalogSection = "catalog" | "extend";

export const CATALOG_SECTION_GROUPS: Record<CatalogSection, readonly CatalogTabGroup[]> = {
  catalog: ["browse", "analyze", "operate"],
  extend: ["extend"],
};

export function catalogSectionOf(group: CatalogTabGroup): CatalogSection {
  return (Object.keys(CATALOG_SECTION_GROUPS) as CatalogSection[]).find((s) =>
    CATALOG_SECTION_GROUPS[s].includes(group),
  ) as CatalogSection;
}

export function catalogSectionOfTab(key: string | undefined): CatalogSection | null {
  const tab = catalogTabs.find((t) => t.key === key);
  return tab ? catalogSectionOf(tab.group) : null;
}

export function catalogTabsInSection(section: CatalogSection): CatalogTabDef[] {
  return catalogTabs.filter((t) => CATALOG_SECTION_GROUPS[section].includes(t.group));
}

/** The Schedules tab's count: the schedules the tab lists, a remote catalog's included; null until the screen has
 * loaded. The catalog stats count only this machine's own. */
export function schedulesBadge(loaded: boolean, listed: readonly unknown[]): number | null {
  return loaded ? listed.length : null;
}
