import {
  CATALOG_TAB_GROUP_KEYS,
  catalogTabs,
  type CatalogTabGroup,
} from "../../../views/CatalogView/catalogTabs";
import { AI_SETTINGS_GROUP_KEY } from "../../../views/AiSettingsView/aiSettingsTabs";
import {
  COMPUTE_TAB_GROUP_KEYS,
  computeTabs,
  type ComputeTabGroup,
} from "../../../views/ComputeView/computeTabs";

/** A ?tab= value a row stands for, with who may see that tab. */
export interface NavTab {
  key: string;
  requiresAdmin?: boolean;
  // An admin tab that everyone sees on a server that belongs to a hub (computeTabs.showsTab).
  onJoinedServer?: boolean;
}

export interface NavItem {
  // Unique in the menu; also the row's data-testid suffix.
  key: string;
  // Route name the row opens.
  name: string;
  labelKey: string;
  icon: string;
  // The page tabs the row is lit on; it opens the first one the person may see. Absent: lit on every tab.
  tabs?: NavTab[];
  // Where a row without `tabs` lands.
  query?: Record<string, string>;
  requiresAdmin?: boolean;
  hideInElectron?: boolean;
  dockerOnly?: boolean;
}

export interface NavSection {
  key: string;
  // Null for the unheaded rows at the top.
  labelKey: string | null;
  // What a headed section shows in the menu folded to icons, where it stands for its rows.
  icon?: string;
  items: NavItem[];
}

const catalogRows = (group: CatalogTabGroup): NavItem[] =>
  catalogTabs
    .filter((t) => t.group === group)
    .map((t) => ({
      key: t.key,
      name: "catalog",
      labelKey: t.sidebarKey,
      icon: t.icon,
      tabs: [{ key: t.key }],
    }));

// The browse tabs share one row: Favorites is reached from the catalog page's own tab bar.
const browseRow = (): NavItem => {
  const [first, ...rest] = catalogRows("browse");
  return { ...first, tabs: [...(first.tabs ?? []), ...rest.flatMap((r) => r.tabs ?? [])] };
};

const COMPUTE_ROWS: Record<ComputeTabGroup, Pick<NavItem, "key" | "labelKey" | "icon">> = {
  execution: {
    key: "compute",
    labelKey: COMPUTE_TAB_GROUP_KEYS.execution,
    icon: "fa-solid fa-server",
  },
  preferences: {
    key: "preferences",
    labelKey: COMPUTE_TAB_GROUP_KEYS.preferences,
    icon: "fa-solid fa-sliders",
  },
};

// One row per group of the Compute page, whose tab bar shows that group's tabs.
const computeRows = (): NavItem[] =>
  (Object.keys(COMPUTE_ROWS) as ComputeTabGroup[]).map((group) => ({
    ...COMPUTE_ROWS[group],
    name: "compute",
    tabs: computeTabs
      .filter((t) => t.group === group)
      .map((t) => ({
        key: t.key,
        requiresAdmin: t.requiresAdmin,
        onJoinedServer: t.onJoinedServer,
      })),
  }));

// One row per page: a page's own tab bar holds its sub-pages (connection types, AI tabs, compute tabs).
export const navSections: NavSection[] = [
  {
    key: "main",
    labelKey: null,
    items: [
      { key: "home", name: "home", labelKey: "menu.home", icon: "fa-solid fa-house" },
      {
        key: "designer",
        name: "designer",
        labelKey: "menu.designer",
        icon: "fa-solid fa-diagram-project",
      },
    ],
  },
  {
    key: "catalog",
    labelKey: CATALOG_TAB_GROUP_KEYS.browse,
    icon: "fa-solid fa-folder-tree",
    items: [browseRow(), ...catalogRows("analyze")],
  },
  {
    key: "operate",
    labelKey: CATALOG_TAB_GROUP_KEYS.operate,
    icon: "fa-solid fa-clock-rotate-left",
    items: catalogRows("operate"),
  },
  {
    key: "extend",
    labelKey: CATALOG_TAB_GROUP_KEYS.extend,
    icon: "fa-solid fa-puzzle-piece",
    items: [
      {
        key: "nodeDesigner",
        name: "nodeDesigner",
        labelKey: "menu.nodeDesigner",
        icon: "fa-solid fa-puzzle-piece",
      },
      ...catalogRows("extend"),
    ],
  },
  {
    key: "settings",
    labelKey: "menu.settings",
    icon: "fa-solid fa-gear",
    items: [
      {
        key: "connections",
        name: "connections",
        labelKey: "menu.connections",
        icon: "fa-solid fa-link",
        query: { tab: "overview" },
      },
      {
        key: "ai",
        name: "ai",
        labelKey: AI_SETTINGS_GROUP_KEY,
        icon: "fa-solid fa-wand-magic-sparkles",
        query: { tab: "providers" },
      },
      ...computeRows(),
      {
        key: "project",
        name: "project",
        labelKey: "menu.project",
        icon: "fa-solid fa-code-branch",
      },
      {
        key: "workspace",
        name: "workspace",
        labelKey: "menu.workspace",
        icon: "fa-solid fa-folder-open",
        dockerOnly: true,
      },
      {
        key: "groups",
        name: "groups",
        labelKey: "menu.groups",
        icon: "fa-solid fa-user-group",
        dockerOnly: true,
      },
      {
        key: "admin",
        name: "admin",
        labelKey: "menu.admin",
        icon: "fa-solid fa-users-cog",
        requiresAdmin: true,
        hideInElectron: true,
      },
    ],
  },
];
