// Single source of truth for the Compute sections shown in the ComputeView
// header tab bar and the side menu's Compute and Preferences rows (NavigationRoutes). Keep this file
// dependency-free (pure data) so it can be imported from the sidebar without
// risking an import cycle.

export const COMPUTE_TAB_KEYS = ["kernels", "backends", "hub", "privacy", "backups"] as const;

export type ComputeTabKey = (typeof COMPUTE_TAB_KEYS)[number];

/** Old ?tab= values that still resolve (the warm pool used to be its own Performance tab). */
export const COMPUTE_TAB_ALIASES: Record<string, ComputeTabKey> = {
  performance: "backends",
};

/** The tab a ?tab= value names, retired aliases included; null when it names none. */
export function resolveComputeTab(value: unknown): ComputeTabKey | null {
  if (typeof value !== "string") return null;
  if ((COMPUTE_TAB_KEYS as ReadonlyArray<string>).includes(value)) return value as ComputeTabKey;
  return COMPUTE_TAB_ALIASES[value] ?? null;
}

// "preferences" is app-wide settings parked under Compute until they earn their own route.
export type ComputeTabGroup = "execution" | "preferences";

/** The side menu's row labels (i18n keys), keyed by tab group. */
export const COMPUTE_TAB_GROUP_KEYS: Record<ComputeTabGroup, string> = {
  execution: "menu.compute",
  preferences: "menu.computeGroupPreferences",
};

export interface ComputeTabDef {
  key: ComputeTabKey; // also the ?tab= query value
  label: string; // header tab label
  icon: string; // FontAwesome class
  group: ComputeTabGroup; // the side-menu row the tab belongs to; the tab bar shows one group at a time
  requiresAdmin?: boolean; // hide from nav + tab bar for non-admins
  onJoinedServer?: boolean; // shown to everyone on a server that belongs to a hub, where the tab only reads
}

/** Whether a person sees a tab: an admin every one, anyone else those open to all and, on a hub's server, its Hub tab. */
export function showsTab(
  tab: Pick<ComputeTabDef, "requiresAdmin" | "onJoinedServer">,
  isAdmin: boolean,
  joined: boolean,
): boolean {
  return !tab.requiresAdmin || isAdmin || (!!tab.onJoinedServer && joined);
}

export const computeTabs: ComputeTabDef[] = [
  {
    key: "kernels",
    label: "Python Kernels",
    icon: "fa-brands fa-python",
    group: "execution",
  },
  {
    key: "backends",
    label: "Backends",
    icon: "fa-solid fa-network-wired",
    group: "execution",
    requiresAdmin: true,
  },
  {
    key: "hub",
    label: "Hub",
    icon: "fa-solid fa-tower-broadcast",
    group: "preferences",
    requiresAdmin: true,
    onJoinedServer: true,
  },
  {
    key: "privacy",
    label: "Privacy",
    icon: "fa-solid fa-shield-halved",
    group: "preferences",
  },
  {
    key: "backups",
    label: "Backups",
    icon: "fa-solid fa-database",
    group: "preferences",
    requiresAdmin: true,
  },
];
