// Single source of truth for the AI settings sections shown in the
// AiSettingsView header tab bar; the side menu (NavigationRoutes) has one AI row.
// Keep this file dependency-free (pure data) so it can be imported from the
// sidebar without risking an import cycle.

export const AI_SETTINGS_TAB_KEYS = ["providers", "assistant", "history", "server"] as const;

export type AiSettingsTabKey = (typeof AI_SETTINGS_TAB_KEYS)[number];

/** Old ?tab= values that still resolve (the on-device model used to be its own tab). */
export const AI_SETTINGS_TAB_ALIASES: Record<string, AiSettingsTabKey> = {
  local: "providers",
};

/** The side menu's label (i18n key) for the AI row. */
export const AI_SETTINGS_GROUP_KEY = "menu.settingsGroupAi";

export interface AiSettingsTabDef {
  key: AiSettingsTabKey; // also the ?tab= query value
  label: string; // header tab label
  icon: string; // FontAwesome class
}

export const aiSettingsTabs: AiSettingsTabDef[] = [
  {
    key: "providers",
    label: "Providers",
    icon: "fa-solid fa-plug",
  },
  {
    key: "assistant",
    label: "Assistant",
    icon: "fa-solid fa-wand-magic-sparkles",
  },
  {
    key: "history",
    label: "History",
    icon: "fa-solid fa-clock-rotate-left",
  },
  {
    // For an administrator of a server with several users: its AI policy and what AI read.
    key: "server",
    label: "Server",
    icon: "fa-solid fa-server",
  },
];
