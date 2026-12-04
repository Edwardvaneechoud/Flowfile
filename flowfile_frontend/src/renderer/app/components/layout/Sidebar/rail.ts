import { computed, ref } from "vue";
import { RAIL_DEFAULT_WIDTH, RAIL_NARROW_MAX_WIDTH, clampRailWidth } from "./railResize";

export const RAIL_KEY = "flowfile-sidebar-rail";
export const RAIL_WIDTH_KEY = "flowfile-sidebar-width";
/** Below this window width a page beside the open menu would have less room than its own layout expects. */
export const RAIL_NARROW_QUERY = `(max-width: ${RAIL_NARROW_MAX_WIDTH}px)`;
/** A phone-width window has no room for the menu beside a page: it opens over the page from the top bar. */
export const RAIL_PHONE_QUERY = "(max-width: 640px)";

function saved(): boolean {
  try {
    return window.localStorage.getItem(RAIL_KEY) === "collapsed";
  } catch {
    return false;
  }
}

function savedWidth(): number {
  try {
    return Number(window.localStorage.getItem(RAIL_WIDTH_KEY)) || RAIL_DEFAULT_WIDTH;
  } catch {
    return RAIL_DEFAULT_WIDTH;
  }
}

/** Whether the person folded the menu to icons; a browser keeps the choice. */
export const railCollapsed = ref(saved());

/** The width the person gave the open menu; a browser keeps it. */
export const railPreferredWidth = ref(savedWidth());

const hasWindow = typeof window !== "undefined";
// Module state for the app's lifetime: the listeners below are never removed.
const narrowMedia = hasWindow && window.matchMedia ? window.matchMedia(RAIL_NARROW_QUERY) : null;

/** Whether the window is too narrow for the open menu. */
export const railNarrow = ref(narrowMedia?.matches ?? false);
narrowMedia?.addEventListener("change", (event) => {
  railNarrow.value = event.matches;
});

const phoneMedia = hasWindow && window.matchMedia ? window.matchMedia(RAIL_PHONE_QUERY) : null;

/** Whether the menu is a drawer over the page, and whether that drawer is open. */
export const railPhone = ref(phoneMedia?.matches ?? false);
export const railDrawerOpen = ref(false);
phoneMedia?.addEventListener("change", (event) => {
  railPhone.value = event.matches;
  railDrawerOpen.value = false;
});

const windowWidth = ref(hasWindow ? window.innerWidth : 0);
if (hasWindow) {
  window.addEventListener("resize", () => {
    windowWidth.value = window.innerWidth;
  });
}

/** Whether the menu shows icons only. */
export const railFolded = computed(() => railCollapsed.value || railNarrow.value);

/** The open menu's width in this window: the preferred one, as far as the window allows. */
export const railWidth = computed(() =>
  clampRailWidth(railPreferredWidth.value, windowWidth.value),
);

/** Keeps the fold and the width for the next visit. */
export function saveRail() {
  try {
    window.localStorage.setItem(RAIL_KEY, railCollapsed.value ? "collapsed" : "open");
    window.localStorage.setItem(RAIL_WIDTH_KEY, String(railPreferredWidth.value));
  } catch {
    // A browser that keeps nothing still shows the menu as set for this page.
  }
}

export function toggleRail() {
  railCollapsed.value = !railCollapsed.value;
  saveRail();
}
