/**
 * Pop-out windows: one flow's notebook, data preview or logs in its own window
 * (`#/notebook?flow=<id>`, `#/popout/<kind>?flow=<id>`), or the app's one AI assistant window
 * (`#/popout/ai`, a flowless kind), opened as a second browser window or a native desktop window.
 * Pure and dependency-free, so `desktop.ts`, the client id (read at module load) and the views can
 * share them without pulling in the stores.
 */

import { scopedKey } from "../config/basePath";

export const POPOUT_KINDS = ["notebook", "table", "logs", "ai"] as const;

export type PopoutKind = (typeof POPOUT_KINDS)[number];

export const isPopoutKind = (value: unknown): value is PopoutKind =>
  typeof value === "string" && (POPOUT_KINDS as readonly string[]).includes(value);

/** Each kind's window route. `clientId.ts` keys its storage on these, so every kind must be here. */
export const POPOUT_ROUTES: Record<PopoutKind, string> = {
  notebook: "/notebook",
  table: "/popout/table",
  logs: "/popout/logs",
  ai: "/popout/ai",
};

export const POPOUT_TITLES: Record<PopoutKind, string> = {
  notebook: "Notebook",
  table: "Data",
  logs: "Logs",
  ai: "AI Assistant",
};

/** Kinds with one window for the whole app rather than one per flow. */
export const FLOWLESS_KINDS: readonly PopoutKind[] = ["ai"];

/** The flow id a flowless kind carries on the wire, so the shell's `(kind, flow id)` key stays one shape. */
export const FLOWLESS_FLOW_ID = 0;

export const isFlowlessKind = (kind: PopoutKind): boolean => FLOWLESS_KINDS.includes(kind);

/** A flow id a window of this kind can have: `0` for a flowless kind, else a positive integer. */
export const isPopoutFlowId = (kind: PopoutKind, flowId: unknown): flowId is number =>
  isFlowlessKind(kind)
    ? flowId === FLOWLESS_FLOW_ID
    : typeof flowId === "number" && Number.isInteger(flowId) && flowId > 0;

/** A window's size in logical pixels, and the smallest it may be made. */
export interface PopoutSize {
  width: number;
  height: number;
  minWidth: number;
  minHeight: number;
}

const PANEL_SIZE: PopoutSize = { width: 1100, height: 800, minWidth: 720, minHeight: 500 };

/** Each kind's size when nothing is remembered: the assistant is a narrow companion window. */
export const POPOUT_SIZES: Record<PopoutKind, PopoutSize> = {
  notebook: PANEL_SIZE,
  table: PANEL_SIZE,
  logs: PANEL_SIZE,
  ai: { width: 440, height: 760, minWidth: 360, minHeight: 480 },
};

/** Web mode's `window.open` features for a window of this size. */
export const popoutWindowFeatures = (size: { width: number; height: number }): string =>
  `popup=yes,width=${Math.round(size.width)},height=${Math.round(size.height)}`;

/** True for the hash of a pop-out window's URL (`#/notebook?flow=3`, `#/popout/logs?flow=3`). */
export const isPopoutHash = (hash: string): boolean =>
  POPOUT_KINDS.some((kind) => {
    const route = `#${POPOUT_ROUTES[kind]}`;
    return hash === route || hash.startsWith(`${route}?`);
  });

/** The `window.open` target name of a flow's window of one kind (one name for a flowless kind): reopening focuses it instead of adding one. */
export const popoutWindowName = (kind: PopoutKind, flowId: number): string =>
  scopedKey(isFlowlessKind(kind) ? `flowfile-${kind}` : `flowfile-${kind}-${flowId}`);

/**
 * The route hash of a flow's window of one kind (`#/notebook?flow=4`), or of a flowless kind's
 * window (`#/popout/ai`, no `flow`): what the desktop shell opens the window on.
 */
export const popoutWindowHash = (
  kind: PopoutKind,
  flowId: number,
  query: Record<string, string | number> = {},
): string => {
  const params = new URLSearchParams(isFlowlessKind(kind) ? {} : { flow: String(flowId) });
  for (const [key, value] of Object.entries(query)) params.set(key, String(value));
  const search = params.toString();
  return search ? `#${POPOUT_ROUTES[kind]}?${search}` : `#${POPOUT_ROUTES[kind]}`;
};

/** The full window URL for this page's origin and path (web mode's `window.open`). */
export const popoutWindowUrl = (
  hash: string,
  location: { origin: string; pathname: string },
): string => `${location.origin}${location.pathname}${hash}`;

/** The flow id in the route query, or -1 when it is missing or not a positive integer. */
export const parseFlowQuery = (value: unknown): number => {
  const raw = Array.isArray(value) ? value[0] : value;
  if (typeof raw !== "string" && typeof raw !== "number") return -1;
  const id = Number(raw);
  return Number.isInteger(id) && id > 0 ? id : -1;
};

/** What the window calls the flow: the label the designer's tab bar shows. */
export const flowLabel = (flow: { name: string; display_name?: string | null }): string =>
  flow.display_name || flow.name;

export const windowTitle = (kind: PopoutKind, label: string | null | undefined): string =>
  label ? `${POPOUT_TITLES[kind]} – ${label}` : POPOUT_TITLES[kind];

/**
 * What the designer sends a window that follows the canvas: the node it previews for the flow and
 * the designer's count of sends for that flow, so a repeated node is a re-read, not a no-op.
 */
export interface SelectionMessage {
  type: "selection";
  previewNodeId: number | null;
  previewToken: number;
}

/** What the designer sends the assistant window; the body is the assistant's to read. */
export interface AssistantMessage {
  type: "assistant";
  body: Record<string, unknown>;
}

export type PopoutMessage = SelectionMessage | AssistantMessage;

/** An object made by an object literal or `JSON.parse`, not an array, class instance or null. */
export const isPlainObject = (value: unknown): value is Record<string, unknown> => {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
};

export const isPopoutMessage = (value: unknown): value is PopoutMessage => {
  if (!isPlainObject(value)) return false;
  if (value.type === "assistant") return isPlainObject(value.body);
  return (
    value.type === "selection" &&
    (value.previewNodeId === null || typeof value.previewNodeId === "number") &&
    typeof value.previewToken === "number"
  );
};

/** A pop-out window's message to the designer: a plain object with a string `type`, the rest the receiver's to check. */
export type PopoutCommand = { type: string } & Record<string, unknown>;

export const isPopoutCommand = (value: unknown): value is PopoutCommand =>
  isPlainObject(value) && typeof value.type === "string";
