/**
 * Pop-out windows for the designer's panels: a flow's notebook, data preview or logs in its own
 * window, and the app's one AI assistant window (`lib/desktop.ts`: the shell's or the browser's).
 * Popping out is a move: the designer shows a stub or hides the tab for that flow (closes the
 * assistant dock) until the window comes back, so one window hosts a panel at a time. Each kind
 * says here what the designer does around the move. A flowless kind (`ai`) is keyed on flow id
 * `FLOWLESS_FLOW_ID` whatever a caller passes.
 */
import { computed } from "vue";
import { ElMessage } from "element-plus";
import { desktop, isDesktop, type PopoutMove, type PopoutRef } from "../../lib/desktop";
import router from "../router";
import {
  FLOWLESS_FLOW_ID,
  isFlowlessKind,
  isPopoutFlowId,
  POPOUT_TITLES,
  popoutWindowHash,
  popoutWindowName,
  type PopoutKind,
  type SelectionMessage,
} from "../../lib/popoutWindow";
import {
  setAssistantMoving,
  useAssistantBusy,
  useAssistantWork,
} from "../features/assistant/assistantBusy";
import { holdAssistantHandoff } from "../features/assistant/host/mainBridge";
import { useDrawerStore, type WindowPreview } from "../stores/drawer-store";
import { useEditorStore } from "../stores/editor-store";
import { useFlowStore } from "../stores/flow-store";

interface PopoutKindDef {
  /** Extra query for the window's route (the Data window's `node`). */
  windowQuery?: (flowId: number) => Record<string, string | number>;
  /** The designer's side of the move, once the window opened. */
  afterPopOut?: (flowId: number) => void;
  /** Reopen the panel in the designer after its window was closed on request. */
  bringBack: (flowId: number) => void;
  /** A window's "Return to designer": reopen the panel on that flow, switching to it when needed. */
  adoptReturn: (flowId: number) => void;
  /** The window went away without a Return or a "Bring back": the panel stays closed. */
  onClosed?: (flowId: number) => void;
  /** A tracked window's flow moved to a new id (a Save As). */
  onRekey?: (from: number, to: number) => void;
  /** The window is told the node the designer sent it (`selectionFor`). */
  followsSelection?: boolean;
}

/** The designer shows that flow, on its own page. */
function showFlow(flowId: number): void {
  useFlowStore().setFlowId(flowId);
  if (router.currentRoute.value.name !== "designer") void router.push({ name: "designer" });
}

/** What the flow's Data window shows, as the designer last sent it. */
function windowPreview(flowId: number): WindowPreview | undefined {
  return useDrawerStore().popoutPreview[flowId];
}

/** The node the flow's Data window showed, taken back: what a Return reopens the dock on. */
function takeWindowNode(flowId: number): number | undefined {
  const nodeId = windowPreview(flowId)?.nodeId;
  useDrawerStore().forgetPopoutPreview(flowId);
  return nodeId;
}

// `null` would mark a kind that has no window yet; the record keeps the table exhaustive.
const KINDS: Record<PopoutKind, PopoutKindDef | null> = {
  notebook: {
    afterPopOut: () => useEditorStore().setCodeGeneratorVisibility(false),
    bringBack: () => useEditorStore().openCodePane("notebook"),
    adoptReturn: (flowId) => {
      showFlow(flowId);
      useEditorStore().openCodePane("notebook");
    },
  },
  table: {
    followsSelection: true,
    windowQuery: (): Record<string, number> => {
      const nodeId = useDrawerStore().previewNodeId;
      return nodeId === null ? {} : { node: nodeId };
    },
    afterPopOut: (flowId) => useDrawerStore().divertPreviewToWindow(flowId),
    bringBack: (flowId) =>
      useDrawerStore().requestDock({ flowId, tab: "data", nodeId: takeWindowNode(flowId) }),
    adoptReturn: (flowId) => {
      const nodeId = takeWindowNode(flowId);
      showFlow(flowId);
      useDrawerStore().requestDock({ flowId, tab: "data", nodeId });
    },
    onClosed: (flowId) => useDrawerStore().forgetPopoutPreview(flowId),
    onRekey: (from, to) => useDrawerStore().movePopoutPreview(from, to),
  },
  logs: {
    afterPopOut: () => useEditorStore().hideLogViewer(),
    bringBack: (flowId) => useDrawerStore().requestDock({ flowId, tab: "logs" }),
    adoptReturn: (flowId) => {
      showFlow(flowId);
      useDrawerStore().requestDock({ flowId, tab: "logs" });
    },
    // A run while the window was out set the viewer flag; the dock must not spring open on a close.
    onClosed: () => useEditorStore().hideLogViewer(),
  },
  // One window for the app; it is handed this window's conversation, whose stores park meanwhile.
  ai: {
    afterPopOut: () => {
      useEditorStore().closeAiDrawer();
      holdAssistantHandoff();
    },
    bringBack: () => useEditorStore().openAiDrawer(),
    adoptReturn: () => useEditorStore().openAiDrawer(),
  },
};

let installed = false;

/**
 * A window went away. After a Return or a "Bring back" the mark is already clear and the dock
 * request filed, so the shell's later close report changes nothing.
 */
function onClosed({ kind, flowId }: PopoutRef): void {
  const editorStore = useEditorStore();
  if (!editorStore.isPoppedOut(kind, flowId)) return;
  editorStore.clearPoppedOut(kind, flowId);
  KINDS[kind]?.onClosed?.(flowId);
}

function onReturned({ kind, flowId }: PopoutRef): void {
  useEditorStore().clearPoppedOut(kind, flowId);
  KINDS[kind]?.adoptReturn(flowId);
}

/** A tracked window's flow moved (a Save As): the mark follows; an untracked or flowless window stays as it is. */
function moveMark({ kind, from, to }: PopoutMove): void {
  if (isFlowlessKind(kind)) return;
  const editorStore = useEditorStore();
  if (!editorStore.isPoppedOut(kind, from)) return;
  editorStore.clearPoppedOut(kind, from);
  editorStore.markPoppedOut(kind, to);
  KINDS[kind]?.onRekey?.(from, to);
}

/** What a window following the canvas is told: the node the designer sent it, and how often. */
export function selectionFor(flowId: number): SelectionMessage {
  const preview = windowPreview(flowId);
  return {
    type: "selection",
    previewNodeId: preview?.nodeId ?? null,
    previewToken: preview?.token ?? 0,
  };
}

function sendSelection({ kind, flowId }: PopoutRef): void {
  void desktop
    .postToPopoutWindow(kind, flowId, selectionFor(flowId))
    .catch((error) =>
      console.warn(`[popout] selection not delivered to the ${kind} window:`, error),
    );
}

/** Tell every popped-out window of the flow that follows the canvas; `Canvas` calls this on a change. */
export function broadcastSelection(flowId: number): void {
  if (flowId <= 0) return;
  const editorStore = useEditorStore();
  for (const kind of Object.keys(KINDS) as PopoutKind[]) {
    if (KINDS[kind]?.followsSelection && editorStore.isPoppedOut(kind, flowId)) {
      sendSelection({ kind, flowId });
    }
  }
}

// A window listens now (it just opened or reloaded): a following kind gets the current selection.
function onReady(ref: PopoutRef): void {
  if (KINDS[ref.kind]?.followsSelection) sendSelection(ref);
}

/**
 * Once per window, from `AppLayout`: follow closed, returned, rekeyed and ready pop-outs, adopt the
 * ones already open (desktop: the shell's registry; web: the windows that answer this page's
 * announcement after a reload). The marks follow only what the windows report (the shell's registry, the
 * opener's handle map), never this window's own feed, so they cannot run ahead of a pop-out that
 * has not followed a Save As yet.
 */
export function installPopoutListeners(): void {
  if (installed) return;
  installed = true;
  void desktop.onPopoutWindowClosed(onClosed);
  void desktop.onPopoutWindowReturned(onReturned);
  void desktop.onPopoutWindowRekeyed(moveMark);
  void desktop.onPopoutWindowReady(onReady);
  void desktop.onPopoutWindowAdopted(({ kind, flowId }) =>
    useEditorStore().markPoppedOut(kind, flowId),
  );
  void desktop
    .listPopoutWindows()
    .then((open) => {
      for (const { kind, flowId } of open) useEditorStore().markPoppedOut(kind, flowId);
    })
    .catch(() => undefined);
  desktop.announceToPopoutWindows();
}

export function _resetForTests(): void {
  installed = false;
}

export function usePopout(kind: PopoutKind) {
  const editorStore = useEditorStore();
  const def = KINDS[kind];
  const title = POPOUT_TITLES[kind];
  const idOf = (flowId: number): number => (isFlowlessKind(kind) ? FLOWLESS_FLOW_ID : flowId);

  /** Opens the window; `proceed`, asked once it is open, can still call the move off (it closes). */
  async function popOut(
    requested: number,
    { proceed }: { proceed?: () => boolean } = {},
  ): Promise<boolean> {
    const flowId = idOf(requested);
    if (!def) {
      console.error(`No ${title} window exists yet`);
      return false;
    }
    if (!isPopoutFlowId(kind, flowId)) {
      console.error(`No flow to open the ${title} window on`);
      return false;
    }
    try {
      await desktop.openPopoutWindow(kind, flowId, {
        hash: popoutWindowHash(kind, flowId, def.windowQuery?.(flowId) ?? {}),
        name: popoutWindowName(kind, flowId),
      });
    } catch (error) {
      console.error(`Could not open the ${title} window:`, error);
      // On the web the only refusal is the browser's pop-up blocker.
      const message = isDesktop
        ? `Could not open the ${title} window.`
        : `The browser blocked the ${title} window. Allow pop-ups for this site and try again.`;
      ElMessage.error({ message, showClose: true });
      return false;
    }
    if (proceed && !proceed()) {
      await desktop.closePopoutWindow(kind, flowId).catch(() => undefined);
      return false;
    }
    editorStore.markPoppedOut(kind, flowId);
    def.afterPopOut?.(flowId);
    return true;
  }

  async function focus(flowId: number): Promise<void> {
    await desktop.focusPopoutWindow(kind, idOf(flowId)).catch(() => undefined);
  }

  async function bringBack(requested: number): Promise<void> {
    const flowId = idOf(requested);
    await desktop.closePopoutWindow(kind, flowId).catch(() => undefined);
    editorStore.clearPoppedOut(kind, flowId);
    def?.bringBack(flowId);
  }

  return {
    popOut,
    focus,
    bringBack,
    isPoppedOut: (flowId: number) => editorStore.isPoppedOut(kind, idOf(flowId)),
  };
}

/**
 * The AI assistant's window, one for the whole app: no flow id to pass. A second pop out focuses
 * the window that is out instead of opening another; none opens while a response is in flight.
 */
export function useAssistantPopout() {
  const editorStore = useEditorStore();
  const popout = usePopout("ai");
  const busy = useAssistantBusy();
  const work = useAssistantWork();
  const isPoppedOut = computed(() => editorStore.isPoppedOut("ai", FLOWLESS_FLOW_ID));

  /** Nothing starts while the window opens; work that started anyway (an entry) calls the move off. */
  async function popOut(): Promise<boolean> {
    if (isPoppedOut.value) {
      await popout.focus(FLOWLESS_FLOW_ID);
      return true;
    }
    if (busy.value) return false;
    setAssistantMoving(true);
    try {
      return await popout.popOut(FLOWLESS_FLOW_ID, { proceed: () => work.value === null });
    } finally {
      setAssistantMoving(false);
    }
  }

  return {
    isPoppedOut,
    popOut,
    focus: () => popout.focus(FLOWLESS_FLOW_ID),
    bringBack: () => popout.bringBack(FLOWLESS_FLOW_ID),
  };
}
