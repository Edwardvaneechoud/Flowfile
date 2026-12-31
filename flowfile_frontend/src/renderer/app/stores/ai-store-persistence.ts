// Browser-side persistence for the AI drawer.
//
// Pure helpers — no Vue/Pinia deps — so they're easy to unit-test
// without jsdom. Two buckets, both in `localStorage` so state survives
// Electron app restart / browser close:
//
//   1. Conversation chat trail: `flowfile.ai.chat.v2.{conversationId}`
//      (defaulting to `"default"`), scoped by base path via `scopedKey`.
//      One conversation across every page and flow; the suffix leaves room
//      for multiple conversations later without changing the key shape.
//      On first load, any legacy per-flow `flowfile.ai.chat.v1.*` buckets
//      under the same base path are merged in time order, carry duplicates
//      dropped, capped at `MAX_PERSISTED_MESSAGES`, written to v2, and
//      removed only once the v2 write succeeds. Where people sign in the key
//      names the user (`flowfile.ai.chat.v2.user.<name>.default`) and the
//      user-less buckets are removed, never migrated.
//   2. Device-wide AI settings: `flowfile.ai.settings.v1` — provider/model
//      choice, the simple-tier split and the agent behaviour toggles. These
//      are preferences, not conversation state, so they live in one bucket.
//      Older builds stored them inside the v1 chat blob; `loadPersistedAiState`
//      still reads those legacy fields so the store can migrate them once,
//      but `persistAiState` no longer writes them.
//
// `StorageLike` is the injection seam so the vitest suite stays
// node-only and the same call sites can target an in-memory mock for
// per-test isolation.

import { scopedKey } from "../../config/basePath";
import { isSent } from "../features/ai/frame/sentLine";
import type { AiMode, PromotionBanner } from "../features/ai/chatTrail";
import { isAssistantParked } from "../features/assistant/assistantParking";
import type { ChatMessage } from "./ai-store";
import { isAiMode } from "./ai-mode-persistence";
import { parseAttachments, type Attachments } from "./ask-attachments";
import { isNumberList, isPlainObject, isPositiveInteger } from "./stateGuards";

export const DEFAULT_CONVERSATION_ID = "default";
export const PERSISTENCE_KEY = scopedKey("flowfile.ai.chat.v2");
export const LEGACY_V1_PERSISTENCE_KEY = scopedKey("flowfile.ai.chat.v1");
export const SETTINGS_PERSISTENCE_KEY = "flowfile.ai.settings.v1";
export const MAX_PERSISTED_MESSAGES = 200;

/**
 * Whose conversation a bucket is: `undefined` on the single-user desktop (the device's own key), the
 * signed-in user's name where people sign in, `null` while no one is signed in there (nothing kept).
 */
export type StorageOwner = string | null | undefined;

/** Conversation-scoped storage key under the active base path, per user where people sign in. */
export const chatPersistenceKey = (
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: string,
): string =>
  owner === undefined
    ? `${PERSISTENCE_KEY}.${conversationId}`
    : `${PERSISTENCE_KEY}.user.${encodeURIComponent(owner)}.${conversationId}`;

/** On an install with a sign-in, the buckets kept before chats were per user belong to no one: removed. */
const removeUserlessBuckets = (store: StorageLike): void => {
  const v1 = `${LEGACY_V1_PERSISTENCE_KEY}.`;
  const v2 = `${PERSISTENCE_KEY}.`;
  const userKeys = `${PERSISTENCE_KEY}.user.`;
  for (const key of listStorageKeys(store)) {
    if (key.startsWith(v1) || (key.startsWith(v2) && !key.startsWith(userKeys))) {
      try {
        store.removeItem(key);
      } catch {
        // best effort
      }
    }
  }
};

export type PersistedAgentSurface = "agent_complex" | "agent_staged" | "agent_live";

/** What Simple build asks the model for: FlowFrame ``code`` (the default) or
 * the node-settings ``json`` of earlier releases. */
export type PersistedSimpleBuildOutput = "code" | "json";

/** Device-wide AI preferences. Every field is nullable: `null` means
 * "not set, use the store default". */
export interface PersistedAiSettings {
  selectedProvider: string | null;
  selectedModel: string | null;
  /** **LEGACY** — the old "simple tier" for cron and settings autocomplete. Read once so
   * the store can carry it over into ``surfaceModels``; never written. */
  splitModels?: boolean | null;
  simpleProvider?: string | null;
  simpleModel?: string | null;
  /** User-selected agent surface. `null` → the store default (``agent_staged``). */
  selectedAgentSurface: PersistedAgentSurface | null;
  /** ``agent_live`` was picked since staging became the default; without it a stored Live is dropped once. */
  liveChosen?: boolean;
  /** Opt-in verify-completion gate. `null` → off. */
  verifyPlanCompletion: boolean | null;
  /** Simple build output. `null` → the store default (``code``). */
  simpleBuildOutput: PersistedSimpleBuildOutput | null;
  simpleBuildPreferred?: boolean;
  /** A model picked for one task (keyed by surface, e.g. ``chart``). Absent → the main pick. */
  surfaceModels?: Record<string, SurfaceModel> | null;
  /** The user's choice to send data values to the AI. Absent → on. */
  shareData?: boolean | null;
}

export interface SurfaceModel {
  provider: string;
  model: string | null;
}

const readSurfaceModels = (raw: unknown): Record<string, SurfaceModel> | null => {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const out: Record<string, SurfaceModel> = {};
  for (const [surface, pick] of Object.entries(raw as Record<string, Partial<SurfaceModel>>)) {
    if (typeof pick?.provider !== "string") continue;
    out[surface] = {
      provider: pick.provider,
      model: typeof pick.model === "string" ? pick.model : null,
    };
  }
  return splitLegacySemanticPick(out);
};

/** The one ``semantic`` pick older saves held now serves both semantic tasks, until either is changed. */
export const splitLegacySemanticPick = (
  picks: Record<string, SurfaceModel>,
): Record<string, SurfaceModel> => {
  const { semantic: legacy, ...rest } = picks;
  if (!legacy) return picks;
  return { semantic_ask: legacy, semantic_suggest: legacy, ...rest };
};

export interface PersistedAiState {
  messages: ChatMessage[];
  /** Hide the Auto build notice for this conversation. Every new message is still classified. */
  agentModeAccepted?: boolean | null;
  /** The files and tables added to the chat; absent when there are none. */
  attachments?: Attachments | null;
  heardStep?: number | null;
  /** **DEPRECATED** — replaced by the `mode` enum in the runtime store.
   * Read on hydration ONLY for the one-shot migration shim in
   * `ai-store.ts`; never written. */
  autoPromote?: boolean | null;
  /** **LEGACY** — the settings below used to live in the per-flow blob.
   * They are read (so the store can seed the device-wide settings bucket
   * once) but no longer written; after the next save cycle they disappear
   * from the per-flow entry. */
  selectedProvider?: string | null;
  selectedModel?: string | null;
  splitModels?: boolean | null;
  simpleProvider?: string | null;
  simpleModel?: string | null;
  selectedAgentSurface?: PersistedAgentSurface | null;
  verifyPlanCompletion?: boolean | null;
  simpleBuildOutput?: PersistedSimpleBuildOutput | null;
}

const EMPTY_STATE: PersistedAiState = {
  messages: [],
  agentModeAccepted: null,
};

const _AGENT_SURFACE_VALUES: ReadonlyArray<PersistedAgentSurface> = [
  "agent_complex",
  "agent_staged",
  "agent_live",
];

const isAgentSurface = (value: unknown): value is PersistedAgentSurface =>
  typeof value === "string" && (_AGENT_SURFACE_VALUES as ReadonlyArray<string>).includes(value);

const isSimpleBuildOutput = (value: unknown): value is PersistedSimpleBuildOutput =>
  value === "code" || value === "json";

export interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
  readonly length?: number;
  key?(index: number): string | null;
}

const resolveStorage = (storage?: StorageLike | null): StorageLike | null => {
  if (storage) return storage;
  if (typeof window === "undefined") return null;
  try {
    return window.localStorage;
  } catch {
    return null;
  }
};

const isChatRole = (value: unknown): value is "user" | "assistant" =>
  value === "user" || value === "assistant";

/** `stored` is the storage format; `live` adds session-only state so a conversation moves whole. */
export type StateVariant = "stored" | "live";

export interface StateParseOptions {
  variant?: StateVariant;
  /** Refuse the whole value on any malformed part (another window's), not drop it (storage). */
  strict?: boolean;
}

/** The chat's state that only a running session keeps beside its messages. */
export interface ChatLiveState {
  mode: AiMode;
  agentSources: { flowId: number; tables: number[] } | null;
  lastInteractionKind: "chat" | "agent" | null;
  promotionBanner: PromotionBanner | null;
  withdrawals: Array<{ from: number; to: number }>;
}

/** The chat as `serializeChat` writes it: its storage format, plus the live state in `live`. */
export interface ChatState extends Partial<ChatLiveState> {
  messages: ChatMessage[];
  agentModeAccepted: boolean | null;
  /** In `stored` only: another window gets them with the ask store's state. */
  attachments?: Attachments | null;
  /** The `seq` of the last undo or redo of the app window the assistant's own window marked here;
   * absent when it heard of none. */
  heardStep?: number | null;
}

/** A message's fields that only mean something within the session that made them. */
const liveMessageFields = (obj: Record<string, unknown>): Partial<ChatMessage> => {
  const out: Partial<ChatMessage> = {};
  if (typeof obj.buildDiffId === "string" || obj.buildDiffId === null) {
    out.buildDiffId = obj.buildDiffId;
  }
  if (typeof obj.buildOpCount === "number") out.buildOpCount = obj.buildOpCount;
  if (typeof obj.buildAdded === "boolean") out.buildAdded = obj.buildAdded;
  if (typeof obj.buildCode === "string" || obj.buildCode === null) out.buildCode = obj.buildCode;
  if (typeof obj.buildCodeLine === "number" || obj.buildCodeLine === null) {
    out.buildCodeLine = obj.buildCodeLine;
  }
  if (isPositiveInteger(obj.buildFlowId)) out.buildFlowId = obj.buildFlowId;
  if (obj.typedReply === true) out.typedReply = true;
  if (obj.mayBuild === true) out.mayBuild = true;
  if (obj.nodeDesign === true) out.nodeDesign = true;
  const target = obj.replyTarget;
  if (
    isPlainObject(target) &&
    typeof target.sourceKey === "string" &&
    (target.flowId === null || typeof target.flowId === "number") &&
    isNumberList(target.nodes) &&
    isNumberList(target.tables)
  ) {
    out.replyTarget = {
      sourceKey: target.sourceKey,
      flowId: target.flowId,
      nodes: [...target.nodes],
      tables: [...target.tables],
    };
  }
  return out;
};

const readBanner = (raw: unknown): PromotionBanner | null | undefined => {
  if (raw === null) return null;
  if (!isPlainObject(raw)) return undefined;
  const { reason, message, variant, handed, since, sessionId, diffId, waitingDiffId } = raw;
  if (typeof reason !== "string" || typeof message !== "string" || typeof variant !== "string") {
    return undefined;
  }
  if (handed !== undefined && typeof handed !== "boolean") return undefined;
  if (since !== undefined && typeof since !== "number") return undefined;
  if (sessionId !== undefined && typeof sessionId !== "string") return undefined;
  if (diffId !== undefined && typeof diffId !== "string") return undefined;
  if (waitingDiffId !== undefined && typeof waitingDiffId !== "string") return undefined;
  return {
    reason,
    message,
    variant,
    ...(handed !== undefined ? { handed } : {}),
    ...(since !== undefined ? { since } : {}),
    ...(sessionId !== undefined ? { sessionId } : {}),
    ...(diffId !== undefined ? { diffId } : {}),
    ...(waitingDiffId !== undefined ? { waitingDiffId } : {}),
  };
};

/** The live state of a chat payload, or null when any part of it is malformed. */
const readChatLive = (raw: Record<string, unknown>): ChatLiveState | null => {
  const { mode, agentSources, lastInteractionKind, withdrawals } = raw;
  if (!isAiMode(mode)) return null;
  const sourcesOk =
    agentSources === null ||
    (isPlainObject(agentSources) &&
      isPositiveInteger(agentSources.flowId) &&
      isNumberList(agentSources.tables));
  if (!sourcesOk) return null;
  if (
    lastInteractionKind !== null &&
    lastInteractionKind !== "chat" &&
    lastInteractionKind !== "agent"
  ) {
    return null;
  }
  const promotionBanner = readBanner(raw.promotionBanner);
  if (promotionBanner === undefined) return null;
  const spans = Array.isArray(withdrawals) ? withdrawals : null;
  if (
    !spans?.every((w) => isPlainObject(w) && typeof w.from === "number" && typeof w.to === "number")
  ) {
    return null;
  }
  return {
    mode,
    agentSources: isPlainObject(agentSources)
      ? { flowId: agentSources.flowId as number, tables: [...(agentSources.tables as number[])] }
      : null,
    lastInteractionKind,
    promotionBanner,
    withdrawals: spans.map((w) => ({ from: w.from as number, to: w.to as number })),
  };
};

/** The chat for storage (`stored`, no handoff context) or another window (`live`, every field and
 * the live state): the newest `MAX_PERSISTED_MESSAGES`, cards as task ids. */
export const serializeChat = (state: ChatState, variant: StateVariant = "stored"): ChatState => {
  const messages = state.messages.slice(-MAX_PERSISTED_MESSAGES).map((m) =>
    m.askTaskId !== undefined
      ? {
          ...askCard(m.id, m.createdAt, m.askTaskId, m.error, m.askShowsQuestion),
          ...(variant === "live" && m.replyTarget ? { replyTarget: m.replyTarget } : {}),
        }
      : variant === "live"
        ? { ...m }
        : {
            ...m,
            typedReply: undefined,
            replyTarget: undefined,
            nodeDesign: undefined,
            mayBuild: undefined,
          },
  );
  const stored: ChatState = {
    messages,
    agentModeAccepted: state.agentModeAccepted ?? null,
    ...(typeof state.heardStep === "number" ? { heardStep: state.heardStep } : {}),
  };
  if (variant === "stored") {
    const attachments = parseAttachments(state.attachments);
    return attachments ? { ...stored, attachments } : stored;
  }
  return {
    ...stored,
    mode: state.mode ?? "auto",
    agentSources: state.agentSources ?? null,
    lastInteractionKind: state.lastInteractionKind ?? null,
    promotionBanner: state.promotionBanner ?? null,
    withdrawals: state.withdrawals ?? [],
  };
};

/** Reads `serializeChat` output of the same `variant`: lenient drops bad messages, `strict` refuses
 * any bad part or duplicate id (null). No message comes back pending, since no stream travels. */
export const parseChat = (
  raw: unknown,
  { variant = "stored", strict = false }: StateParseOptions = {},
): ChatState | null => {
  if (!isPlainObject(raw)) return strict ? null : { messages: [], agentModeAccepted: null };
  if (strict && !Array.isArray(raw.messages)) return null;
  const live = variant === "live";
  const rawMessages = Array.isArray(raw.messages) ? raw.messages : [];
  const messages = rawMessages
    .map((m) => sanitizeMessage(m, live))
    .filter((m): m is ChatMessage => m !== null);
  const accepted = raw.agentModeAccepted;
  if (strict) {
    const ids = new Set(messages.map((m) => m.id));
    if (messages.length !== rawMessages.length || ids.size !== messages.length) return null;
    if (accepted !== undefined && accepted !== null && typeof accepted !== "boolean") return null;
    if (raw.heardStep !== undefined && typeof raw.heardStep !== "number") return null;
  }
  const state: ChatState = {
    messages,
    agentModeAccepted: typeof accepted === "boolean" ? accepted : null,
    ...(typeof raw.heardStep === "number" ? { heardStep: raw.heardStep } : {}),
  };
  if (!live) {
    const attachments = parseAttachments(raw.attachments);
    return attachments ? { ...state, attachments } : state;
  }
  const extras = readChatLive(raw);
  if (extras === null) return strict ? null : state;
  return { ...state, ...extras };
};

const sanitizeMessage = (raw: unknown, live = false): ChatMessage | null => {
  if (typeof raw !== "object" || raw === null) return null;
  const obj = raw as Record<string, unknown>;
  if (typeof obj.id !== "number") return null;
  if (!isChatRole(obj.role)) return null;
  if (typeof obj.content !== "string") return null;
  // ``createdAt`` was added after the persistence format shipped — older
  // entries in storage may not have it. Fall back to ``id`` (small
  // counter, but at least monotonic) so the timeline still has *some*
  // ordering signal. New messages always carry ``createdAt`` (Date.now).
  const createdAt = typeof obj.createdAt === "number" ? obj.createdAt : obj.id;
  if (obj.askTaskId === null || (typeof obj.askTaskId === "string" && obj.askTaskId)) {
    const { replyTarget } = live ? liveMessageFields(obj) : {};
    return {
      ...askCard(obj.id, createdAt, obj.askTaskId, obj.error, obj.askShowsQuestion === true),
      ...(replyTarget ? { replyTarget } : {}),
    };
  }
  // A pending message means the stream was open at persist time. On
  // hydration the stream is gone, so resurrect it as a non-pending message
  // (with the partial content) rather than a stuck spinner.
  return {
    id: obj.id,
    createdAt,
    role: obj.role,
    content: obj.content,
    ...(typeof obj.wireContent === "string" ? { wireContent: obj.wireContent } : {}),
    pending: false,
    error: typeof obj.error === "string" ? obj.error : null,
    ...answerFields(obj),
    ...(live ? liveMessageFields(obj) : {}),
  };
};

/** An answer card as stored: its task id and nothing of the answer, which is read again by id. */
const askCard = (
  id: number,
  createdAt: number,
  askTaskId: string | null,
  error: unknown,
  showsQuestion?: boolean,
): ChatMessage => ({
  id,
  createdAt,
  role: "assistant",
  content: "",
  pending: false,
  error: typeof error === "string" ? error : null,
  askTaskId,
  ...(showsQuestion ? { askShowsQuestion: true } : {}),
});

/** Which model answered, what was sent and the AI record of a reply, an agent run's ending with what
 * became of its change, its answer's step and whether it was taken back, the mark of a question
 * about the data that went to the agent and of a reply to one asking for a dashboard, and the app's
 * offers to build a custom node or to take a change back with whether they were answered, kept when
 * they are well formed. */
const answerFields = (obj: Record<string, unknown>): Partial<ChatMessage> => {
  const out: Partial<ChatMessage> = {};
  const by = obj.answeredBy as { provider?: unknown; model?: unknown } | null | undefined;
  if (by && typeof by === "object") {
    out.answeredBy = {
      provider: typeof by.provider === "string" ? by.provider : null,
      model: typeof by.model === "string" ? by.model : null,
    };
  }
  if (typeof obj.recordId === "string") out.recordId = obj.recordId;
  if (isSent(obj.sent)) out.sent = obj.sent;
  if (typeof obj.agentRunAt === "number") out.agentRunAt = obj.agentRunAt;
  if (typeof obj.agentDiffId === "string") out.agentDiffId = obj.agentDiffId;
  if (
    obj.agentChange === "accepted" ||
    obj.agentChange === "rejected" ||
    obj.agentChange === "undone"
  ) {
    out.agentChange = obj.agentChange;
  }
  if (typeof obj.decisionOf === "string") out.decisionOf = obj.decisionOf;
  if (Number.isInteger(obj.agentAnswerStep)) out.agentAnswerStep = obj.agentAnswerStep as number;
  if (typeof obj.agentHistoryLabel === "string") out.agentHistoryLabel = obj.agentHistoryLabel;
  if (typeof obj.agentChangedAt === "number") out.agentChangedAt = obj.agentChangedAt;
  if (obj.agentWithdrawn === true) out.agentWithdrawn = true;
  if (
    typeof obj.agentFlowId === "number" &&
    Number.isInteger(obj.agentFlowId) &&
    obj.agentFlowId > 0
  ) {
    out.agentFlowId = obj.agentFlowId;
  }
  if (typeof obj.agentFlowName === "string" && obj.agentFlowName.trim().length > 0) {
    out.agentFlowName = obj.agentFlowName;
  }
  if (obj.dataQuestion === true) out.dataQuestion = true;
  if (obj.dashboardReply === true) out.dashboardReply = true;
  if (typeof obj.nodeOffer === "string" && obj.nodeOffer.trim()) out.nodeOffer = obj.nodeOffer;
  if (obj.nodeOfferDone === true) out.nodeOfferDone = true;
  if (obj.undoOffer === "undo" || obj.undoOffer === "reject") {
    out.undoOffer = obj.undoOffer;
    if (isPositiveInteger(obj.undoFlowId)) out.undoFlowId = obj.undoFlowId;
    if (typeof obj.undoDiffId === "string") out.undoDiffId = obj.undoDiffId;
    if (obj.undoOfferDone === true) out.undoOfferDone = true;
  }
  if (obj.runOffer === true && isPositiveInteger(obj.runFlowId)) {
    out.runOffer = true;
    out.runFlowId = obj.runFlowId;
    if (obj.runMode === "Development" || obj.runMode === "Performance") {
      out.runMode = obj.runMode;
      if (obj.runModeSet === true) out.runModeSet = true;
    }
    if (obj.runOfferDone === true) out.runOfferDone = true;
  }
  if (obj.fromValues === true) out.fromValues = true;
  if (obj.verdict === "right" || obj.verdict === "not_right") out.verdict = obj.verdict;
  if (typeof obj.verdictNote === "string") out.verdictNote = obj.verdictNote;
  return out;
};

/** Pick the settings fields out of a parsed payload, validating each one.
 * Shared by the settings bucket and the legacy per-flow fields. */
const readSettingsFields = (payload: Record<string, unknown>): PersistedAiSettings => ({
  selectedProvider: typeof payload.selectedProvider === "string" ? payload.selectedProvider : null,
  selectedModel: typeof payload.selectedModel === "string" ? payload.selectedModel : null,
  splitModels: typeof payload.splitModels === "boolean" ? payload.splitModels : null,
  simpleProvider: typeof payload.simpleProvider === "string" ? payload.simpleProvider : null,
  simpleModel: typeof payload.simpleModel === "string" ? payload.simpleModel : null,
  selectedAgentSurface: isAgentSurface(payload.selectedAgentSurface)
    ? payload.selectedAgentSurface
    : null,
  verifyPlanCompletion:
    typeof payload.verifyPlanCompletion === "boolean" ? payload.verifyPlanCompletion : null,
  simpleBuildPreferred: payload.simpleBuildPreferred === true ? true : undefined,
  simpleBuildOutput: isSimpleBuildOutput(payload.simpleBuildOutput)
    ? payload.simpleBuildOutput
    : null,
  surfaceModels: readSurfaceModels(payload.surfaceModels),
  shareData: typeof payload.shareData === "boolean" ? payload.shareData : null,
  liveChosen: payload.liveChosen === true ? true : undefined,
});

/** Parse one JSON entry into a plain object, scrubbing a corrupt entry so
 * later reads aren't repeatedly corrupt. `null` when absent or unusable. */
const readJsonObject = (store: StorageLike, key: string): Record<string, unknown> | null => {
  let raw: string | null;
  try {
    raw = store.getItem(key);
  } catch {
    return null;
  }
  if (raw === null) return null;

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    try {
      store.removeItem(key);
    } catch {
      // Storage rejected the removal (private mode quirks) — best
      // effort, swallow.
    }
    return null;
  }
  if (typeof parsed !== "object" || parsed === null) return null;
  return parsed as Record<string, unknown>;
};

/** Enumerate all keys in `store` via the standard `Storage` length/key API. */
const listStorageKeys = (store: StorageLike): string[] => {
  if (typeof store.length !== "number" || typeof store.key !== "function") return [];
  const keys: string[] = [];
  for (let i = 0; i < store.length; i += 1) {
    try {
      const k = store.key(i);
      if (typeof k === "string") keys.push(k);
    } catch {
      // Storage enumeration quirks — skip unreadable slot.
    }
  }
  return keys;
};

/** Stable dedup key for merging legacy v1 buckets without keeping copies carryToFlow / _storedTrail made. */
const legacyMessageKey = (m: ChatMessage): string => {
  if (typeof m.askTaskId === "string" && m.askTaskId.length > 0) return `card:${m.askTaskId}`;
  if (typeof m.agentRunAt === "number") return `run:${m.agentRunAt}`;
  const kind = m.askTaskId === null ? "failed-ask" : m.role;
  return `msg:${m.createdAt}:${kind}:${m.content}`;
};

/** Combine two copies of the same carried message, keeping whichever copy retained richer metadata. */
const mergeMessageCopy = (kept: ChatMessage, incoming: ChatMessage): ChatMessage => {
  const merged: ChatMessage = { ...kept };
  if (merged.wireContent === undefined && incoming.wireContent !== undefined) {
    merged.wireContent = incoming.wireContent;
  }
  if (!merged.answeredBy && incoming.answeredBy) merged.answeredBy = incoming.answeredBy;
  if (!merged.recordId && incoming.recordId) merged.recordId = incoming.recordId;
  if (!merged.sent && incoming.sent) merged.sent = incoming.sent;
  if (!merged.verdict && incoming.verdict) merged.verdict = incoming.verdict;
  if (!merged.verdictNote && incoming.verdictNote) merged.verdictNote = incoming.verdictNote;
  if (!merged.agentDiffId && incoming.agentDiffId) merged.agentDiffId = incoming.agentDiffId;
  if (!merged.agentChange && incoming.agentChange) merged.agentChange = incoming.agentChange;
  if (merged.agentAnswerStep === undefined && incoming.agentAnswerStep !== undefined) {
    merged.agentAnswerStep = incoming.agentAnswerStep;
  }
  if (!merged.agentWithdrawn && incoming.agentWithdrawn) merged.agentWithdrawn = true;
  if (merged.agentFlowId === undefined && incoming.agentFlowId !== undefined) {
    merged.agentFlowId = incoming.agentFlowId;
  }
  if (!merged.agentFlowName && incoming.agentFlowName)
    merged.agentFlowName = incoming.agentFlowName;
  if (!merged.dataQuestion && incoming.dataQuestion) merged.dataQuestion = true;
  if (!merged.dashboardReply && incoming.dashboardReply) merged.dashboardReply = true;
  if (merged.nodeOffer === undefined && incoming.nodeOffer !== undefined) {
    merged.nodeOffer = incoming.nodeOffer;
  }
  if (!merged.nodeOfferDone && incoming.nodeOfferDone) merged.nodeOfferDone = true;
  if (!merged.fromValues && incoming.fromValues) merged.fromValues = true;
  if (merged.askShowsQuestion && !incoming.askShowsQuestion) delete merged.askShowsQuestion;
  return merged;
};

/**
 * One-time migration from per-flow `flowfile.ai.chat.v1.*` buckets to the single v2 conversation.
 * Merges every readable v1 bucket in time order, drops copies carry/open made, caps at
 * `MAX_PERSISTED_MESSAGES`, assigns fresh ids, writes v2 first, and removes the v1 keys only once
 * the v2 write succeeds. A corrupt v1 bucket is skipped rather than aborting the merge.
 */
const migrateLegacyV1Buckets = (store: StorageLike, targetKey: string): PersistedAiState | null => {
  const prefix = `${LEGACY_V1_PERSISTENCE_KEY}.`;
  const v1Keys = listStorageKeys(store)
    .filter((k) => k.startsWith(prefix))
    .sort((a, b) => {
      const sa = a.slice(prefix.length);
      const sb = b.slice(prefix.length);
      if (sa === "unscoped" && sb !== "unscoped") return -1;
      if (sb === "unscoped" && sa !== "unscoped") return 1;
      const na = /^[1-9]\d*$/.test(sa) ? Number(sa) : null;
      const nb = /^[1-9]\d*$/.test(sb) ? Number(sb) : null;
      if (na !== null && nb !== null) return na - nb;
      return sa.localeCompare(sb);
    });
  if (v1Keys.length === 0) return null;

  const collected: { msg: ChatMessage; order: number }[] = [];
  let order = 0;
  let agentModeAccepted: boolean | null = null;
  let autoPromote: boolean | null = null;
  const legacySettings: PersistedAiSettings = {
    selectedProvider: null,
    selectedModel: null,
    splitModels: null,
    simpleProvider: null,
    simpleModel: null,
    selectedAgentSurface: null,
    verifyPlanCompletion: null,
    simpleBuildOutput: null,
    surfaceModels: null,
    shareData: null,
  };

  for (const key of v1Keys) {
    let raw: string | null;
    try {
      raw = store.getItem(key);
    } catch {
      continue;
    }
    if (raw === null) continue;
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      continue;
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) continue;
    const payload = parsed as Record<string, unknown>;

    if (payload.agentModeAccepted === true) agentModeAccepted = true;
    else if (payload.agentModeAccepted === false && agentModeAccepted === null) {
      agentModeAccepted = false;
    }
    if (typeof payload.autoPromote === "boolean" && autoPromote === null) {
      autoPromote = payload.autoPromote;
    }
    const fields = readSettingsFields(payload);
    if (legacySettings.selectedProvider === null && fields.selectedProvider !== null) {
      legacySettings.selectedProvider = fields.selectedProvider;
    }
    if (legacySettings.selectedModel === null && fields.selectedModel !== null) {
      legacySettings.selectedModel = fields.selectedModel;
    }
    if (legacySettings.splitModels === null && fields.splitModels !== null) {
      legacySettings.splitModels = fields.splitModels;
    }
    if (legacySettings.simpleProvider === null && fields.simpleProvider !== null) {
      legacySettings.simpleProvider = fields.simpleProvider;
    }
    if (legacySettings.simpleModel === null && fields.simpleModel !== null) {
      legacySettings.simpleModel = fields.simpleModel;
    }
    if (legacySettings.selectedAgentSurface === null && fields.selectedAgentSurface !== null) {
      legacySettings.selectedAgentSurface = fields.selectedAgentSurface;
    }
    if (legacySettings.verifyPlanCompletion === null && fields.verifyPlanCompletion !== null) {
      legacySettings.verifyPlanCompletion = fields.verifyPlanCompletion;
    }
    if (legacySettings.simpleBuildOutput === null && fields.simpleBuildOutput !== null) {
      legacySettings.simpleBuildOutput = fields.simpleBuildOutput;
    }

    const suffix = key.slice(prefix.length);
    const bucketFlowId = /^[1-9]\d*$/.test(suffix) ? Number(suffix) : null;
    const rawMessages = Array.isArray(payload.messages) ? payload.messages : [];
    for (const rawMsg of rawMessages) {
      const msg = sanitizeMessage(rawMsg);
      if (msg === null) continue;
      if (msg.agentRunAt !== undefined && msg.agentFlowId === undefined && bucketFlowId !== null) {
        msg.agentFlowId = bucketFlowId;
        if (!msg.agentFlowName) {
          const flowSrc = msg.sent?.sources?.find((s) => s.kind === "flow" && s.name);
          if (flowSrc?.name) msg.agentFlowName = flowSrc.name;
        }
      }
      collected.push({ msg, order });
      order += 1;
    }
  }

  collected.sort((a, b) => a.msg.createdAt - b.msg.createdAt || a.order - b.order);

  const deduped: ChatMessage[] = [];
  const seen = new Map<string, number>();
  for (const { msg } of collected) {
    const k = legacyMessageKey(msg);
    const existingIdx = seen.get(k);
    if (existingIdx !== undefined) {
      deduped[existingIdx] = mergeMessageCopy(deduped[existingIdx], msg);
    } else {
      seen.set(k, deduped.length);
      deduped.push(msg);
    }
  }

  const messages = deduped
    .slice(-MAX_PERSISTED_MESSAGES)
    .map((m, idx) =>
      m.askTaskId === undefined
        ? { ...m, id: idx + 1 }
        : askCard(idx + 1, m.createdAt, m.askTaskId, m.error, m.askShowsQuestion),
    );

  const toWrite: PersistedAiState = {
    messages,
    agentModeAccepted,
    ...(autoPromote !== null ? { autoPromote } : {}),
  };

  let written = false;
  try {
    store.setItem(targetKey, JSON.stringify(toWrite));
    written = true;
  } catch {
    // Write failed (e.g. quota): keep legacy v1 buckets intact so nothing is lost.
  }

  if (written) {
    for (const key of v1Keys) {
      try {
        store.removeItem(key);
      } catch {
        // Best-effort cleanup after v2 is durable.
      }
    }
  }

  return {
    messages,
    agentModeAccepted,
    autoPromote,
    ...legacySettings,
  };
};

export const loadPersistedAiState = (
  storage?: StorageLike | null,
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: StorageOwner,
): PersistedAiState => {
  const store = resolveStorage(storage);
  if (!store || owner === null) return { ...EMPTY_STATE, messages: [] };
  if (owner !== undefined) removeUserlessBuckets(store);

  const key = chatPersistenceKey(conversationId, owner);
  let raw: string | null;
  try {
    raw = store.getItem(key);
  } catch {
    return { ...EMPTY_STATE, messages: [] };
  }
  if (raw === null) {
    if (conversationId === DEFAULT_CONVERSATION_ID && owner === undefined) {
      const migrated = migrateLegacyV1Buckets(store, key);
      if (migrated !== null) return migrated;
    }
    return { ...EMPTY_STATE, messages: [] };
  }

  const payload = readJsonObject(store, key);
  if (payload === null) return { ...EMPTY_STATE, messages: [] };

  const { messages, agentModeAccepted, attachments, heardStep } = parseChat(payload) as ChatState;
  return {
    messages,
    agentModeAccepted,
    ...(attachments ? { attachments } : {}),
    ...(heardStep !== undefined ? { heardStep } : {}),
    autoPromote: typeof payload.autoPromote === "boolean" ? payload.autoPromote : null,
    ...readSettingsFields(payload),
  };
};

export const persistAiState = (
  state: PersistedAiState,
  storage?: StorageLike | null,
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: StorageOwner,
): void => {
  const store = resolveStorage(storage);
  if (!store || owner === null || isAssistantParked()) return;

  // Only conversation state is written; the legacy settings fields and the
  // deprecated `autoPromote` drop off the entry on the next save.
  let payload: string;
  try {
    payload = JSON.stringify(
      serializeChat({
        messages: state.messages,
        agentModeAccepted: state.agentModeAccepted ?? null,
        attachments: state.attachments,
        heardStep: state.heardStep,
      }),
    );
  } catch {
    return;
  }

  try {
    store.setItem(chatPersistenceKey(conversationId, owner), payload);
  } catch {
    // QuotaExceededError or storage disabled — fail silent. The chat
    // continues to work in-memory; the user just loses refresh-survival.
  }
};

export const clearPersistedAiState = (
  storage?: StorageLike | null,
  conversationId: string = DEFAULT_CONVERSATION_ID,
  owner?: StorageOwner,
): void => {
  const store = resolveStorage(storage);
  if (!store || owner === null || isAssistantParked()) return;
  try {
    store.removeItem(chatPersistenceKey(conversationId, owner));
  } catch {
    // ignore
  }
};

/** Device-wide settings bucket. Returns `null` when nothing has ever been
 * written (so the caller can tell "fresh install" apart from "all fields
 * unset" and run the legacy migration). */
export const loadPersistedAiSettings = (
  storage?: StorageLike | null,
): PersistedAiSettings | null => {
  const store = resolveStorage(storage);
  if (!store) return null;
  const payload = readJsonObject(store, SETTINGS_PERSISTENCE_KEY);
  if (payload === null) return null;
  return readSettingsFields(payload);
};

export const persistAiSettings = (
  settings: PersistedAiSettings,
  storage?: StorageLike | null,
): void => {
  const store = resolveStorage(storage);
  if (!store) return;
  let payload: string;
  try {
    payload = JSON.stringify(settings);
  } catch {
    return;
  }
  try {
    store.setItem(SETTINGS_PERSISTENCE_KEY, payload);
  } catch {
    // Quota / disabled storage — the settings still apply in-memory.
  }
};

export const highestPersistedMessageId = (messages: ChatMessage[]): number => {
  let max = 0;
  for (const m of messages) {
    if (m.id > max) max = m.id;
  }
  return max;
};
