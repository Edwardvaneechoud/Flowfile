// The AI window's host: a mirror of the main window's context, commands settled by their ack, and a
// lock that keeps the page it showed until unlocked or until its flow was closed there.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { watch } from "vue";
import type { PopoutCommand } from "../../../../lib/popoutWindow";
import { aiWindowMessage, type ContextPatch } from "./bridge";
import { emptyAssistantContext } from "./emptyContext";
import { COMMAND_PLACE, COMMAND_TIMEOUT_MS, createRemoteAssistantHost } from "./remoteHost";
import type { AssistantCommand, AssistantContext } from "./types";

let posts: { message: PopoutCommand; focus: boolean }[];
let post: ReturnType<
  typeof vi.fn<(message: PopoutCommand, options: { focus: boolean }) => Promise<void>>
>;
let focusSelf: ReturnType<typeof vi.fn<() => void>>;
let remote: ReturnType<typeof createRemoteAssistantHost>;
let ids: number;

const snapshot = (fields: Partial<AssistantContext> = {}) =>
  remote.receive(
    aiWindowMessage({
      kind: "context",
      full: true,
      patch: { ...emptyAssistantContext(), ...fields },
      handoff: false,
    }),
  );
const patch = (fields: ContextPatch) =>
  remote.receive(aiWindowMessage({ kind: "context", full: false, patch: fields }));
const ack = (id: string, ok: boolean, error?: string) =>
  remote.receive(aiWindowMessage({ kind: "ack", id, ok, ...(error ? { error } : {}) }));

beforeEach(() => {
  vi.useFakeTimers();
  posts = [];
  ids = 0;
  post = vi.fn(async (message: PopoutCommand, options: { focus: boolean }): Promise<void> => {
    posts.push({ message, focus: options.focus });
  });
  focusSelf = vi.fn<() => void>();
  remote = createRemoteAssistantHost({ post, focusSelf, newId: () => `c${++ids}` });
});

afterEach(() => {
  remote.dispose();
  vi.useRealTimers();
});

describe("the remote host's mirror", () => {
  it("is an empty context before the first snapshot, then follows snapshots and patches", () => {
    const { context } = remote.host;
    expect(context).toEqual(emptyAssistantContext());
    expect(remote.connected.value).toBe(false);
    patch({ routeName: "home" });
    expect(remote.connected.value).toBe(false);
    snapshot({ routeName: "designer", flowId: 3, designerFlowId: 3 });
    expect(remote.connected.value).toBe(true);
    expect(context).toMatchObject({ routeName: "designer", flowId: 3, designerFlowId: 3 });
    patch({ routeName: "catalog", designerFlowId: null });
    expect(context).toMatchObject({ routeName: "catalog", flowId: 3, designerFlowId: null });
  });

  it("moves a field's watchers only when its value moved", () => {
    snapshot({ flowId: 3, nodes: [] });
    const seen = vi.fn();
    const stop = watch(() => remote.host.context.nodes, seen, { flush: "sync" });
    snapshot({ flowId: 4, nodes: [] });
    patch({ nodes: [] });
    expect(seen).not.toHaveBeenCalled();
    patch({
      nodes: [{ id: 1, label: "a", type: null, typeName: null, image: null, description: null }],
    });
    expect(seen).toHaveBeenCalledOnce();
    stop();
  });

  it("ignores a malformed message and one that is not the assistant's", () => {
    snapshot({ flowId: 3 });
    remote.receive({
      type: "assistant",
      body: { kind: "context", full: false, patch: { flowId: "x" } },
    });
    remote.receive({ type: "selection", previewNodeId: 2, previewToken: 1 });
    expect(remote.host.context.flowId).toBe(3);
  });

  it("is read-only to the assistant", () => {
    const context = remote.host.context as AssistantContext;
    const warn = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    context.flowId = 9;
    expect(remote.host.context.flowId).toBeNull();
    warn.mockRestore();
  });
});

describe("the remote host's commands", () => {
  it("posts a command with a fresh id and resolves on its ack", async () => {
    const done = remote.host.run({ type: "reloadFlow", flowId: 3 });
    const other = remote.host.run({ type: "resetLayout", flowId: 3 });
    expect(posts.map((p) => p.message)).toEqual([
      { type: "assistant.command", id: "c1", command: { type: "reloadFlow", flowId: 3 } },
      { type: "assistant.command", id: "c2", command: { type: "resetLayout", flowId: 3 } },
    ]);
    ack("c1", true);
    await expect(done).resolves.toBeUndefined();
    ack("c2", false, "No such flow");
    await expect(other).rejects.toThrow("No such flow");
  });

  it("rejects when no ack comes in time, and ignores a late one", async () => {
    const done = remote.host.run({ type: "openFlow", flowId: 3 });
    const failed = expect(done).rejects.toThrow("The app window did not answer.");
    vi.advanceTimersByTime(COMMAND_TIMEOUT_MS);
    await failed;
    ack("c1", true);
  });

  it("rejects at once when the post fails", async () => {
    post.mockRejectedValueOnce(new Error("no main window"));
    await expect(remote.host.run({ type: "openFlow", flowId: 3 })).rejects.toThrow(
      "no main window",
    );
    vi.advanceTimersByTime(COMMAND_TIMEOUT_MS);
  });

  it("brings the app forward only for a command that shows something there", () => {
    const commands: AssistantCommand[] = [
      { type: "openFlow", flowId: 1 },
      { type: "showAnswerStep", flowId: 1, nodeId: 2 },
      { type: "openAiSettings", tab: "history" },
      { type: "openCatalogTable", tableId: 1 },
      { type: "openCatalogFlow", registrationId: 1 },
      { type: "openSemanticModel", namespaceId: 1, focusTableId: null },
      { type: "buildDashboard", question: "q", tableIds: [] },
      { type: "reloadFlow", flowId: 1 },
      { type: "resetLayout", flowId: 1 },
      { type: "setNodeDescription", flowId: 1, nodeId: 1, description: "d" },
    ];
    for (const command of commands) void remote.host.run(command).catch(() => undefined);
    expect(posts.map((p) => [p.message.command, p.focus])).toEqual(
      commands.map((command) => [command, COMMAND_PLACE[command.type] === "app"]),
    );
    expect(posts.filter((p) => p.focus)).toHaveLength(7);
  });

  it("shows the assistant itself without asking the app window", async () => {
    await remote.host.run({ type: "revealAssistant" });
    expect(focusSelf).toHaveBeenCalledOnce();
    expect(post).not.toHaveBeenCalled();
  });

  it("refuses the commands still waiting when disposed", async () => {
    const done = remote.host.run({ type: "openFlow", flowId: 3 });
    remote.dispose();
    await expect(done).rejects.toThrow("The assistant window closed.");
  });
});

describe("the main window's hello", () => {
  it("reports ready again when the main window asks", () => {
    const reportReady = vi.fn();
    const asked = createRemoteAssistantHost({ post, reportReady });
    asked.receive(aiWindowMessage({ kind: "hello" }));
    expect(reportReady).toHaveBeenCalledOnce();
    asked.dispose();
  });
});

describe("following the app or locked to a page", () => {
  it("keeps the page while locked and applies the latest context on unlock", () => {
    snapshot({ routeName: "designer", flowId: 3, designerFlowId: 3 });
    remote.setLocked(true);
    expect(remote.locked.value).toBe(true);
    patch({ routeName: "catalog", designerFlowId: null });
    expect(remote.host.context).toMatchObject({ routeName: "designer", designerFlowId: 3 });
    remote.setLocked(false);
    expect(remote.host.context).toMatchObject({ routeName: "catalog", designerFlowId: null });
  });

  it("releases itself when the locked flow was closed and another flow is open", () => {
    snapshot({ routeName: "designer", flowId: 3, designerFlowId: 3, closedFlows: 1 });
    remote.setLocked(true);
    patch({ flowId: 4, designerFlowId: 4 });
    expect(remote.locked.value).toBe(true);
    patch({ closedFlows: 2, closedFlowId: 4 });
    expect(remote.locked.value).toBe(true);
    patch({ flowId: 5, designerFlowId: 5, closedFlows: 3, closedFlowId: 3 });
    expect(remote.locked.value).toBe(false);
    expect(remote.host.context).toMatchObject({ flowId: 5, designerFlowId: 5 });
  });

  it("follows again before a command of its own that changes the page, so it sees the result", async () => {
    snapshot({ routeName: "catalog", flowId: null });
    remote.setLocked(true);
    patch({ routeName: "home" });
    const reload = remote.host.run({ type: "reloadFlow", flowId: 3 });
    expect(remote.locked.value).toBe(true);
    const open = remote.host.run({ type: "openFlow", flowId: 3 });
    expect(remote.locked.value).toBe(false);
    expect(remote.host.context.routeName).toBe("home");
    patch({ routeName: "designer", flowId: 3, designerFlowId: 3 });
    ack("c1", true);
    ack("c2", true);
    await Promise.all([reload, open]);
    expect(remote.host.context).toMatchObject({ routeName: "designer", designerFlowId: 3 });
  });

  it("stays locked on a page without a flow", () => {
    snapshot({ routeName: "catalog", flowId: null, closedFlows: 0 });
    remote.setLocked(true);
    patch({ flowId: 2, closedFlows: 1, closedFlowId: 7 });
    expect(remote.locked.value).toBe(true);
  });

  it("moves the locked flow with a Save As and always passes the move on", () => {
    const moves = vi.fn();
    const off = remote.host.onFlowRekeyed(moves);
    snapshot({
      flowId: 3,
      designerFlowId: 3,
      lastRun: { flowId: 3, startTime: null, failedNode: null },
    });
    remote.setLocked(true);
    remote.receive(aiWindowMessage({ kind: "rekeyed", from: 3, to: 8 }));
    expect(moves).toHaveBeenCalledExactlyOnceWith({ from: 3, to: 8 });
    expect(remote.host.context).toMatchObject({ flowId: 8, designerFlowId: 8 });
    expect(remote.host.context.lastRun?.flowId).toBe(8);
    patch({ flowId: 9, closedFlows: 1, closedFlowId: 8 });
    expect(remote.locked.value).toBe(false);
    off();
    remote.receive(aiWindowMessage({ kind: "rekeyed", from: 9, to: 10 }));
    expect(moves).toHaveBeenCalledOnce();
  });
});
