// The AI window's host: a mirror of the main window's context, commands settled by their ack, and a
// Save As that moves the mirror's flow ids before the main window's context does.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { watch } from "vue";
import type { PopoutCommand } from "../../../../lib/popoutWindow";
import { aiWindowMessage, type ContextPatch } from "./bridge";
import { emptyAssistantContext } from "./emptyContext";
import {
  COMMAND_PLACE,
  COMMAND_TIMEOUT_MS,
  createRemoteAssistantHost,
  RUN_FLOW_TIMEOUT_MS,
  START_NEW_TIMEOUT_MS,
} from "./remoteHost";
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

describe("the remote host's draft", () => {
  const draft = (id: string, result: unknown) =>
    remote.receive(aiWindowMessage({ kind: "draft", id, result }));

  it("posts each call with a fresh id and resolves with the app window's answer", async () => {
    const stamp = remote.host.nodeDraft.stamp();
    const undone = remote.host.nodeDraft.undo(7);
    const forgotten = remote.host.nodeDraft.forget();
    expect(posts.map((p) => [p.message, p.focus])).toEqual([
      [{ type: "assistant.draft", id: "c1", call: { op: "stamp" } }, false],
      [{ type: "assistant.draft", id: "c2", call: { op: "undo", entryId: 7 } }, false],
      [{ type: "assistant.draft", id: "c3", call: { op: "forget" } }, false],
    ]);
    draft("c1", { draftId: 4, key: "k" });
    draft("c2", false);
    draft("c3", null);
    await expect(stamp).resolves.toEqual({ draftId: 4, key: "k" });
    await expect(undone).resolves.toBe(false);
    await expect(forgotten).resolves.toBeUndefined();
  });

  it("rejects an answer that call cannot have, and a refusal", async () => {
    const applied = remote.host.nodeDraft.apply({
      entryId: 7,
      draftId: 4,
      candidate: {} as never,
      sentJson: "{}",
      review: null,
    });
    draft("c1", { applied: true });
    await expect(applied).rejects.toThrow("The app window's answer could not be read.");
    const copied = remote.host.nodeDraft.copy("a.py", "A copy");
    ack("c2", false, "That node is gone.");
    await expect(copied).rejects.toThrow("That node is gone.");
  });

  it("times a call out like a command", async () => {
    const input = remote.host.nodeDraft.turnInput(null);
    const failed = expect(input).rejects.toThrow("The app window did not answer.");
    vi.advanceTimersByTime(COMMAND_TIMEOUT_MS);
    await failed;
  });

  it("brings the app forward to start a new node and waits for the person's answer there", async () => {
    const started = remote.host.nodeDraft.startNew();
    expect(posts[0]).toEqual({
      message: { type: "assistant.draft", id: "c1", call: { op: "startNew" } },
      focus: true,
    });
    vi.advanceTimersByTime(COMMAND_TIMEOUT_MS * 20);
    draft("c1", "kept");
    await expect(started).resolves.toBe("kept");
  });

  it("gives up on a new node the app window never answers", async () => {
    const started = remote.host.nodeDraft.startNew();
    const failed = expect(started).rejects.toThrow("The app window did not answer.");
    vi.advanceTimersByTime(START_NEW_TIMEOUT_MS);
    await failed;
  });

  it("refuses what still waits when the app window says it lost track of this window", async () => {
    const started = remote.host.nodeDraft.startNew();
    const reloaded = remote.host.run({ type: "reloadFlow", flowId: 3 });
    remote.receive(aiWindowMessage({ kind: "hello" }));
    await expect(started).rejects.toThrow("The app window restarted.");
    await expect(reloaded).rejects.toThrow("The app window restarted.");
  });

  it("refuses a call still waiting when the window closes", async () => {
    const started = remote.host.nodeDraft.startNew();
    remote.dispose();
    await expect(started).rejects.toThrow("The assistant window closed.");
  });

  it("mirrors the draft the app window shows", () => {
    const nodeDraft = {
      draftId: 4,
      name: "Trim text",
      sourceFile: null,
      dirty: true,
      controls: 2,
      undoable: false,
    };
    snapshot({ routeName: "nodeDesigner", nodeDraft });
    expect(remote.host.context.nodeDraft).toEqual(nodeDraft);
    patch({ nodeDraft: { ...nodeDraft, undoable: true } });
    expect(remote.host.context.nodeDraft?.undoable).toBe(true);
    patch({ nodeDraft: null });
    expect(remote.host.context.nodeDraft).toBeNull();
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

  it("waits longer for a run to start than for other commands", async () => {
    const started = remote.host.run({ type: "runFlow", flowId: 3 });
    vi.advanceTimersByTime(COMMAND_TIMEOUT_MS * 3);
    ack("c1", true);
    await expect(started).resolves.toBeUndefined();

    const lost = remote.host.run({ type: "runFlow", flowId: 3 });
    const failed = expect(lost).rejects.toThrow("The app window did not answer.");
    vi.advanceTimersByTime(RUN_FLOW_TIMEOUT_MS);
    await failed;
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
      { type: "showNodeControl", section: "options", control: null },
      { type: "showNodeCode" },
      { type: "openNodeFile", fileName: "trim_text.py" },
      { type: "reloadFlow", flowId: 1 },
      { type: "resetLayout", flowId: 1 },
      { type: "setNodeDescription", flowId: 1, nodeId: 1, description: "d" },
    ];
    for (const command of commands) void remote.host.run(command).catch(() => undefined);
    expect(posts.map((p) => [p.message.command, p.focus])).toEqual(
      commands.map((command) => [command, COMMAND_PLACE[command.type] === "app"]),
    );
    expect(posts.filter((p) => p.focus)).toHaveLength(10);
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

describe("a Save As", () => {
  it("moves the mirror's flow ids at once and passes the move on", () => {
    const moves = vi.fn();
    const off = remote.host.onFlowRekeyed(moves);
    snapshot({
      flowId: 3,
      designerFlowId: 3,
      lastRun: { flowId: 3, startTime: null, failedNode: null },
    });
    remote.receive(aiWindowMessage({ kind: "rekeyed", from: 3, to: 8 }));
    expect(moves).toHaveBeenCalledExactlyOnceWith({ from: 3, to: 8 });
    expect(remote.host.context).toMatchObject({ flowId: 8, designerFlowId: 8 });
    expect(remote.host.context.lastRun?.flowId).toBe(8);
    patch({ flowId: 8, designerFlowId: 8 });
    expect(remote.host.context).toMatchObject({ flowId: 8, designerFlowId: 8 });
    patch({ flowId: 9 });
    expect(remote.host.context.flowId).toBe(9);
    off();
    remote.receive(aiWindowMessage({ kind: "rekeyed", from: 9, to: 10 }));
    expect(moves).toHaveBeenCalledOnce();
  });
});
