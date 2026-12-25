// @vitest-environment happy-dom
// The viewer only opens log streams; core ends them. A run here opens one, a run elsewhere
// re-reads the file, a run's end stops nothing, and a retry dies with the viewer.
import { computed, createApp, defineComponent, reactive, type App } from "vue";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

interface Stream {
  signal: AbortSignal;
  onOpen?: () => void;
  onData: (data: string) => void;
  end: () => void;
}

const h = vi.hoisted(() => ({
  stores: {
    node: null as unknown as { isRunning: boolean; flow_id: number },
    editor: null as unknown as { isShowingLogViewer: boolean },
    flow: null as unknown as { pendingRunStateCounter: number },
  },
  streams: [] as Stream[],
  streamFlowLogs: vi.fn(),
  getToken: vi.fn(),
  refreshAccessToken: vi.fn(),
}));

vi.mock("../../../stores/column-store", () => ({ useNodeStore: () => h.stores.node }));
vi.mock("../../../stores/editor-store", () => ({ useEditorStore: () => h.stores.editor }));
vi.mock("../../../stores/flow-store", () => ({ useFlowStore: () => h.stores.flow }));
vi.mock("../../../services/auth.service", () => ({
  default: {
    getToken: h.getToken,
    refreshAccessToken: h.refreshAccessToken,
    hasValidToken: () => true,
  },
}));
vi.mock("../../../services/logStreamClient", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../../services/logStreamClient")>()),
  streamFlowLogs: h.streamFlowLogs,
}));

import { LogStreamHttpError } from "../../../services/logStreamClient";
import { useLogStream } from "./useLogStream";

const line = (message: string) => JSON.stringify({ message, level: "INFO" });
const messages = (api: ReturnType<typeof useLogStream>) =>
  api.entries.value.map((entry) => entry.message);

const settle = async () => {
  for (let i = 0; i < 10; i++) await Promise.resolve();
};

describe("useLogStream", () => {
  let app: App | null = null;

  const mount = (shown?: () => boolean) => {
    let api!: ReturnType<typeof useLogStream>;
    app = createApp(
      defineComponent({
        setup() {
          api = useLogStream(shown);
          return () => null;
        },
      }),
    );
    app.mount(document.createElement("div"));
    return api;
  };

  beforeEach(() => {
    vi.clearAllMocks();
    h.stores.node = reactive({ isRunning: false, flow_id: 4 });
    h.stores.editor = reactive({ isShowingLogViewer: false });
    h.stores.flow = reactive({ pendingRunStateCounter: 0 });
    h.streams.length = 0;
    h.getToken.mockResolvedValue("jwt");
    h.refreshAccessToken.mockResolvedValue("renewed-jwt");
    h.streamFlowLogs.mockImplementation(
      (options: Omit<Stream, "end">) =>
        new Promise<void>((resolve, reject) => {
          h.streams.push({ ...options, end: resolve });
          options.signal.addEventListener("abort", () =>
            reject(new DOMException("aborted", "AbortError")),
          );
        }),
    );
    vi.spyOn(console, "error").mockImplementation(() => undefined);
  });

  afterEach(() => {
    app?.unmount();
    app = null;
    vi.useRealTimers();
  });

  it("opens nothing for a dock opened on a preview; shown logs read the file once", async () => {
    const api = mount();
    await settle();
    expect(h.streams).toHaveLength(0);

    h.stores.editor.isShowingLogViewer = true;
    await settle();
    expect(h.streams).toHaveLength(1);

    h.streams[0].onOpen?.();
    h.streams[0].onData(line("line one"));
    h.streams[0].end();
    await settle();
    expect(messages(api)).toEqual(["line one"]);
    expect(api.connectionStatus.value).toBe("disconnected");
    expect(api.errorMessage.value).toBeNull();
  });

  it("shows the lines of an older core, which sends each as its text", async () => {
    const api = mount();
    api.ensureRead();
    await settle();
    h.streams[0].onData(JSON.stringify("2026-12-21 14:03:05,120 - INFO - Starting"));
    expect(messages(api)).toEqual(["2026-12-21 14:03:05,120 - INFO - Starting"]);
  });

  it("whoever watches the records hears of each line, a further line of the last record included", async () => {
    const api = mount();
    api.ensureRead();
    await settle();
    const seen = computed(() => api.entries.value.map((entry) => [entry.message, ...entry.detail]));
    expect(seen.value).toEqual([]);
    h.streams[0].onData(line("Failed"));
    expect(seen.value).toEqual([["Failed"]]);
    h.streams[0].onData(JSON.stringify({ message: "Traceback", continuation: true }));
    expect(seen.value).toEqual([["Failed", "Traceback"]]);
  });

  it("a viewer shown with nothing loaded reads the file once, and never over an open stream", async () => {
    const api = mount();
    await settle();
    api.ensureRead();
    await settle();
    expect(h.streams).toHaveLength(1);
    api.ensureRead();
    await settle();
    expect(h.streams).toHaveLength(1);
    h.streams[0].onData(line("line one"));
    h.streams[0].end();
    await settle();
    api.ensureRead();
    await settle();
    expect(h.streams).toHaveLength(1);
  });

  it("a run started here opens its stream, and the run's end stops nothing", async () => {
    mount();
    await settle();
    h.stores.node.isRunning = true;
    await settle();
    expect(h.streams).toHaveLength(1);

    h.stores.node.isRunning = false;
    await settle();
    expect(h.streams).toHaveLength(1);
    expect(h.streams[0].signal.aborted).toBe(false);
  });

  it("a run elsewhere re-reads a visible log whatever opened it, and drops a hidden one's text", async () => {
    let visible = true;
    const api = mount(() => visible);
    api.ensureRead();
    await settle();
    h.streams[0].onData(line("old run"));
    h.streams[0].end();
    await settle();
    h.stores.flow.pendingRunStateCounter += 1;
    await settle();
    expect(h.streams).toHaveLength(2);
    h.streams[1].onData(line("new run"));
    h.streams[1].end();
    await settle();

    visible = false;
    h.stores.flow.pendingRunStateCounter += 1;
    await settle();
    expect(h.streams).toHaveLength(2);
    expect(messages(api)).toEqual([]);
    api.ensureRead();
    await settle();
    expect(h.streams).toHaveLength(3);
  });

  it("a run elsewhere re-reads the file from the start; a late running read is left alone", async () => {
    const api = mount();
    h.stores.flow.pendingRunStateCounter += 1;
    await settle();
    expect(h.streams).toHaveLength(0); // hidden and idle: nothing to show

    h.stores.editor.isShowingLogViewer = true;
    await settle();
    h.streams[0].onData(line("old run"));
    h.stores.flow.pendingRunStateCounter += 1;
    await settle();
    expect(h.streams).toHaveLength(2);
    expect(h.streams[0].signal.aborted).toBe(true);
    expect(messages(api)).toEqual([]);

    h.stores.node.isRunning = true;
    await settle();
    h.stores.node.isRunning = false;
    await settle();
    expect(h.streams).toHaveLength(3);
    expect(h.streams[2].signal.aborted).toBe(false);
  });

  it("retries a run's stream that gave no lines, and the retry dies with the viewer", async () => {
    vi.useFakeTimers();
    const api = mount();
    await settle();
    h.stores.node.isRunning = true;
    await settle();
    h.streams[0].end();
    await settle();
    expect(api.errorMessage.value).toMatch(/Retrying \(1\/5\)/);
    expect(api.retrying.value).toBe(true);

    await vi.advanceTimersByTimeAsync(1_000);
    await settle();
    expect(h.streams).toHaveLength(2);
    expect(api.retrying.value).toBe(false);

    h.streams[1].end();
    await settle();
    expect(api.errorMessage.value).toMatch(/Retrying \(2\/5\)/);
    app!.unmount();
    app = null;
    await vi.advanceTimersByTimeAsync(10_000);
    expect(h.streams).toHaveLength(2);
  });

  it("a stream that ends after its lines while the run goes on is not retried", async () => {
    vi.useFakeTimers();
    const api = mount();
    await settle();
    h.stores.node.isRunning = true;
    await settle();
    h.streams[0].onData(line("Run finished"));
    h.streams[0].end();
    await settle();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(h.streams).toHaveLength(1);
    expect(api.errorMessage.value).toBeNull();
    expect(messages(api)).toEqual(["Run finished"]);
  });

  it("distinguishes a failed read from an empty log and lets Reload recover", async () => {
    h.streamFlowLogs.mockRejectedValueOnce(new LogStreamHttpError(404));
    h.stores.editor.isShowingLogViewer = true;
    const api = mount();
    await settle();
    expect(api.connectionStatus.value).toBe("error");
    expect(api.errorMessage.value).toContain("Reload");
    expect(api.retrying.value).toBe(false);
    void api.startStreamingLogs();
    await settle();
    h.streams[0].onData(line("available"));
    h.streams[0].end();
    await settle();
    expect(messages(api)).toEqual(["available"]);
    expect(api.errorMessage.value).toBeNull();
  });

  it("a 401 renews the session and reads the log again with the new token", async () => {
    const api = mount();
    await settle();
    h.stores.editor.isShowingLogViewer = true;
    await settle();
    h.streamFlowLogs.mockImplementationOnce(() => Promise.reject(new LogStreamHttpError(401)));
    h.refreshAccessToken.mockImplementation(async () => {
      h.getToken.mockResolvedValue("renewed-jwt");
      return "renewed-jwt";
    });
    h.stores.flow.pendingRunStateCounter += 1;
    await settle();

    expect(h.refreshAccessToken).toHaveBeenCalledTimes(1);
    expect(h.streams).toHaveLength(2);
    expect((h.streamFlowLogs.mock.calls.at(-1)?.[0] as { token: string }).token).toBe(
      "renewed-jwt",
    );
    expect(api.connectionStatus.value).not.toBe("error");
  });

  it("a 401 whose renewal is refused opens nothing more", async () => {
    vi.useFakeTimers();
    h.refreshAccessToken.mockResolvedValue(null);
    h.streamFlowLogs.mockImplementation(() => Promise.reject(new LogStreamHttpError(401)));
    const api = mount();
    await settle();
    h.stores.node.isRunning = true;
    await settle();
    await vi.advanceTimersByTimeAsync(30_000);

    expect(h.refreshAccessToken).toHaveBeenCalledTimes(1);
    expect(h.streamFlowLogs).toHaveBeenCalledTimes(1);
    expect(api.connectionStatus.value).toBe("error");
  });
});
