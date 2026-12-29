/**
 * One flow's log stream for the viewer (`GET /logs/{flow_id}`). Core owns a stream's end: opened
 * while the flow runs it ends when the run does, opened while the flow is idle it ends once the file
 * is sent. The viewer only opens streams — on mount, when the logs are shown, when a run starts here
 * (the run routes claim the run before they answer, so the flag that opens the stream is set once
 * the request returned) and on a run signal from elsewhere (core rewrites the file per run, so it is
 * read again from the start) — and closes them only on unmount or when a newer one replaces them.
 */
import { onMounted, onUnmounted, ref, shallowRef, triggerRef, watch } from "vue";
import { useNodeStore } from "../../../stores/column-store";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import authService from "../../../services/auth.service";
import { LogStreamHttpError, streamFlowLogs } from "../../../services/logStreamClient";
import { appendLine, type LogEntry, type StreamedLine } from "./logLines";

export type LogConnectionStatus = "connected" | "disconnected" | "error";

const MAX_RETRIES = 5;
const TOKEN_CHECK_MS = 5 * 60 * 1000;
const SIGN_IN_FAILED = "Authentication failed. Please log in again.";

/** `shown`: the viewer is on screen, whatever opened it. */
export function useLogStream(shown: () => boolean = () => false) {
  const nodeStore = useNodeStore();
  const editorStore = useEditorStore();
  const flowStore = useFlowStore();
  // Appended in place and triggered: a copy per line would make a long log quadratic.
  const entries = shallowRef<LogEntry[]>([]);
  const connectionStatus = ref<LogConnectionStatus>("disconnected");
  const connectionRetries = ref(0);
  const errorMessage = ref<string | null>(null);
  // A run's log was not there yet and another read is scheduled.
  const retrying = ref(false);
  let streamController: AbortController | null = null;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;
  let tokenCheck: ReturnType<typeof setInterval> | null = null;

  const cancelRetry = () => {
    if (retryTimer !== null) clearTimeout(retryTimer);
    retryTimer = null;
    retrying.value = false;
  };

  const markDisconnected = () => {
    if (connectionStatus.value === "connected") connectionStatus.value = "disconnected";
  };

  const stopStreamingLogs = () => {
    cancelRetry();
    streamController?.abort();
    streamController = null;
    markDisconnected();
  };

  /** `renewed`: this stream follows a 401 whose renewal was granted, so another 401 is not renewed again. */
  const open = async (attempt: number, renewed = false): Promise<void> => {
    cancelRetry();
    streamController?.abort();
    const controller = new AbortController();
    streamController = controller;

    entries.value = [];
    connectionRetries.value = attempt;
    errorMessage.value = null;
    connectionStatus.value = "disconnected";

    const token = await authService.getToken();
    if (streamController !== controller) return;
    if (!token) {
      console.error("No auth token available for log streaming");
      errorMessage.value = SIGN_IN_FAILED;
      connectionStatus.value = "error";
      streamController = null;
      return;
    }

    let receivedLine = false;
    let streamError: unknown = null;
    try {
      await streamFlowLogs({
        flowId: nodeStore.flow_id,
        token,
        signal: controller.signal,
        onOpen: () => {
          connectionStatus.value = "connected";
        },
        onData: (data) => {
          receivedLine = true;
          try {
            // A core from before structured lines sends each as its text.
            const line = JSON.parse(data) as StreamedLine | string;
            appendLine(entries.value, typeof line === "string" ? { message: line } : line);
            triggerRef(entries);
          } catch (error) {
            console.error("Error parsing log data:", error);
          }
        },
      });
    } catch (error) {
      streamError = error;
    }
    // Stopped or replaced by a newer stream: its owner handles state.
    if (streamController !== controller) return;
    if (streamError) console.error("Log stream error:", streamError);
    streamController = null;
    markDisconnected();
    // A refused renewal ends the session; a granted one reads the log again.
    if (streamError instanceof LogStreamHttpError && streamError.status === 401) {
      const token = renewed ? null : await authService.refreshAccessToken();
      if (streamController !== null) return;
      if (token) {
        void open(attempt, true);
        return;
      }
      errorMessage.value = SIGN_IN_FAILED;
      connectionStatus.value = "error";
      return;
    }
    if (streamError && (receivedLine || !nodeStore.isRunning)) {
      connectionStatus.value = "error";
      errorMessage.value = receivedLine
        ? "Log stream interrupted. Reload for the latest lines."
        : "Could not read this flow’s log. Try Reload.";
      return;
    }
    // Core sent what there was: the file, or the run to its end.
    if (receivedLine || !nodeStore.isRunning) return;

    // A run's stream that gave nothing (its log file was not there yet): try again after a pause.
    if (attempt >= MAX_RETRIES) {
      console.error("Max retries reached for log connection");
      errorMessage.value = "Failed to connect after multiple attempts. Try refreshing the page.";
      connectionStatus.value = "error";
      return;
    }
    const next = attempt + 1;
    errorMessage.value = `Connection failed. Retrying (${next}/${MAX_RETRIES})...`;
    connectionStatus.value = "error";
    retrying.value = true;
    retryTimer = setTimeout(() => {
      retryTimer = null;
      void open(next);
    }, 1000 * next);
  };

  /** Replace the stream; a re-read starts from the file's first line. */
  const startStreamingLogs = () => open(0);

  const clearLogs = () => {
    entries.value = [];
  };

  /** A viewer that became visible with nothing loaded or open reads the log once. */
  const ensureRead = () => {
    if (!streamController && retryTimer === null && !entries.value.length)
      void startStreamingLogs();
  };

  // A run started here: set once core answered the run request, with the run claimed and its log rewritten.
  watch(
    () => nodeStore.isRunning,
    (isRunning) => {
      if (isRunning) void startStreamingLogs();
    },
  );

  // Logs shown without a run: read the file once (a running flow's stream is already open).
  watch(
    () => editorStore.isShowingLogViewer,
    (show) => {
      if (show && !nodeStore.isRunning && !streamController) void startStreamingLogs();
    },
  );

  // A run started or ended elsewhere rewrote the log file: read it again from the start.
  watch(
    () => flowStore.pendingRunStateCounter,
    () => {
      if (shown() || editorStore.isShowingLogViewer || nodeStore.isRunning)
        void startStreamingLogs();
      // Out of sight: drop the previous run's records, so showing the viewer reads the file again.
      else if (!streamController) entries.value = [];
    },
  );

  onMounted(() => {
    // A dock opened for a data preview opens no stream; a run or the shown logs do.
    if (nodeStore.isRunning || editorStore.isShowingLogViewer) void startStreamingLogs();
    tokenCheck = setInterval(async () => {
      if (streamController && !authService.hasValidToken()) {
        stopStreamingLogs();
        await authService.getToken();
        void startStreamingLogs();
      }
    }, TOKEN_CHECK_MS);
  });

  onUnmounted(() => {
    stopStreamingLogs();
    if (tokenCheck !== null) clearInterval(tokenCheck);
    tokenCheck = null;
  });

  return {
    entries,
    connectionStatus,
    connectionRetries,
    errorMessage,
    retrying,
    startStreamingLogs,
    stopStreamingLogs,
    clearLogs,
    ensureRead,
  };
}
