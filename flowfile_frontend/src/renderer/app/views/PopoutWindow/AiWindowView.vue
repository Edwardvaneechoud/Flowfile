<script lang="ts" setup>
/**
 * The app's AI assistant in its own window: the assistant's header and body over a remote host that
 * mirrors the main window and posts its commands there. The host is installed before anything below
 * makes an assistant store, and this window starts nothing of the main window's (no change feed, no
 * pop-out listeners, no flow). While it is open it is the conversation's only writer (its session):
 * the body shows once the window knows where it stands. Follow/Lock, Pin on top and Dock back sit in
 * the header.
 */
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import { desktop, isDesktop } from "../../../lib/desktop";
import { readPinned, writePinned } from "../../../lib/popoutGeometry";
import { FLOWLESS_FLOW_ID, POPOUT_TITLES } from "../../../lib/popoutWindow";
import AssistantBody from "../../features/assistant/AssistantBody.vue";
import AssistantHeader from "../../features/assistant/AssistantHeader.vue";
import { MOVE_WHILE_BUSY, useAssistantBusy } from "../../features/assistant/assistantBusy";
import { setAssistantHost } from "../../features/assistant/host";
import {
  assistantWindowParts,
  startAssistantWindow,
} from "../../features/assistant/host/aiWindowSession";
import { createRemoteAssistantHost } from "../../features/assistant/host/remoteHost";
import { useAssistantFileDrop } from "../../features/assistant/useAssistantFileDrop";
import authService from "../../services/auth.service";
import { usePopoutChannel } from "./usePopoutChannel";

/** How long the window waits for the app window's first answer before saying it is not open. */
const ANSWER_WAIT_MS = 5000;

const reportReady = (): void => {
  void desktop
    .reportPopoutReady("ai", FLOWLESS_FLOW_ID)
    .catch((error) => console.warn("[assistant] ready not reported to the app window:", error));
};

const remote = createRemoteAssistantHost({
  post: (message, options) => desktop.postToMainWindow(message, options),
  focusSelf: () => window.focus(),
  reportReady,
});
setAssistantHost(remote.host);

const busy = useAssistantBusy();
const session = startAssistantWindow({ remote, ...assistantWindowParts(busy) });
const { started } = session;
const { locked } = remote;

const openerGone = (): boolean => {
  if (isDesktop) return false;
  const opener = window.opener as Window | null;
  return !opener || opener.closed;
};
const appGone = ref(openerGone());
const noAnswer = ref(false);
const missing = computed(() => appGone.value || (noAnswer.value && !started.value));

let answerTimer: ReturnType<typeof setTimeout> | null = null;
const waitForAnswer = (): void => {
  if (answerTimer) clearTimeout(answerTimer);
  noAnswer.value = false;
  answerTimer = setTimeout(() => {
    answerTimer = null;
    noAnswer.value = !started.value;
  }, ANSWER_WAIT_MS);
};

usePopoutChannel({
  kind: "ai",
  flowId: ref(FLOWLESS_FLOW_ID),
  onMessage: (message) => remote.receive(message),
});

const retry = (): void => {
  appGone.value = openerGone();
  if (appGone.value) return;
  waitForAnswer();
  reportReady();
};

const body = ref<InstanceType<typeof AssistantBody> | null>(null);
const { dropping, stopDropping, onDragOver, onDragLeave, onDrop } = useAssistantFileDrop((files) =>
  body.value?.addFiles(files),
);

const toggleFollow = (): void => remote.setLocked(!locked.value);
const followLabel = computed(() =>
  locked.value
    ? "Locked to this page. Click to follow the app again."
    : "Following the app. Click to stay on this page.",
);

const canPin = desktop.canPinPopoutWindow();
const pinned = ref(canPin && readPinned("ai"));
const togglePin = async (): Promise<void> => {
  const next = !pinned.value;
  try {
    await desktop.setPopoutAlwaysOnTop(next);
    pinned.value = next;
    writePinned("ai", next);
  } catch (error) {
    console.warn("[assistant] keep on top not changed:", error);
  }
};

const dockBack = async (): Promise<void> => {
  try {
    await session.dockBack(() => desktop.returnPopoutToDesigner("ai", FLOWLESS_FLOW_ID));
  } catch (error) {
    console.error("[assistant] dock back failed:", error);
  }
};

const closeWindow = (): void => {
  void desktop.closeCurrentWindow();
};

let stopTracking: (() => void) | null = null;
let stopSignedOut: (() => void) | null = null;
let openerPoll: ReturnType<typeof setInterval> | null = null;

onMounted(() => {
  void desktop.setWindowTitle(POPOUT_TITLES.ai);
  stopTracking = desktop.trackPopoutGeometry("ai");
  if (pinned.value) {
    void desktop.setPopoutAlwaysOnTop(true).catch(() => undefined);
  }
  // The session ended (signed out here or in another tab): the window goes rather than ask for a sign-in.
  stopSignedOut = authService.onSignedOut(closeWindow);
  if (!isDesktop) {
    openerPoll = setInterval(() => {
      appGone.value = openerGone();
    }, 1000);
  }
  waitForAnswer();
});

onBeforeUnmount(() => {
  stopTracking?.();
  stopSignedOut?.();
  if (openerPoll) clearInterval(openerPoll);
  if (answerTimer) clearTimeout(answerTimer);
  session.stop();
  remote.dispose();
  setAssistantHost(null);
});
</script>

<template>
  <div
    class="ai-window"
    :class="{ 'is-dropping': dropping }"
    data-testid="ai-window"
    role="region"
    aria-label="Assistant"
    @dragover="onDragOver"
    @dragleave="onDragLeave"
    @dragend="stopDropping"
    @drop="onDrop"
  >
    <template v-if="!missing">
      <AssistantHeader data-testid="ai-window-header">
        <template #actions>
          <el-tooltip :content="followLabel" placement="bottom" :hide-after="0">
            <button
              type="button"
              class="btn btn-ghost btn-icon btn-sm ai-window__action"
              :class="{ 'is-on': locked }"
              :aria-label="locked ? 'Follow the app' : 'Lock to this page'"
              :aria-pressed="locked"
              data-testid="ai-window-follow"
              @click="toggleFollow"
            >
              <i
                :class="['fa-solid', locked ? 'fa-lock' : 'fa-location-crosshairs']"
                aria-hidden="true"
              ></i>
            </button>
          </el-tooltip>
          <el-tooltip
            v-if="canPin"
            :content="
              pinned ? 'Stop keeping on top of other apps' : 'Keep on top of other apps too'
            "
            placement="bottom"
            :hide-after="0"
          >
            <button
              type="button"
              class="btn btn-ghost btn-icon btn-sm ai-window__action"
              :class="{ 'is-on': pinned }"
              aria-label="Keep on top of other apps"
              :aria-pressed="pinned"
              data-testid="ai-window-pin"
              @click="togglePin"
            >
              <i class="fa-solid fa-thumbtack" aria-hidden="true"></i>
            </button>
          </el-tooltip>
          <el-tooltip
            :content="busy ? MOVE_WHILE_BUSY : 'Dock back into the app'"
            placement="bottom"
            :hide-after="0"
          >
            <span class="ai-window__wrap">
              <button
                type="button"
                class="btn btn-ghost btn-icon btn-sm ai-window__action"
                aria-label="Dock back into the app"
                :disabled="busy"
                data-testid="ai-window-dock-back"
                @click="dockBack"
              >
                <i class="fa-solid fa-arrow-right-to-bracket" aria-hidden="true"></i>
              </button>
            </span>
          </el-tooltip>
        </template>
      </AssistantHeader>
      <AssistantBody v-if="started" ref="body" :open="true" />
      <p v-else class="ai-window__waiting" data-testid="ai-window-waiting">
        Connecting to the app window…
      </p>
    </template>
    <div v-else class="ai-window__missing" data-testid="ai-window-missing">
      <span class="material-icons ai-window__missing-icon" aria-hidden="true">auto_awesome</span>
      <p>The app window is not open.</p>
      <div class="ai-window__missing-actions">
        <button
          v-if="!appGone"
          type="button"
          class="btn btn-secondary btn-sm"
          data-testid="ai-window-retry"
          @click="retry"
        >
          Try again
        </button>
        <button type="button" class="btn btn-secondary btn-sm" @click="closeWindow">
          Close window
        </button>
      </div>
    </div>
  </div>
</template>

<style scoped>
/* Positioned: the header's pop-ups are placed against this box. */
.ai-window {
  position: relative;
  display: flex;
  flex-direction: column;
  height: 100vh;
  min-width: 0;
  overflow: hidden;
  background: var(--color-background-primary);
  color: var(--color-text-primary);
}

.ai-window.is-dropping {
  outline: 2px dashed var(--color-accent);
  outline-offset: -4px;
}

.ai-window__wrap {
  display: inline-flex;
}

.ai-window__action {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-sm);
}

.ai-window__action.is-on {
  color: var(--color-accent);
}

.ai-window__waiting {
  margin: 0;
  padding: var(--spacing-4);
  color: var(--color-text-secondary);
  text-align: center;
}

.ai-window__missing {
  display: flex;
  flex: 1;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: var(--spacing-2);
  padding: var(--spacing-4);
  color: var(--color-text-secondary);
  text-align: center;
}

.ai-window__missing p {
  margin: 0;
}

.ai-window__missing-icon {
  font-size: 28px;
  color: var(--color-text-tertiary);
}

.ai-window__missing-actions {
  display: flex;
  gap: var(--spacing-2);
}
</style>
