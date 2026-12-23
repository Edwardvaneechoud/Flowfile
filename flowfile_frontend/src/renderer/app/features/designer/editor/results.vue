<template>
  <el-card class="run-card" shadow="hover">
    <div class="clearfix">
      <span>Flow: {{ runInformation?.flow_id }}:</span>
      <span class="flow-summary" :class="runStatusClass">{{ runStatusText }}</span>
      <span v-if="hasRun && nodeBreakdown.length" class="node-breakdown">
        <span v-for="part in nodeBreakdown" :key="part.label" :class="part.className">
          {{ part.count }} {{ part.label }}
        </span>
      </span>
    </div>

    <!-- Performance-mode notice: per-step data isn't stored in Performance mode -->
    <div v-if="showPerfNotice" class="perf-mode-notice">
      <el-icon class="perf-mode-notice__icon"><InfoFilled /></el-icon>
      <span class="perf-mode-notice__text">
        This flow ran in <strong>Performance</strong> mode, so data for each step isn't stored. To
        inspect the data step by step, select Development as
        <button type="button" class="perf-mode-notice__link" @click="openFlowSettings">
          execution mode
        </button>
        and run again.
      </span>
      <button
        class="perf-mode-notice__dismiss"
        aria-label="Dismiss notice"
        @click="perfNoticeDismissed = true"
      >
        ×
      </button>
    </div>
    <div
      v-if="placementNotice && !placementNoticeDismissed"
      class="perf-mode-notice placement-notice"
      role="status"
      data-testid="placement-notice"
    >
      <el-icon class="perf-mode-notice__icon placement-notice__icon"><Switch /></el-icon>
      <div class="perf-mode-notice__text">
        <span>{{ placementNotice.title }}.</span>
        <button
          type="button"
          class="perf-mode-notice__link placement-notice__toggle"
          :aria-expanded="placementNoticeOpen"
          @click="placementNoticeOpen = !placementNoticeOpen"
        >
          {{ placementNoticeOpen ? "Hide details" : "Show details" }}
        </button>
        <ul v-if="placementNoticeOpen" class="placement-notice__list">
          <li v-for="line in placementNotice.lines" :key="line.nodeId">
            <button
              type="button"
              class="placement-notice__node"
              @click="navigateToNode(`node-${line.nodeId}`)"
            >
              {{ line.label }}
            </button>
            {{ line.reason }}
          </li>
        </ul>
      </div>
      <button
        class="perf-mode-notice__dismiss"
        aria-label="Dismiss notice"
        @click="placementNoticeDismissed = true"
      >
        ×
      </button>
    </div>
    <div v-if="computeBanner" class="compute-error-banner" role="alert">
      <strong class="compute-error-banner__title">{{ computeBanner.title }}</strong>
      <p
        v-for="message in computeBanner.messages"
        :key="message"
        class="compute-error-banner__message"
      >
        {{ message }}
      </p>
    </div>
    <br />
    <div>
      <el-timeline>
        <el-timeline-item
          v-for="node in runInformation?.node_step_result"
          :key="node.node_id"
          :timestamp="formatTimestamp(node.start_timestamp)"
          :color="calculateColor(node)"
          @click="navigateToNode(`node-${node.node_id}`)"
        >
          <el-card class="node-card">
            <div
              v-if="nodeStore.nodeDescriptions[nodeStore.flow_id]?.[node.node_id]?.description"
              class="node-info"
            >
              <h4 class="node-title">
                {{ nodeStore.nodeDescriptions[nodeStore.flow_id][node.node_id].description }}
              </h4>
              <p class="node-description">{{ stepName(node) ?? "Step" }}</p>
            </div>
            <h4 v-else>{{ `Node ${node.node_id}` }}: {{ stepName(node) ?? "Step" }}</h4>
            <div class="node-details">
              <p>
                Duration:
                {{ formatRunTime(node.run_time_ms, node.start_timestamp, node.is_running) }}
              </p>
              <p>
                Status:
                <span
                  :class="{
                    running: !node.skipped && node.success === null && !nodeStopped(node),
                    success: !node.skipped && node.success === true,
                    failure: !node.skipped && node.success === false,
                    skipped: node.skipped || nodeStopped(node),
                  }"
                >
                  {{ statusLabel(node) }}
                </span>
                <span v-if="node.skipped" class="skipped-hint">gated off, not run</span>
              </p>
              <p v-if="node.success === false" class="failure">Error: {{ node.error }}</p>
              <el-button
                v-if="node.success === false && node.error"
                size="small"
                type="primary"
                class="fix-with-ai-btn"
                :loading="fixing === node.node_id"
                :disabled="assistantBusy"
                @click.stop="onFixWithAi(node)"
              >
                <span class="ai-icon">✨</span>
                Fix with AI
              </el-button>
            </div>
          </el-card>
        </el-timeline-item>
      </el-timeline>
    </div>
  </el-card>
</template>

<script setup lang="ts">
import { ref, computed, watch } from "vue";
import { format } from "date-fns";
import { InfoFilled, Switch } from "@element-plus/icons-vue";
import { useNodeStore } from "../../../stores/column-store";
import { useAssistantBusy } from "../../assistant/assistantBusy";
import { deliverToAssistant } from "../../assistant/assistantDelivery";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import { useDrawerStore } from "../../../stores/drawer-store";
import { computeErrorBanner } from "../../../utils/computeErrorBanner";
import { fallbackNotice } from "../../../utils/placement";

interface RunNode {
  node_id: number;
  node_name?: string;
  error?: string;
  success?: boolean;
  // Deliberately skipped behind a closed gate: succeeds without running.
  skipped?: boolean;
  // Stopped by a cancel before it reported an outcome.
  cancelled?: boolean;
}

const nodeStore = useNodeStore();
const assistantBusy = useAssistantBusy();
// The node whose Fix with AI is under way here, so only its button spins.
const fixing = ref<number | null>(null);
const editorStore = useEditorStore();
const drawerStore = useDrawerStore();
const flowStore = useFlowStore();
const runInformation = computed(() => nodeStore.currentRunResult);
const selectedNode = ref<Element | null>(null);

const openFlowSettings = () => editorStore.requestOpenFlowSettings();

const computeBanner = computed(() =>
  runInformation.value?.is_running
    ? null
    : computeErrorBanner(runInformation.value?.node_step_result),
);

const placementNotice = computed(() =>
  runInformation.value?.is_running ? null : fallbackNotice(runInformation.value?.node_step_result),
);

// Flow status. The backend leaves `success` null while the flow is running
// and sets `is_running`, so we never render a running flow as "Failed". A
// flow that never ran reports `run_type: "init"` — render that as "Not run
// yet" instead of "Failed", and skip the meaningless 0/0 node count.
const hasRun = computed(() => {
  const info = runInformation.value;
  return !!info && info.run_type !== "init";
});

const runStatusText = computed(() => {
  const info = runInformation.value;
  if (!info) return "";
  if (info.is_running) return "Running";
  if (!hasRun.value) return "No results yet";
  if (info.success) return "Succeeded";
  return info.cancelled ? "Cancelled" : "Failed";
});

// Per-state node counts; nodes blocked by an upstream failure have no result row.
const nodeBreakdown = computed(() => {
  const info = runInformation.value;
  if (!info) return [];
  const rows = info.node_step_result ?? [];
  const succeeded = rows.filter((r) => r.success === true && !r.skipped).length;
  const failed = rows.filter((r) => r.success === false).length;
  const gatedOff = rows.filter((r) => r.skipped).length;
  const running = info.is_running
    ? rows.filter((r) => r.success == null && r.is_running).length
    : 0;
  const remaining = Math.max(info.number_of_nodes - succeeded - failed - gatedOff - running, 0);
  return [
    { count: succeeded, label: "succeeded", className: "success" },
    { count: failed, label: "failed", className: "failure" },
    { count: gatedOff, label: "gated off", className: "skipped" },
    { count: running, label: "running", className: "running" },
    { count: remaining, label: info.is_running ? "waiting" : "not run", className: "skipped" },
  ].filter((part) => part.count > 0);
});

const runEnded = computed(() => !runInformation.value?.is_running);
const runCancelled = computed(
  () =>
    runEnded.value && runInformation.value?.success === false && !!runInformation.value.cancelled,
);

const runStatusClass = computed(() => ({
  running: !runEnded.value,
  success: runEnded.value && runInformation.value?.success === true,
  failure: runEnded.value && runInformation.value?.success === false && !runCancelled.value,
  skipped: runCancelled.value,
}));

const nodeStopped = (node: RunNode) => !node.skipped && !!node.cancelled;

// Performance mode skips per-step example data, so after a successful run we
// nudge the user toward Development mode to inspect step-by-step data.
const perfNoticeDismissed = ref(false);
const showPerfNotice = computed(
  () =>
    !perfNoticeDismissed.value &&
    runInformation.value?.success === true &&
    runInformation.value?.execution_mode === "Performance",
);

// The fallback notice starts folded to its summary line; the canvas badges carry each node's reason too.
const placementNoticeOpen = ref(false);
const placementNoticeDismissed = ref(false);

// Reset the dismissals whenever a new run starts so the notices can reappear.
watch(
  () => runInformation.value?.is_running,
  (isRunning) => {
    if (!isRunning) return;
    perfNoticeDismissed.value = false;
    placementNoticeDismissed.value = false;
    placementNoticeOpen.value = false;
  },
);

/** The step's type as the canvas names it; the run's own name can be a function's, such as "_func". */
const stepName = (node: RunNode): string | null => {
  const onCanvas = flowStore.vueFlowInstance?.findNode?.(String(node.node_id));
  const name = onCanvas?.data?.nodeTemplate?.name ?? node.node_name;
  return name && !name.startsWith("_") ? name : null;
};

const onFixWithAi = (node: RunNode) => {
  // — open the AI drawer and stream a server-built explanation +
  // suggested fix. The backend assembles the schema-grounded prompt
  // from ``flow_id`` + ``node_id`` so we don't have to ship the upstream
  // schema across the wire ourselves.
  fixing.value = node.node_id;
  void deliverToAssistant({
    kind: "explainRunFailure",
    flowId: nodeStore.flow_id,
    nodeId: node.node_id,
    error: node.error ?? "",
    nodeName: stepName(node) ?? `node-${node.node_id}`,
  }).finally(() => {
    if (fixing.value === node.node_id) fixing.value = null;
  });
};

const formatTimestamp = (timestamp: number) => {
  return format(new Date(timestamp * 1000), "yyyy-MM-dd HH:mm:ss");
};

const statusLabel = (node: RunNode) => {
  if (node.skipped) return "Skipped";
  if (node.success === null) return nodeStopped(node) ? "Cancelled" : "Running";
  return node.success ? "Success" : "Failure";
};

const calculateColor = (node: RunNode) => {
  if (node.skipped || nodeStopped(node)) return "var(--color-text-tertiary)";
  if (node.success === null) return "var(--color-info)";
  return node.success ? "var(--color-success)" : "var(--color-danger)";
};
const formatRunTime = (runTimeMs: number, startTimestamp: number, isRunning: boolean) => {
  let ms = runTimeMs;
  if (isRunning && startTimestamp > 0) {
    ms = Date.now() - startTimestamp * 1000;
  }
  if (ms < 0) return "Not started";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const totalSeconds = ms / 1000;
  if (totalSeconds < 60) return `${Math.round(totalSeconds)} seconds`;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = Math.round(totalSeconds % 60);
  return seconds > 0 ? `${minutes} minutes, ${seconds} seconds` : `${minutes} minutes`;
};

const navigateToNode = (nodeId: string) => {
  console.log(nodeId, "nodeId");
  if (selectedNode.value) {
    if (selectedNode.value?.classList.contains("selected")) {
      selectedNode.value.classList.remove("selected");
    }
  }

  const elementId = `#${nodeId}`;
  const nodeComponent = document.querySelector(elementId);
  drawerStore.selectNodeForPreview(Number(nodeId.slice(5)));
  if (nodeComponent) {
    if (!nodeComponent.classList.contains("selected")) {
      nodeComponent.classList.add("selected");
    }

    const button = nodeComponent.querySelector(".el-button");

    if (button) {
      let event = new MouseEvent("click", {
        bubbles: true,
        cancelable: true,
        view: window,
      });
      event.preventDefault();
      button.dispatchEvent(event);
      selectedNode.value = nodeComponent;
    }
  }
};
</script>

<style scoped>
.hide-results-button {
  margin-bottom: 10px;
}
.flow-summary {
  margin-left: 10px;
  font-weight: bold;
  color: var(--color-text-primary);
}
.node-breakdown {
  margin-left: 10px;
  font-size: 13px;
}
.node-breakdown > span:not(:first-child)::before {
  content: "·";
  margin: 0 6px;
  color: var(--color-text-tertiary);
}
.perf-mode-notice.placement-notice {
  border-color: var(--color-warning);
  background-color: var(--el-color-warning-light-9, rgba(245, 158, 11, 0.1));
}
.perf-mode-notice__icon.placement-notice__icon {
  color: var(--color-warning);
}
.perf-mode-notice__link.placement-notice__toggle {
  margin-left: 4px;
}
.placement-notice__list {
  margin: 6px 0 0;
  padding-left: 16px;
  font-size: 12px;
  color: var(--color-text-secondary);
}
.placement-notice__list li {
  margin-top: 2px;
  word-break: break-word;
}
.placement-notice__node {
  padding: 0;
  border: none;
  background: none;
  font: inherit;
  font-weight: 600;
  color: var(--color-text-primary);
  cursor: pointer;
}
.placement-notice__node:hover {
  text-decoration: underline;
}
.compute-error-banner {
  margin-top: 12px;
  padding: 10px 12px;
  border: 1px solid var(--color-danger);
  border-radius: 8px;
  font-size: 13px;
  line-height: 1.4;
  color: var(--color-text-primary);
}
.compute-error-banner__message {
  margin: 4px 0 0;
  word-break: break-word;
}
.perf-mode-notice {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  margin-top: 12px;
  padding: 10px 12px;
  border: 1px solid var(--color-info, #909399);
  border-radius: 8px;
  background-color: var(--color-info-light-9, rgba(144, 147, 153, 0.1));
  font-size: 13px;
  line-height: 1.4;
  color: var(--color-text-primary);
}
.perf-mode-notice__icon {
  flex-shrink: 0;
  font-size: 16px;
  margin-top: 1px;
  color: var(--color-text-secondary);
}
.perf-mode-notice__text {
  flex: 1;
}
.perf-mode-notice__link {
  padding: 0;
  border: none;
  background: none;
  font: inherit;
  font-weight: 600;
  color: var(--color-accent, var(--el-color-primary));
  cursor: pointer;
  text-decoration: underline;
  text-underline-offset: 2px;
}
.perf-mode-notice__link:hover {
  opacity: 0.8;
}
.perf-mode-notice__dismiss {
  flex-shrink: 0;
  border: none;
  background: transparent;
  font-size: 16px;
  line-height: 1;
  cursor: pointer;
  color: var(--color-text-secondary);
  padding: 0 2px;
}
.perf-mode-notice__dismiss:hover {
  color: var(--color-text-primary);
}
.node-card {
  padding: 15px;
}
.node-details p {
  margin: 5px 0;
}
.success {
  color: var(--color-success);
}
.failure {
  color: var(--color-danger);
}
.skipped {
  color: var(--color-text-tertiary);
}
.skipped-hint {
  margin-left: 6px;
  font-size: 11px;
  color: var(--color-text-tertiary);
}
.fix-with-ai-btn {
  margin-top: 6px;
}
.ai-icon {
  margin-right: 4px;
}
.running {
  animation: pulse 1.5s infinite;
}

@keyframes pulse {
  0% {
    opacity: 1;
  }
  50% {
    opacity: 0.4;
  }
  100% {
    opacity: 1;
  }
}

.node-info {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.node-title {
  margin: 0;
  font-size: 16px;
  font-weight: 600;
  color: var(--color-text-primary);
}

.node-description {
  margin: 0;
  font-size: 14px;
  color: var(--color-text-secondary);
  line-height: 1.4;
  overflow: hidden;
  text-overflow: ellipsis;
  display: -webkit-box;
  -webkit-box-orient: vertical;
}
</style>
