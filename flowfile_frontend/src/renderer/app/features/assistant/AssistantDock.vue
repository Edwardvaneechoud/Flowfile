<script setup lang="ts">
// The assistant, docked beside every page (mounted once in AppLayout). Hosts the
// AI assistant body and the "Ask your data" mode, and shows what it takes from the
// page as removable chips. A file dropped on the dock becomes a source of the question.

import { computed, nextTick, onBeforeUnmount, reactive, ref, watch } from "vue";
import { useRoute } from "vue-router";
import AiAssistant from "../ai/AiAssistant.vue";
import { DRAG_WATCHDOG_MS, hasFiles } from "../../composables/useFileDropImport";
import authService from "../../services/auth.service";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantAskStore, type AskTable } from "../../stores/assistant-ask-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowStore } from "../../stores/flow-store";
import { useNodeStore } from "../../stores/node-store";
import AskPanel from "./AskPanel.vue";
import ContextChip from "./ContextChip.vue";
import FixRunCard from "./FixRunCard.vue";
import PasteCard from "./PasteCard.vue";
import { canvasNode, readCanvasSelection } from "./canvasSelection";
import { applyChecks, checkReference, droppedText, type ReferenceCheck } from "./contextCheck";
import { pageContext } from "./pageContext";

const route = useRoute();
const aiStore = useAiStore();
const askStore = useAssistantAskStore();
const editorStore = useEditorStore();
const flowStore = useFlowStore();
const nodeStore = useNodeStore();

const open = computed(() => editorStore.isAiOpen);

// Core answers the /ai/assistant routes on a desktop only (404 wherever sharing is on), so Ask,
// Paste and Explain and fix show only there.
const assistantRoutes = computed(() => authService.isInDesktopMode());

const canvasNodes = computed(() => {
  if (route.name !== "designer") return [];
  const instance = flowStore.vueFlowInstance;
  const selected = readCanvasSelection(instance);
  if (editorStore.isDrawerOpen && nodeStore.nodeId > 0) {
    selected.push(canvasNode(instance, nodeStore.nodeId));
  }
  return selected;
});

const items = computed(() =>
  pageContext({
    routeName: typeof route.name === "string" ? route.name : null,
    query: route.query,
    params: route.params,
    flowId: flowStore.flowId,
    nodes: canvasNodes.value,
  }),
);

// Chips removed by hand stay removed until the page changes.
const removed = ref(new Set<string>());
watch(
  () => route.fullPath,
  () => {
    removed.value = new Set();
  },
);

const checks = reactive(new Map<string, ReferenceCheck>());

// References are checked while the dock is open, through the routes their pages use.
watch(
  [open, () => items.value.filter((i) => i.kind === "ref").map((i) => i.key)],
  ([isOpen, keys]) => {
    for (const key of Array.from(checks.keys())) if (!keys.includes(key)) checks.delete(key);
    if (!isOpen) return;
    for (const item of items.value) {
      if (item.kind !== "ref" || checks.has(item.key)) continue;
      const key = item.key;
      checks.set(key, { status: "ok", name: null });
      void checkReference(item.refKind, item.id).then((result) => {
        if (checks.has(key)) checks.set(key, result);
      });
    }
  },
  { immediate: true },
);

const shown = computed(() => applyChecks(items.value, checks, removed.value));
const chips = computed(() => shown.value.chips);
const dropped = computed(() => shown.value.dropped);

// The store reads these when Send is pressed.
watch(chips, (current) => aiStore.setPageContext(current), { immediate: true });

const removeChip = (key: string): void => {
  removed.value = new Set([...removed.value, key]);
};

// The catalog tables in context are what an ask reads, with the files dropped here.
const askTables = computed<AskTable[]>(() =>
  chips.value.flatMap((chip) =>
    chip.kind === "ref" && chip.refKind === "table"
      ? [{ key: chip.key, id: Number(chip.id), label: chip.label }]
      : [],
  ),
);

type DockMode = "ask" | "chat";
const chosenMode = ref<DockMode | null>(null);
watch(
  () => route.fullPath,
  () => {
    chosenMode.value = null;
  },
);
// "Ask your data" unless chosen otherwise, while a table or a file is there to ask about.
const mode = computed<DockMode>(() => {
  if (!assistantRoutes.value) return "chat";
  const sources = askTables.value.length + askStore.pickedTables.length + askStore.files.length;
  return chosenMode.value ?? (sources > 0 ? "ask" : "chat");
});

// The answer stays in view on the page its flow opened on.
const keepAsking = (): void => {
  void nextTick(() => {
    chosenMode.value = "ask";
  });
};

// A staged paste is reviewed in the Assistant body, where the diff preview is.
const showStaged = (): void => {
  void nextTick(() => {
    chosenMode.value = "chat";
  });
};

const dropping = ref(false);
// WKWebView can swallow the closing dragleave, so the outline clears itself.
let dragWatchdog: ReturnType<typeof setTimeout> | null = null;

const stopDropping = (): void => {
  dropping.value = false;
  if (dragWatchdog) clearTimeout(dragWatchdog);
  dragWatchdog = null;
};
onBeforeUnmount(stopDropping);

const carriesFiles = (event: DragEvent): boolean => assistantRoutes.value && hasFiles(event);

const onDragOver = (event: DragEvent): void => {
  if (!carriesFiles(event)) return;
  event.preventDefault();
  dropping.value = true;
  if (dragWatchdog) clearTimeout(dragWatchdog);
  dragWatchdog = setTimeout(stopDropping, DRAG_WATCHDOG_MS);
};

const onDragLeave = (event: DragEvent): void => {
  const dock = event.currentTarget as HTMLElement;
  if (!dock.contains(event.relatedTarget as Node | null)) stopDropping();
};

const onDrop = async (event: DragEvent): Promise<void> => {
  if (!carriesFiles(event)) return;
  event.preventDefault();
  stopDropping();
  chosenMode.value = "ask";
  for (const file of Array.from(event.dataTransfer?.files ?? [])) await askStore.upload(file);
};

const close = (): void => {
  editorStore.closeAiDrawer();
};
</script>

<template>
  <aside
    v-if="open"
    class="assistant-dock"
    :class="{ 'is-dropping': dropping }"
    data-testid="assistant-dock"
    aria-label="Assistant"
    @dragover="onDragOver"
    @dragleave="onDragLeave"
    @dragend="stopDropping"
    @drop="onDrop"
  >
    <header class="assistant-dock__header">
      <span class="material-icons assistant-dock__icon" aria-hidden="true">auto_awesome</span>
      <h2 class="assistant-dock__title">Assistant</h2>
      <button
        type="button"
        class="btn btn-ghost btn-icon btn-sm assistant-dock__close"
        aria-label="Close the assistant"
        data-testid="assistant-dock-close"
        @click="close"
      >
        <i class="fa-solid fa-xmark" aria-hidden="true"></i>
      </button>
    </header>
    <div
      v-if="assistantRoutes"
      class="assistant-dock__modes"
      role="group"
      aria-label="Assistant mode"
    >
      <button
        type="button"
        class="assistant-dock__mode"
        :class="{ 'is-on': mode === 'ask' }"
        :aria-pressed="mode === 'ask'"
        data-testid="assistant-mode-ask"
        @click="chosenMode = 'ask'"
      >
        Ask your data
      </button>
      <button
        type="button"
        class="assistant-dock__mode"
        :class="{ 'is-on': mode === 'chat' }"
        :aria-pressed="mode === 'chat'"
        data-testid="assistant-mode-chat"
        @click="chosenMode = 'chat'"
      >
        Assistant
      </button>
    </div>
    <!-- Cards and actions for the page in view go here. -->
    <div v-if="assistantRoutes" class="assistant-dock__cards" data-testid="assistant-dock-cards">
      <FixRunCard
        v-if="route.name === 'designer' && flowStore.flowId > 0"
        :flow-id="flowStore.flowId"
        @started="chosenMode = 'chat'"
      />
      <PasteCard @staged="showStaged" />
    </div>
    <AskPanel
      v-if="mode === 'ask'"
      class="assistant-dock__body"
      :tables="askTables"
      :dropped="dropped"
      @remove-table="removeChip"
      @opened="keepAsking"
    />
    <AiAssistant v-show="mode === 'chat'" class="assistant-dock__body">
      <template #context>
        <div
          v-if="chips.length > 0 || dropped.length > 0"
          class="assistant-dock__context"
          data-testid="assistant-context"
        >
          <ContextChip
            v-for="chip in chips"
            :key="chip.key"
            :label="chip.label"
            data-testid="assistant-chip"
            @remove="removeChip(chip.key)"
          />
          <p
            v-if="dropped.length > 0"
            class="assistant-dock__dropped"
            data-testid="assistant-context-dropped"
          >
            {{ droppedText(dropped) }}
          </p>
        </div>
      </template>
    </AiAssistant>
  </aside>
</template>

<style scoped>
.assistant-dock {
  display: flex;
  flex-direction: column;
  flex-shrink: 0;
  width: 420px;
  max-width: 50%;
  height: 100%;
  min-height: 0;
  border-left: 1px solid var(--color-border-light);
  background: var(--color-background-primary);
}

.assistant-dock__header {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
}

.assistant-dock__icon {
  font-size: var(--font-size-xl);
  color: var(--color-accent);
}

.assistant-dock__title {
  flex: 1;
  margin: 0;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.assistant-dock__close {
  font-size: var(--font-size-base);
}

.assistant-dock.is-dropping {
  outline: 2px dashed var(--color-accent);
  outline-offset: -4px;
}

.assistant-dock__modes {
  display: flex;
  gap: var(--spacing-1);
  padding: var(--spacing-1) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
}

.assistant-dock__mode {
  padding: var(--spacing-1) var(--spacing-2);
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  cursor: pointer;
}

.assistant-dock__mode:hover,
.assistant-dock__mode:focus-visible {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
  outline: none;
}

.assistant-dock__mode.is-on {
  border-color: var(--color-border-primary);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
}

.assistant-dock__cards:empty {
  display: none;
}

.assistant-dock__body {
  flex: 1;
  min-height: 0;
}

.assistant-dock__context {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1);
}

.assistant-dock__dropped {
  flex-basis: 100%;
  margin: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

@media (max-width: 640px) {
  .assistant-dock {
    position: fixed;
    inset: var(--topbar-height) 0 0;
    z-index: 900;
    width: auto;
    max-width: none;
  }
}
</style>
