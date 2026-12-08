<script setup lang="ts">
// The assistant, docked beside every page (mounted once in AppLayout). Hosts the
// AI assistant body and the "Ask your data" mode, and shows what it takes from the
// page as removable chips. A file dropped on the dock becomes a source of the question.

import { computed, nextTick, reactive, ref, watch } from "vue";
import { useRoute } from "vue-router";
import AiAssistant from "../ai/AiAssistant.vue";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantAskStore, type AskTable } from "../../stores/assistant-ask-store";
import { useEditorStore } from "../../stores/editor-store";
import { useFlowStore } from "../../stores/flow-store";
import { useNodeStore } from "../../stores/node-store";
import { parseResourceUri } from "../search/resourceUri";
import AskPanel from "./AskPanel.vue";
import FixRunCard from "./FixRunCard.vue";
import PasteCard from "./PasteCard.vue";
import { applyChecks, checkReference, type ReferenceCheck } from "./contextCheck";
import { pageContext } from "./pageContext";

const route = useRoute();
const aiStore = useAiStore();
const askStore = useAssistantAskStore();
const editorStore = useEditorStore();
const flowStore = useFlowStore();
const nodeStore = useNodeStore();

const open = computed(() => editorStore.isAiOpen);

type CanvasNode = { id: string; data?: { id?: number | string; label?: string | null } };

const canvasNodes = computed(() => {
  if (route.name !== "designer") return [];
  const instance = flowStore.vueFlowInstance;
  const toNode = (n: CanvasNode) => ({
    id: Number(n.data?.id ?? n.id),
    label: n.data?.label ?? null,
  });
  const selected = ((instance?.getSelectedNodes?.value ?? []) as CanvasNode[]).map(toNode);
  if (editorStore.isDrawerOpen && nodeStore.nodeId > 0) {
    const all = (instance?.getNodes?.value ?? []) as CanvasNode[];
    const openNode = all.map(toNode).find((n) => n.id === nodeStore.nodeId);
    selected.push(openNode ?? { id: nodeStore.nodeId, label: null });
  }
  return selected.filter((n) => Number.isFinite(n.id));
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
  ([isOpen, uris]) => {
    for (const uri of Array.from(checks.keys())) if (!uris.includes(uri)) checks.delete(uri);
    if (!isOpen) return;
    for (const uri of uris) {
      if (checks.has(uri)) continue;
      checks.set(uri, { status: "ok", name: null });
      void checkReference(uri).then((result) => {
        if (checks.has(uri)) checks.set(uri, result);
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
  chips.value.flatMap((chip) => {
    if (chip.kind !== "ref") return [];
    const ref = parseResourceUri(chip.uri);
    return ref?.kind === "table" ? [{ key: chip.key, id: Number(ref.id), label: chip.label }] : [];
  }),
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
const mode = computed<DockMode>(
  () =>
    chosenMode.value ?? (askTables.value.length > 0 || askStore.files.length > 0 ? "ask" : "chat"),
);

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
const carriesFiles = (event: DragEvent): boolean =>
  Array.from(event.dataTransfer?.types ?? []).includes("Files");

const onDragOver = (event: DragEvent): void => {
  if (!carriesFiles(event)) return;
  event.preventDefault();
  dropping.value = true;
};

const onDragLeave = (event: DragEvent): void => {
  const dock = event.currentTarget as HTMLElement;
  if (!dock.contains(event.relatedTarget as Node | null)) dropping.value = false;
};

const onDrop = async (event: DragEvent): Promise<void> => {
  if (!carriesFiles(event)) return;
  event.preventDefault();
  dropping.value = false;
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
    @drop="onDrop"
  >
    <header class="assistant-dock__header">
      <span class="material-icons assistant-dock__icon" aria-hidden="true">auto_awesome</span>
      <h2 class="assistant-dock__title">Assistant</h2>
      <button
        type="button"
        class="assistant-dock__close"
        aria-label="Close the assistant"
        data-testid="assistant-dock-close"
        @click="close"
      >
        <span class="material-icons" aria-hidden="true">close</span>
      </button>
    </header>
    <div class="assistant-dock__modes" role="group" aria-label="Assistant mode">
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
    <div class="assistant-dock__cards" data-testid="assistant-dock-cards">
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
          <span
            v-for="chip in chips"
            :key="chip.key"
            class="assistant-dock__chip"
            data-testid="assistant-chip"
          >
            <span class="assistant-dock__chip-label">{{ chip.label }}</span>
            <button
              type="button"
              class="assistant-dock__chip-remove"
              :aria-label="`Remove ${chip.label}`"
              @click="removeChip(chip.key)"
            >
              <span class="material-icons" aria-hidden="true">close</span>
            </button>
          </span>
          <p
            v-if="dropped.length > 0"
            class="assistant-dock__dropped"
            data-testid="assistant-context-dropped"
          >
            Left out {{ dropped.join(", ") }}: not found, or not yours to read.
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
  font-size: 18px;
  color: var(--color-accent);
}

.assistant-dock__title {
  flex: 1;
  margin: 0;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.assistant-dock__close {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 28px;
  height: 28px;
  padding: 0;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  cursor: pointer;
}

.assistant-dock__close:hover,
.assistant-dock__close:focus-visible {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
  outline: none;
}

.assistant-dock__close .material-icons {
  font-size: 18px;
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
  padding: 2px var(--spacing-2);
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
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

.assistant-dock__chip {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  max-width: 100%;
  padding: 1px 2px 1px var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
}

.assistant-dock__chip-label {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.assistant-dock__chip-remove {
  display: inline-flex;
  align-items: center;
  padding: 0;
  border: none;
  background: transparent;
  color: var(--color-text-tertiary);
  cursor: pointer;
}

.assistant-dock__chip-remove:hover,
.assistant-dock__chip-remove:focus-visible {
  color: var(--color-text-primary);
  outline: none;
}

.assistant-dock__chip-remove .material-icons {
  font-size: 14px;
}

.assistant-dock__dropped {
  flex-basis: 100%;
  margin: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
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
