<script setup lang="ts">
// Build with AI's conversation in the assistant dock while the Node Designer is open: the node in a
// removable chip, its own trail and composer. Removing the chip returns the dock to the general chat;
// nothing said here goes into that chat, and nothing of the chat comes here.
import { computed, nextTick, onMounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { ElMessage, ElMessageBox } from "element-plus";
import type { NodeDesignMatch } from "../../../api/ai.api";
import { duplicateNode } from "../../../pages/nodeDesigner/loadSave";
import { useAiNodeDesignerStore } from "../../../stores/ai-node-designer-store";
import { useNodeDesignerStore } from "../../../stores/node-designer-store";
import NodeDesignCard from "./NodeDesignCard.vue";
import { draftStatus, locate, promptPlaceholder, type QuestionPicks } from "./nodeDesign";

const ai = useAiNodeDesignerStore();
const designer = useNodeDesignerStore();
const router = useRouter();

const prompt = ref("");
const trail = ref<HTMLElement>();
const input = ref<HTMLTextAreaElement>();
const undoNote = ref<string | null>(null);

const nodeName = computed(() => designer.designerState.node_name.trim() || "Untitled node");
const status = computed(() => draftStatus(designer.sourceFile, designer.isDirty));
const placeholder = computed(() =>
  promptPlaceholder(
    designer.sourceFile,
    designer.designerState.sections.reduce((n, s) => n + s.components.length, 0),
  ),
);
const pendingId = computed(() => ai.pending?.entryId ?? null);

async function toEnd() {
  await nextTick();
  trail.value?.scrollTo({ top: trail.value.scrollHeight });
}

// A reply filling in its card moves the trail as much as a new message does.
watch(
  () => ai.entries.map((e) => (e.role === "assistant" ? `${e.id}:${e.state}` : e.id)).join(","),
  toEnd,
);
onMounted(toEnd);

async function submit() {
  const text = prompt.value.trim();
  if (!text || ai.busy) return;
  prompt.value = "";
  undoNote.value = null;
  await ai.send(text);
}

function onKey(event: KeyboardEvent) {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    void submit();
  }
}

async function apply(entryId: number) {
  const ok = await ai.apply(entryId);
  if (!ok)
    ElMessage.warning("The draft changed since this was proposed. Rework it on the latest draft.");
}

async function undo() {
  undoNote.value = (await ai.undo())
    ? null
    : "The draft was edited after this change, so Undo would replace those edits. The change is listed above; reverse it by hand or ask for it.";
}

function showForm(target: { section: string; control: string | null }) {
  const where = locate(designer.sections, target.section, target.control);
  if (!where) return;
  designer.activeTab = "form";
  designer.formMode = "edit";
  if (where.control === null) designer.selectSection(where.section);
  else designer.selectComponent(where.section, where.control);
}

function showCode() {
  designer.activeTab = "code";
  if (designer.expanded && designer.expanded !== "code") designer.expanded = null;
}

async function confirmLeaveDraft(): Promise<boolean> {
  if (!designer.isDirty) return true;
  const message = designer.sourceFile
    ? "This node has unsaved changes. They stay as a local draft you can restore when you open it again. Continue?"
    : "This new node is not saved. The copy takes its place, and its unsaved work is lost. Continue?";
  try {
    await ElMessageBox.confirm(message, "Unsaved changes", {
      confirmButtonText: "Continue",
      cancelButtonText: "Stay",
      type: "warning",
    });
    return true;
  } catch {
    return false;
  }
}

async function openMatch(match: NodeDesignMatch) {
  if (!match.file_name) return;
  await router.push({ name: "nodeDesigner", query: { openFile: match.file_name } });
}

async function copyMatch(entryId: number, match: NodeDesignMatch) {
  const request = ai.requestOf(entryId);
  const earlier = ai.trail();
  if (!match.file_name || !(await confirmLeaveDraft())) return;
  let name: string;
  try {
    const answer = await ElMessageBox.prompt(
      "Name the copy. It must differ from the original.",
      "Use a copy",
      {
        inputValue: `${match.name} copy`,
        confirmButtonText: "Make the copy",
        inputValidator: (value: string) => {
          const trimmed = (value ?? "").trim();
          if (!trimmed) return "Give the copy a name.";
          if (trimmed.toLowerCase() === match.name.trim().toLowerCase()) {
            return "Choose a name that differs from the original.";
          }
          return true;
        },
      },
    );
    name = String(answer.value).trim();
  } catch {
    return;
  }
  try {
    await duplicateNode(match.file_name);
    designer.nodeMetadata.node_name = name;
    ai.open();
    ElMessage.info(`Made a copy named “${name}”. The original is unchanged; Save writes the copy.`);
    if (request) await ai.carryOver(request, `Use a copy named “${name}”: ${request}`, earlier);
  } catch (err) {
    const message = (err as { message?: string }).message ?? "error";
    ElMessage.error(`Could not make the copy: ${message}`);
  }
}

function answer(entryId: number, questions: unknown, picks: QuestionPicks) {
  void ai.answer(entryId, questions as never, picks);
}
</script>

<template>
  <section class="nd-panel" data-testid="nd-panel" aria-label="Build this node with AI">
    <header class="nd-panel__target">
      <span class="nd-panel__chip" data-testid="nd-target">
        <i class="fa-solid fa-puzzle-piece" aria-hidden="true"></i>
        <span class="nd-panel__name">{{ nodeName }}</span>
        <span class="nd-panel__status" :data-status="status" data-testid="nd-status">{{
          status
        }}</span>
        <button
          type="button"
          class="nd-panel__remove"
          aria-label="Back to the chat"
          title="Back to the chat"
          data-testid="nd-target-remove"
          @click="ai.leave()"
        >
          <i class="fa-solid fa-xmark" aria-hidden="true"></i>
        </button>
      </span>
    </header>

    <div ref="trail" class="nd-panel__trail" data-testid="nd-trail">
      <p v-if="designer.codeOnly" class="nd-panel__notice" data-testid="nd-code-only">
        This node is open as code only, so its form cannot be edited here. Build with AI changes
        nodes the visual designer can open; edit this one in the Code pane.
      </p>
      <p v-else-if="!ai.entries.length" class="nd-panel__empty">
        Describe the node, or what to change. Each answer is checked and shown for review; nothing
        changes until you apply it, and nothing is saved until you press Save.
      </p>
      <template v-for="entry in ai.entries" :key="entry.id">
        <p v-if="entry.role === 'user'" class="nd-panel__bubble" data-testid="nd-user">
          {{ entry.text }}
        </p>
        <p v-else-if="entry.role === 'note'" class="nd-panel__note" data-testid="nd-note">
          {{ entry.text }}
        </p>
        <NodeDesignCard
          v-else
          :entry="entry"
          :pending-id="pendingId"
          :busy="ai.busy"
          @apply="apply(entry.id)"
          @discard="ai.discard(entry.id)"
          @rework="ai.rework(entry.id)"
          @answer="answer(entry.id, entry.response?.questions, $event)"
          @start-new="ai.startNew(entry.id)"
          @open-match="openMatch"
          @copy-match="copyMatch(entry.id, $event)"
          @show-form="showForm"
          @show-code="showCode"
        />
      </template>
    </div>

    <div v-if="ai.canUndo" class="nd-panel__undo">
      <button
        type="button"
        class="btn btn-secondary btn-xs"
        data-testid="nd-undo"
        :disabled="!ai.undoCurrent()"
        :title="
          ai.undoCurrent()
            ? 'Put the draft back as it was before the last applied change'
            : 'You edited the draft after this change, so Undo would replace your edits'
        "
        @click="undo"
      >
        Undo AI change
      </button>
      <span v-if="undoNote" class="nd-panel__undo-note" role="status">{{ undoNote }}</span>
    </div>

    <form class="nd-panel__composer" @submit.prevent="submit">
      <textarea
        ref="input"
        v-model="prompt"
        class="nd-panel__input"
        rows="3"
        :placeholder="placeholder"
        :disabled="designer.codeOnly"
        aria-label="What the node should do"
        data-testid="nd-prompt"
        @keydown="onKey"
      ></textarea>
      <div class="nd-panel__send">
        <button
          v-if="ai.busy"
          type="button"
          class="btn btn-secondary btn-sm"
          data-testid="nd-stop"
          @click="ai.cancel()"
        >
          Stop
        </button>
        <button
          v-else
          type="submit"
          class="btn btn-primary btn-sm"
          :disabled="!prompt.trim() || designer.codeOnly"
          data-testid="nd-send"
        >
          Send
        </button>
      </div>
    </form>
  </section>
</template>

<style scoped>
.nd-panel {
  display: flex;
  flex-direction: column;
  min-height: 0;
  height: 100%;
}
.nd-panel__target {
  padding: var(--spacing-2) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
}
.nd-panel__chip {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  max-width: 100%;
  padding: 2px 4px 2px 8px;
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-full);
  font-size: var(--font-size-sm);
}
.nd-panel__name {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-weight: var(--font-weight-medium);
}
.nd-panel__status {
  font-size: var(--font-size-xs);
  padding: 0 6px;
  border-radius: var(--border-radius-full);
  background: var(--color-background-secondary);
  color: var(--color-text-secondary);
}
.nd-panel__status[data-status="Unsaved"] {
  background: var(--color-warning-light);
  color: var(--color-warning-darker);
}
.nd-panel__status[data-status="New"] {
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
}
.nd-panel__remove {
  border: none;
  background: transparent;
  color: var(--color-text-secondary);
  cursor: pointer;
  padding: 2px 6px;
  border-radius: var(--border-radius-full);
}
.nd-panel__remove:hover,
.nd-panel__remove:focus-visible {
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
}
.nd-panel__trail {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  padding: var(--spacing-3);
  display: flex;
  flex-direction: column;
  gap: var(--spacing-3);
}
.nd-panel__empty,
.nd-panel__notice {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}
.nd-panel__notice {
  padding: var(--spacing-2);
  border-radius: var(--border-radius-md);
  background: var(--color-info-light);
}
.nd-panel__bubble {
  align-self: flex-end;
  max-width: 85%;
  margin: 0;
  padding: var(--spacing-2) var(--spacing-3);
  border-radius: var(--border-radius-lg);
  background: var(--color-accent-subtle);
  font-size: var(--font-size-sm);
  white-space: pre-wrap;
}
.nd-panel__note {
  align-self: center;
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}
.nd-panel__undo {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 2px;
  padding: 0 var(--spacing-3) var(--spacing-1);
}
.nd-panel__undo-note {
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}
.nd-panel__composer {
  border-top: 1px solid var(--color-border-light);
  padding: var(--spacing-2) var(--spacing-3) var(--spacing-3);
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}
.nd-panel__input {
  width: 100%;
  box-sizing: border-box;
  resize: vertical;
  min-height: 60px;
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  font-size: var(--font-size-sm);
}
.nd-panel__input:focus {
  outline: none;
  border-color: var(--color-accent);
}
.nd-panel__send {
  display: flex;
  justify-content: flex-end;
}
</style>
