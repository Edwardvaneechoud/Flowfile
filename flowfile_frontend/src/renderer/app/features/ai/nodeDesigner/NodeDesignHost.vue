<script setup lang="ts">
/**
 * A node-building reply in the chat trail: its card, held by the node store, and what its buttons do to
 * the draft on screen. Undo sits under the card applied last.
 */
import { computed, ref } from "vue";
import { useRouter } from "vue-router";
import { ElMessage, ElMessageBox } from "element-plus";
import type { NodeDesignMatch, NodeDesignQuestion } from "../../../api/ai.api";
import { duplicateNode } from "../../../pages/nodeDesigner/loadSave";
import {
  useAiNodeDesignerStore,
  type AssistantEntry,
} from "../../../stores/ai-node-designer-store";
import { useNodeDesignerStore } from "../../../stores/node-designer-store";
import NodeDesignCard from "./NodeDesignCard.vue";
import { locate, type QuestionPicks } from "./nodeDesign";

const props = defineProps<{ entry: AssistantEntry }>();

const ai = useAiNodeDesignerStore();
const designer = useNodeDesignerStore();
const router = useRouter();

const undoNote = ref<string | null>(null);
const pendingId = computed(() => ai.pending?.entryId ?? null);
const undoShown = computed(() => !props.entry.inert && ai.lastApplied?.entryId === props.entry.id);

async function apply() {
  const ok = await ai.apply(props.entry.id);
  if (!ok)
    ElMessage.warning("The draft changed since this was proposed. Rework it on the latest draft.");
}

async function undo() {
  undoNote.value = (await ai.undo())
    ? null
    : "The draft was edited after this change, so Undo would replace those edits. The change is listed above; reverse it by hand or ask for it.";
}

function answer(picks: QuestionPicks) {
  const questions = (props.entry.response?.questions ?? []) as NodeDesignQuestion[];
  void ai.answer(props.entry.id, questions, picks);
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

async function copyMatch(match: NodeDesignMatch) {
  const request = ai.requestOf(props.entry.id);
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
    ElMessage.info(`Made a copy named “${name}”. The original is unchanged; Save writes the copy.`);
    if (!request) return;
    // The copy is the node now, so nodes that exist are not offered again.
    ai.offerMatches = false;
    await ai.send(request, { shown: `Use a copy named “${name}”: ${request}` });
  } catch (err) {
    const message = (err as { message?: string }).message ?? "error";
    ElMessage.error(`Could not make the copy: ${message}`);
  }
}
</script>

<template>
  <div class="nd-host" data-testid="nd-host">
    <NodeDesignCard
      :entry="entry"
      :pending-id="pendingId"
      :busy="ai.busy"
      @apply="apply"
      @discard="ai.discard(entry.id)"
      @rework="ai.rework(entry.id)"
      @answer="answer"
      @start-new="ai.startNew(entry.id)"
      @start-another="ai.startAnother(entry.id)"
      @change-this="ai.changeThis(entry.id)"
      @open-match="openMatch"
      @copy-match="copyMatch"
      @show-form="showForm"
      @show-code="showCode"
    />
    <div v-if="undoShown" class="nd-host__undo">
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
      <span v-if="undoNote" class="nd-host__undo-note" role="status">{{ undoNote }}</span>
    </div>
  </div>
</template>

<style scoped>
.nd-host {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}
.nd-host__undo {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 2px;
}
.nd-host__undo-note {
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}
</style>
