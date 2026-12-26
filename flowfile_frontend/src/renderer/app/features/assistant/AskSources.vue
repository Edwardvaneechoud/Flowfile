<script setup lang="ts">
// The sources row above the chat's box: the page's chips, the tables and files added, add links, and
// what a question with none of them reads: a follow-up's tables, or the tables the assistant finds.
import { computed, ref } from "vue";
import type { ProfileSource } from "../../api/assistant.api";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore } from "../../stores/ai-store";
import {
  ASK_MAX_SOURCES,
  ASK_SUFFIXES,
  askTablesWith,
  useAssistantAskStore,
  type AskTable,
} from "../../stores/assistant-ask-store";
import { iconOf, itemName } from "../ai/frame/sentLine";
import AskTablePicker from "./AskTablePicker.vue";
import ContextChip from "./ContextChip.vue";
import { droppedText } from "./contextCheck";
import { chipKind, type PageContextItem } from "./pageContext";

const props = withDefaults(
  defineProps<{
    // The page's chips, and the catalog tables among them.
    chips: PageContextItem[];
    tables: AskTable[];
    // The page's items that could not be read.
    dropped?: string[];
    // Something runs already, so no profile starts.
    busy?: boolean;
    // Core answers the ask routes here (a desktop), so tables and files can be added.
    canAdd?: boolean;
  }>(),
  { dropped: () => [], busy: false, canAdd: false },
);
const emit = defineEmits<{
  (e: "remove-chip", key: string): void;
  (e: "profile", source: ProfileSource): void;
}>();
defineSlots<{
  // More actions at the end of the add links, such as the host's Paste.
  links?(): unknown;
}>();

const askStore = useAssistantAskStore();
const settings = useAiSettingsStore();
const aiStore = useAiStore();

const fileInput = ref<HTMLInputElement | null>(null);
const picking = ref(false);

// The page's own tables, then the ones added here; the page's show once, as its chips.
const tables = computed(() => askTablesWith(props.tables, askStore.pickedTables));
const addedTables = computed(() =>
  tables.value.filter((t) => !props.tables.some((p) => p.key === t.key)),
);
const sourceCount = computed(() => tables.value.length + askStore.files.length);
const shows = computed(
  () =>
    props.canAdd ||
    props.chips.length > 0 ||
    props.dropped.length > 0 ||
    aiStore.followChips.length > 0,
);

const chipName = (table: AskTable): string =>
  itemName(
    "table",
    table.label,
    tables.value.map((t) => t.label),
  );

// "What's in this table?" profiles the one file or table there.
const oneSource = computed(() => {
  if (sourceCount.value !== 1) return null;
  const [table] = tables.value;
  if (table) {
    const name = askStore.sourcesWith(props.tables).table_names?.[table.id];
    const source = { file: null, table_id: table.id, ...(name ? { table_name: name } : {}) };
    return { source, noun: "table" };
  }
  return { source: { file: askStore.files[0].path, table_id: null }, noun: "file" };
});
const canProfile = computed(
  () => settings.aiUsable && oneSource.value !== null && !props.busy && askStore.uploading === 0,
);

const profile = (): void => {
  if (!oneSource.value || !canProfile.value) return;
  emit("profile", oneSource.value.source);
};

const accept = ASK_SUFFIXES.join(",");

// The flow chip stands for its tables too; "Any table" shows once it is removed.
const FLOW_CHIP_TITLE = "Data questions use the selected step or the final output of this flow";
const NODE_CHIP_TITLE = "Messages build this node. Remove it to chat about anything else.";

const pickFile = (): void => fileInput.value?.click();

// A file that could not be added says so here, whether it was chosen or dropped on the panel.
const uploadErrors = ref<string[]>([]);

const addFiles = async (files: File[]): Promise<void> => {
  uploadErrors.value = [];
  for (const file of files) {
    const failed = await askStore.upload(file);
    if (failed) uploadErrors.value = [...uploadErrors.value, failed];
  }
};

const onPicked = async (event: Event): Promise<void> => {
  const input = event.target as HTMLInputElement;
  const picked = Array.from(input.files ?? []);
  input.value = "";
  await addFiles(picked);
};

defineExpose({ addFiles });
</script>

<template>
  <div v-if="shows" class="ask-sources" data-testid="chat-sources">
    <ContextChip
      v-for="chip in chips"
      :key="chip.key"
      :label="chip.label"
      :title="
        chip.kind === 'flow'
          ? FLOW_CHIP_TITLE
          : chip.kind === 'customNode'
            ? NODE_CHIP_TITLE
            : undefined
      "
      :icon="chip.kind === 'customNode' ? 'fa-puzzle-piece' : iconOf(chipKind(chip))"
      :mark="chip.kind === 'customNode' ? chip.status : null"
      data-testid="assistant-chip"
      @remove="emit('remove-chip', chip.key)"
    />
    <!-- dashed: read only if the question calls for it; shown wherever they are sent -->
    <ContextChip
      v-for="chip in aiStore.followChips"
      :key="chip.key"
      :label="chip.label"
      :title="`${chip.title}\n${aiStore.followHint}`"
      :icon="iconOf(chip.kind)"
      maybe
      data-testid="chat-follow-chip"
      @remove="aiStore.stopFollowing()"
    />
    <template v-if="canAdd">
      <ContextChip
        v-if="aiStore.findsTables"
        label="Any table"
        title="No table picked: the assistant looks for the ones your question needs"
        icon="fa-magnifying-glass"
        maybe
        data-testid="chat-find-chip"
        @remove="aiStore.stopFinding()"
      />
      <ContextChip
        v-for="table in addedTables"
        :key="table.key"
        :label="chipName(table)"
        :title="table.label"
        icon="fa-table"
        data-testid="chat-source"
        @remove="askStore.removeTable(table.key)"
      />
      <ContextChip
        v-for="file in askStore.files"
        :key="file.path"
        :label="file.name"
        :title="file.path"
        icon="fa-file-lines"
        data-testid="chat-source"
        @remove="askStore.removeFile(file.path)"
      />
      <span v-if="askStore.uploading > 0" class="assistant-hint">Uploading…</span>
      <p
        v-for="(line, index) in uploadErrors"
        :key="index"
        class="assistant-error ask-sources__block"
        data-testid="chat-source-error"
      >
        {{ line }}
      </p>
      <div class="ask-sources__links">
        <button type="button" class="assistant-link" data-testid="chat-pick-file" @click="pickFile">
          {{ sourceCount === 0 ? "Choose a file" : "Add a file" }}
        </button>
        <button
          type="button"
          class="assistant-link"
          :aria-expanded="picking"
          data-testid="chat-pick-table"
          @click="picking = !picking"
        >
          Add a table
        </button>
        <button
          v-if="oneSource"
          type="button"
          class="assistant-link"
          :disabled="!canProfile"
          data-testid="chat-profile"
          @click="profile"
        >
          What's in this {{ oneSource.noun }}?
        </button>
        <slot name="links" />
      </div>
      <input
        ref="fileInput"
        type="file"
        class="ask-sources__file-input"
        :accept="accept"
        multiple
        data-testid="chat-file-input"
        @change="onPicked"
      />
      <AskTablePicker
        v-if="picking"
        :taken-ids="tables.map((t) => t.id)"
        :full="sourceCount >= ASK_MAX_SOURCES"
        :max-sources="ASK_MAX_SOURCES"
        @pick="askStore.addTable"
        @close="picking = false"
      />
    </template>
    <p
      v-if="dropped.length > 0"
      class="assistant-hint ask-sources__block"
      data-testid="assistant-context-dropped"
    >
      {{ droppedText(dropped) }}
    </p>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.ask-sources {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: var(--spacing-1);
  font-size: var(--font-size-xs);
}

.ask-sources__file-input {
  display: none;
}

.ask-sources__links {
  display: flex;
  flex-basis: 100%;
  flex-wrap: wrap;
  gap: var(--spacing-1) var(--spacing-3);
}

.ask-sources__block {
  flex-basis: 100%;
}
</style>
