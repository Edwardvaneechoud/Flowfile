<script setup lang="ts">
// The sources of a question: the catalog tables and files it reads, each removable, with "Add a
// file", "Add a table", and "What's in this table?" while one source is there. The tables picked
// and the files added live in the ask store, so the Ask tab and the chat show the same ones.
import { computed, ref } from "vue";
import type { ProfileBody } from "../../api/assistant.api";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import {
  ASK_MAX_SOURCES,
  ASK_SUFFIXES,
  askTablesWith,
  useAssistantAskStore,
  type AskTable,
} from "../../stores/assistant-ask-store";
import AskTablePicker from "./AskTablePicker.vue";
import ContextChip from "./ContextChip.vue";
import { droppedText } from "./contextCheck";

const props = withDefaults(
  defineProps<{
    // The page's own tables.
    tables: AskTable[];
    dropped?: string[];
    // Something runs already, so no profile starts.
    busy?: boolean;
    // In the chat the dock's chips above show the page's tables and what was dropped.
    inChat?: boolean;
  }>(),
  { dropped: () => [], busy: false, inChat: false },
);
const emit = defineEmits<{
  (e: "remove-table", key: string): void;
  (e: "profile", source: Pick<ProfileBody, "file" | "table_id">): void;
}>();

const askStore = useAssistantAskStore();
const settings = useAiSettingsStore();

const testid = (name: string): string => `${props.inChat ? "chat" : "ask"}-${name}`;

const fileInput = ref<HTMLInputElement | null>(null);
const picking = ref(false);

// The page's own tables, then the ones picked here.
const tables = computed(() => askTablesWith(props.tables, askStore.pickedTables));
const shownTables = computed(() =>
  props.inChat
    ? tables.value.filter((t) => !props.tables.some((p) => p.key === t.key))
    : tables.value,
);
const sourceCount = computed(() => tables.value.length + askStore.files.length);
const chipCount = computed(() => shownTables.value.length + askStore.files.length);

// The short name on the chip, the full path on hover; the full path where two chips share a name.
const shortName = (label: string): string => label.split(".").pop() || label;
const chipName = (table: AskTable): string =>
  tables.value.filter((t) => shortName(t.label) === shortName(table.label)).length > 1
    ? table.label
    : shortName(table.label);

const removeTable = (table: AskTable): void => {
  if (props.tables.some((t) => t.key === table.key)) emit("remove-table", table.key);
  else askStore.removeTable(table.key);
};

// "What's in this table?" profiles the one file or table there.
const oneSource = computed(() => {
  if (sourceCount.value !== 1) return null;
  const [table] = tables.value;
  if (table) return { file: null, table_id: table.id, noun: "table" };
  return { file: askStore.files[0].path, table_id: null, noun: "file" };
});
const canProfile = computed(
  () => settings.aiUsable && oneSource.value !== null && !props.busy && askStore.uploading === 0,
);

const profile = (): void => {
  const source = oneSource.value;
  if (!source || !canProfile.value) return;
  emit("profile", { file: source.file, table_id: source.table_id });
};

const accept = ASK_SUFFIXES.join(",");

const pickFile = (): void => fileInput.value?.click();

// In the chat a file that could not be added says so here, never later in the Ask tab.
const uploadErrors = ref<string[]>([]);

const onPicked = async (event: Event): Promise<void> => {
  const input = event.target as HTMLInputElement;
  const picked = Array.from(input.files ?? []);
  input.value = "";
  uploadErrors.value = [];
  for (const file of picked) {
    const before = askStore.error;
    const failed = await askStore.upload(file);
    if (!failed || !props.inChat) continue;
    uploadErrors.value = [...uploadErrors.value, failed];
    if (askStore.error === failed) askStore.error = before;
  }
};
</script>

<template>
  <div class="ask-sources" :class="{ 'is-chat': inChat }" :data-testid="testid('sources')">
    <span v-if="!inChat || chipCount > 0" class="ask-sources__title">Asking about</span>
    <ContextChip
      v-for="table in shownTables"
      :key="table.key"
      :label="chipName(table)"
      :title="table.label"
      icon="fa-table"
      :data-testid="testid('source')"
      @remove="removeTable(table)"
    />
    <ContextChip
      v-for="file in askStore.files"
      :key="file.path"
      :label="file.name"
      :title="file.path"
      icon="fa-file-lines"
      :data-testid="testid('source')"
      @remove="askStore.removeFile(file.path)"
    />
    <span v-if="askStore.uploading > 0" class="assistant-hint">Uploading…</span>
    <p
      v-for="(line, index) in uploadErrors"
      :key="index"
      class="assistant-error ask-sources__block"
      :data-testid="testid('source-error')"
    >
      {{ line }}
    </p>
    <div class="ask-sources__links">
      <button
        type="button"
        class="assistant-link"
        :data-testid="testid('pick-file')"
        @click="pickFile"
      >
        {{ sourceCount === 0 ? "Choose a file" : "Add a file" }}
      </button>
      <button
        type="button"
        class="assistant-link"
        :aria-expanded="picking"
        :data-testid="testid('pick-table')"
        @click="picking = !picking"
      >
        Add a table
      </button>
      <button
        v-if="oneSource"
        type="button"
        class="assistant-link"
        :disabled="!canProfile"
        :data-testid="testid('profile')"
        @click="profile"
      >
        What's in this {{ oneSource.noun }}?
      </button>
    </div>
    <input
      ref="fileInput"
      type="file"
      class="ask-sources__file-input"
      :accept="accept"
      multiple
      :data-testid="testid('file-input')"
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
    <p v-if="!inChat && sourceCount === 0 && !picking" class="assistant-hint ask-sources__block">
      Drop a CSV, Excel or Parquet file here, or add a table.
    </p>
    <p v-if="dropped.length > 0" class="assistant-hint ask-sources__block">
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
  padding: var(--spacing-2) var(--spacing-3);
  border-bottom: 1px solid var(--color-border-light);
  font-size: var(--font-size-xs);
}

.ask-sources.is-chat {
  padding: 0;
  border-bottom: none;
}

.ask-sources__title {
  color: var(--color-text-secondary);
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
