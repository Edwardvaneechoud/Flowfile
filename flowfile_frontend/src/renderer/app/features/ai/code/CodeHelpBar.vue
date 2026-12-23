<script setup lang="ts">
// Asks the AI to write, fix or explain the code of one editor. New code shows as a change; only
// "Use this code" puts it in the editor, as one step the editor's own undo takes back.
import { computed, nextTick, onBeforeUnmount, onMounted, ref, shallowRef, watch } from "vue";
import {
  AiDisabledError,
  codeHelp,
  type CodeHelpAction,
  type CodeHelpAnswer,
} from "../../../api/ai.api";
import { findScrollParent } from "../../../components/notebook/useCellDrag";
import { useAiSettingsStore } from "../../../stores/ai-settings-store";
import { isAbortError } from "../frame/aiError";
import AiResultFrame from "../frame/AiResultFrame.vue";
import CodeChangeView from "./CodeChangeView.vue";
import { BUSY_TEXT, checkLine, reasonText, textParts, type CodeHelpContext } from "./codeHelp";

const MAX_PROMPT = 2000;

const props = withDefaults(
  defineProps<{
    /** Read when a request goes, so it holds what the editor holds then. */
    context: () => CodeHelpContext | Promise<CodeHelpContext>;
    code: string;
    /** The error the code last ended with: offers Fix. */
    error?: string | null;
    /** The code is only the editor's starting text. */
    untouched?: boolean;
    language?: "python" | "sql";
    /** The host's own button asked for something: a new token makes the bar take it. */
    start?: { action: CodeHelpAction; token: number } | null;
    /** Hands over what `start` asks for, once. */
    takeStart?: () => CodeHelpAction | null;
    closable?: boolean;
    autofocus?: boolean;
  }>(),
  {
    error: null,
    untouched: false,
    language: "python",
    start: null,
    takeStart: undefined,
    closable: false,
    autofocus: false,
  },
);
const emit = defineEmits<{
  (e: "use", code: string): void;
  (e: "close"): void;
}>();

const aiSettings = useAiSettingsStore();
const visible = computed(() => aiSettings.aiUsable);

const prompt = ref("");
const barRef = ref<HTMLElement | null>(null);
const promptRef = ref<{ focus?: () => void } | null>(null);
const busy = ref<CodeHelpAction | null>(null);
const failed = shallowRef<object | string | null>(null);
const answer = shallowRef<CodeHelpAnswer | null>(null);
const askedOver = ref("");
let flight: AbortController | null = null;

const hasCode = computed(() => props.code.trim().length > 0 && !props.untouched);
const placeholder = computed(() =>
  hasCode.value ? "Say what to change in this code" : "Say what this code should do",
);
const check = computed(() => (answer.value?.code ? checkLine(answer.value) : null));
const saidParts = computed(() =>
  answer.value
    ? textParts(
        answer.value.code || !answer.value.reason
          ? (answer.value.explanation ?? "")
          : reasonText(answer.value),
      )
    : [],
);
const movedOn = computed(() => Boolean(answer.value?.code) && props.code !== askedOver.value);

/** Brings what came back into view inside its own scroller, the question staying in sight; the page never moves. */
const reveal = async (): Promise<void> => {
  await nextTick();
  const bar = barRef.value;
  const scroller = findScrollParent(bar);
  if (!bar || !scroller) return;
  const own = bar.getBoundingClientRect();
  const seen = scroller.getBoundingClientRect();
  const below = own.bottom - seen.bottom + 12;
  const room = own.top - seen.top - 12;
  if (below > 0 && room > 0) scroller.scrollTop += Math.min(below, room);
};

const stop = () => {
  flight?.abort();
  flight = null;
  busy.value = null;
};

const clear = () => {
  answer.value = null;
  failed.value = null;
};

const ask = async (action: CodeHelpAction): Promise<void> => {
  const text = prompt.value.trim();
  if (action === "write" && !text) return;
  stop();
  clear();
  const mine = new AbortController();
  flight = mine;
  busy.value = action;
  askedOver.value = props.code;
  const untouched = props.untouched;
  const pick = aiSettings.requestFor("node_code");
  try {
    const context = await props.context();
    if (flight !== mine) return;
    const got = await codeHelp(
      {
        ...context,
        // A new step's starting text is no code of the person's to keep.
        code: untouched && action === "write" ? "" : context.code,
        action,
        prompt: action === "write" ? text : "",
        error: action === "fix" ? (context.error ?? null) : null,
        provider: pick.provider,
        model: pick.model,
        sendValues: pick.send_values,
      },
      mine.signal,
    );
    if (flight !== mine) return;
    answer.value = got;
  } catch (error) {
    if (flight !== mine || isAbortError(error)) return;
    if (error instanceof AiDisabledError) aiSettings.aiDisabled = true;
    failed.value = error as object;
  } finally {
    if (flight === mine) {
      flight = null;
      busy.value = null;
      void reveal();
    }
  }
};

const use = () => {
  const code = answer.value?.code;
  if (!code) return;
  emit("use", code);
  prompt.value = "";
  clear();
  if (props.closable) emit("close");
};

const close = () => {
  stop();
  clear();
  emit("close");
};

const onEscape = () => {
  if (busy.value) stop();
  else if (answer.value || failed.value) clear();
  else if (props.closable) close();
};

const onEnter = (event: KeyboardEvent) => {
  // An Enter that ends a word in an input method is not a send.
  if (event.isComposing) return;
  event.preventDefault();
  void ask("write");
};

const onStart = () => {
  const action = props.start && visible.value ? props.takeStart?.() : null;
  if (action) void ask(action);
};

watch(() => props.start?.token, onStart);

onMounted(async () => {
  await aiSettings.ensureLoaded();
  if (props.autofocus) nextTick(() => promptRef.value?.focus?.());
  onStart();
});

onBeforeUnmount(stop);
</script>

<template>
  <div
    v-if="visible"
    ref="barRef"
    class="code-help"
    data-testid="code-help"
    @keydown.stop
    @keydown.esc="onEscape"
  >
    <div class="code-help__row">
      <span class="material-icons code-help__icon" aria-hidden="true">auto_awesome</span>
      <el-input
        ref="promptRef"
        v-model="prompt"
        type="textarea"
        :autosize="{ minRows: 1, maxRows: 5 }"
        :maxlength="MAX_PROMPT"
        :placeholder="placeholder"
        resize="none"
        class="code-help__input"
        aria-label="Ask the AI about this code"
        data-testid="code-help-input"
        @keydown.enter.exact="onEnter"
        @keydown.enter.meta="onEnter"
        @keydown.enter.ctrl="onEnter"
      />
      <button
        v-if="busy"
        type="button"
        class="code-help__btn"
        data-testid="code-help-stop"
        @click="stop"
      >
        Stop
      </button>
      <template v-else>
        <button
          type="button"
          class="code-help__btn is-main"
          data-testid="code-help-write"
          :disabled="!prompt.trim()"
          title="Enter"
          @click="ask('write')"
        >
          {{ hasCode ? "Change" : "Write" }}
        </button>
        <button
          v-if="hasCode && error"
          type="button"
          class="code-help__btn"
          data-testid="code-help-fix"
          @click="ask('fix')"
        >
          Fix error
        </button>
        <button
          v-if="hasCode"
          type="button"
          class="code-help__btn"
          data-testid="code-help-explain"
          @click="ask('explain')"
        >
          Explain
        </button>
      </template>
      <button
        v-if="closable"
        type="button"
        class="code-help__close"
        aria-label="Close"
        title="Close"
        @click="close"
      >
        <span class="material-icons" aria-hidden="true">close</span>
      </button>
    </div>

    <AiResultFrame
      v-if="busy || failed || answer"
      class="code-help__result"
      :state="busy ? 'waiting' : failed ? 'error' : 'done'"
      :waiting-text="busy ? BUSY_TEXT[busy] : ''"
      :error="failed"
      :record-id="answer?.recordId ?? null"
      :model="answer ? { provider: answer.provider, model: answer.model } : null"
      compact
      testid="code-help"
    >
      <template v-if="answer">
        <p class="code-help__said" data-testid="code-help-said">
          <template v-for="(part, i) in saidParts" :key="i">
            <code v-if="part.code">{{ part.text }}</code>
            <template v-else>{{ part.text }}</template>
          </template>
        </p>
        <template v-if="answer.code">
          <p
            v-if="check"
            class="code-help__check"
            :class="`is-${check.tone}`"
            data-testid="code-help-check"
          >
            <span class="material-icons" aria-hidden="true">{{
              check.tone === "ok" ? "check" : "error_outline"
            }}</span>
            <span>{{ check.text }}</span>
          </p>
          <p v-if="movedOn" class="code-help__check is-problem" data-testid="code-help-moved">
            <span class="material-icons" aria-hidden="true">info</span>
            <span>You changed the code after asking. Using this replaces those changes.</span>
          </p>
          <div class="code-help__actions">
            <button
              type="button"
              class="code-help__btn is-main"
              data-testid="code-help-use"
              @click="use"
            >
              Use this code
            </button>
            <button
              type="button"
              class="code-help__btn"
              data-testid="code-help-discard"
              @click="clear"
            >
              Discard
            </button>
          </div>
          <CodeChangeView
            :before="untouched ? '' : code"
            :after="answer.code"
            :language="language"
          />
        </template>
        <button
          v-else
          type="button"
          class="code-help__btn code-help__clear"
          data-testid="code-help-clear"
          @click="clear"
        >
          Close
        </button>
      </template>
    </AiResultFrame>
  </div>
</template>

<style scoped>
.code-help {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  padding: 6px 8px;
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
}
.code-help__row {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-start;
  gap: 6px;
}
.code-help__icon {
  margin-top: 5px;
  font-size: 16px;
  color: var(--color-accent);
}
.code-help__input {
  flex: 1 1 180px;
  min-width: 0;
}
.code-help__input :deep(.el-textarea__inner) {
  padding: 3px 8px;
  font-size: var(--font-size-sm);
  line-height: 20px;
}
.code-help__btn {
  display: inline-flex;
  align-items: center;
  height: 26px;
  padding: 0 10px;
  border: 1px solid var(--color-border-secondary);
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  font-family: inherit;
  font-size: var(--font-size-sm);
  white-space: nowrap;
  cursor: pointer;
  transition:
    background-color var(--transition-fast),
    border-color var(--transition-fast),
    color var(--transition-fast);
}
.code-help__btn:hover:not(:disabled) {
  background: var(--color-background-tertiary);
  color: var(--color-text-primary);
}
.code-help__btn.is-main {
  border-color: var(--color-accent);
  background: var(--color-accent-subtle);
  color: var(--color-accent);
}
.code-help__btn.is-main:hover:not(:disabled) {
  background: var(--color-accent);
  color: var(--color-text-inverse);
}
.code-help__btn:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}
.code-help__close {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 24px;
  height: 26px;
  padding: 0;
  border: none;
  background: transparent;
  color: var(--color-text-tertiary);
  cursor: pointer;
}
.code-help__close:hover {
  color: var(--color-text-primary);
}
.code-help__close .material-icons {
  font-size: 16px;
}
.code-help__result {
  gap: 6px;
}
.code-help__said {
  margin: 0;
  line-height: 1.5;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}
.code-help__said code {
  padding: 1px 4px;
  border-radius: var(--border-radius-sm);
  background: var(--color-background-tertiary);
  font-family: var(--font-family-mono);
  font-size: 0.92em;
}
.code-help__check {
  display: flex;
  align-items: flex-start;
  gap: 4px;
  margin: 0;
  color: var(--color-text-secondary);
  line-height: 18px;
  overflow-wrap: anywhere;
}
.code-help__check .material-icons {
  flex-shrink: 0;
  font-size: 15px;
  line-height: 18px;
}
.code-help__check.is-ok .material-icons {
  color: var(--color-success);
}
.code-help__check.is-problem {
  color: var(--color-danger);
}
.code-help__clear {
  align-self: flex-start;
}
.code-help__actions {
  display: flex;
  gap: 6px;
}
</style>
