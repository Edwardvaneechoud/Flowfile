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
import { isComposingKey } from "../../search/globalSearchHotkey";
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
const promptRef = ref<{
  focus?: () => void;
  resizeTextarea?: () => void;
  textarea?: HTMLTextAreaElement;
} | null>(null);
const busy = ref<CodeHelpAction | null>(null);
const failed = shallowRef<object | string | null>(null);
const answer = shallowRef<CodeHelpAnswer | null>(null);
const askedOver = ref("");
const askedPrompt = ref("");
let flight: AbortController | null = null;

const hasCode = computed(() => props.code.trim().length > 0 && !props.untouched);
const placeholder = computed(() =>
  hasCode.value ? "Ask AI to change this code" : "Ask AI to write this code",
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
/** The answer on screen is the model's own words, not one of the app's sentences. */
const saidBy = computed(() => {
  const got = answer.value;
  if (!got) return "";
  if (got.code) return "AI suggestion";
  if (!got.explanation || got.reason === "timeout" || got.reason === "provider_error") return "";
  return got.reason ? "AI answer" : "AI explanation";
});
const movedOn = computed(() => Boolean(answer.value?.code) && props.code !== askedOver.value);

/** One filled button at a time: using the code, or asking again once the question changed. */
const asksAnew = computed(() => prompt.value !== askedPrompt.value && prompt.value.trim() !== "");
const useIsMain = computed(
  () => !asksAnew.value && !movedOn.value && check.value?.tone !== "problem",
);

/** The nearest ancestor with something to scroll: a drawer's tab pane may scroll by style and never overflow. */
const overflowing = (el: HTMLElement | null): HTMLElement | null => {
  const scroller = findScrollParent(el);
  if (!scroller || scroller.scrollHeight > scroller.clientHeight) return scroller;
  return overflowing(scroller.parentElement);
};

/** Brings what came back into view inside its own scroller, the question staying in sight; the page never moves. */
const reveal = async (): Promise<void> => {
  await nextTick();
  const bar = barRef.value;
  const scroller = overflowing(bar);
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
  askedPrompt.value = prompt.value;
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
  if (isComposingKey(event)) return;
  event.preventDefault();
  void ask("write");
};

const onStart = () => {
  const action = props.start && visible.value ? props.takeStart?.() : null;
  if (action) void ask(action);
};

watch(() => props.start?.token, onStart);

// The pressed button makes way for another: the bar keeps the focus, so Esc and Tab go on working.
watch([busy, answer, failed], () => {
  const bar = barRef.value;
  if (!bar?.contains(document.activeElement)) return;
  void nextTick(() => {
    if (bar.isConnected && !bar.contains(document.activeElement)) {
      bar.focus({ preventScroll: true });
    }
  });
});

// The input measures its height on typing only; its width also changes with the panel and the buttons.
let widthObserver: ResizeObserver | null = null;
watch(promptRef, (input) => {
  widthObserver?.disconnect();
  widthObserver = null;
  if (!input?.textarea || typeof ResizeObserver === "undefined") return;
  let width = 0;
  widthObserver = new ResizeObserver(([entry]) => {
    if (entry.contentRect.width === width) return;
    width = entry.contentRect.width;
    input.resizeTextarea?.();
  });
  widthObserver.observe(input.textarea);
});

onMounted(async () => {
  await aiSettings.ensureLoaded();
  if (props.autofocus) {
    nextTick(() => promptRef.value?.focus?.());
    void reveal();
  }
  onStart();
});

onBeforeUnmount(() => {
  stop();
  widthObserver?.disconnect();
});
</script>

<template>
  <div
    v-if="visible"
    ref="barRef"
    class="code-help"
    role="group"
    tabindex="-1"
    aria-label="AI help"
    data-testid="code-help"
    @keydown.stop
    @keydown.esc="onEscape"
  >
    <div
      class="code-help__surface"
      :class="{ 'is-busy': busy, 'has-text': prompt, 'has-fix': hasCode && error }"
    >
      <div class="code-help__row">
        <span class="code-help__mark" data-testid="code-help-mark">
          <span class="material-icons" aria-hidden="true">auto_awesome</span>
          <span class="code-help__hidden">AI</span>
        </span>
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
          class="code-help__btn is-tint"
          data-testid="code-help-stop"
          @click="stop"
        >
          <span class="material-icons" aria-hidden="true">stop</span>
          Stop
        </button>
        <template v-else>
          <button
            v-if="hasCode && error"
            type="button"
            class="code-help__btn is-small"
            :class="answer?.code ? 'is-soft' : 'is-tint'"
            data-testid="code-help-fix"
            @click="ask('fix')"
          >
            Fix error
          </button>
          <button
            v-if="hasCode"
            type="button"
            class="code-help__btn is-small is-soft"
            data-testid="code-help-explain"
            @click="ask('explain')"
          >
            Explain
          </button>
          <button
            type="button"
            class="code-help__btn is-icon code-help__send"
            :class="answer?.code && !asksAnew ? 'is-tint' : 'is-main'"
            data-testid="code-help-write"
            :disabled="!prompt.trim()"
            :aria-label="hasCode ? 'Change' : 'Write'"
            :title="`${hasCode ? 'Change' : 'Write'} (Enter)`"
            @click="ask('write')"
          >
            <span class="material-icons" aria-hidden="true">arrow_upward</span>
          </button>
        </template>
        <button
          v-if="closable"
          type="button"
          class="code-help__btn is-icon"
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
          <p class="code-help__line">
            <span
              v-if="saidBy"
              class="code-help__by"
              :data-testid="answer.code ? 'code-help-suggested' : 'code-help-explained'"
              >{{ saidBy }}{{ " " }}</span
            ><span class="code-help__said" data-testid="code-help-said"
              ><template v-for="(part, i) in saidParts" :key="i"
                ><code v-if="part.code">{{ part.text }}</code
                ><template v-else>{{ part.text }}</template></template
              ></span
            >
          </p>
          <template v-if="answer.code">
            <p
              v-if="check"
              class="code-help__line code-help__check"
              :class="`is-${check.tone}`"
              data-testid="code-help-check"
            >
              <span class="material-icons" aria-hidden="true">{{
                check.tone === "ok" ? "check" : "error_outline"
              }}</span>
              <span
                ><template v-for="(part, i) in textParts(check.text)" :key="i"
                  ><code v-if="part.code">{{ part.text }}</code
                  ><template v-else>{{ part.text }}</template></template
                ></span
              >
            </p>
            <p
              v-if="movedOn"
              class="code-help__line code-help__check is-problem"
              data-testid="code-help-moved"
            >
              <span class="material-icons" aria-hidden="true">info</span>
              <span>You changed the code after asking. Using this replaces those changes.</span>
            </p>
            <CodeChangeView
              :before="untouched ? '' : code"
              :after="answer.code"
              :language="language"
            />
          </template>
        </template>
        <template v-if="answer" #actions>
          <div class="code-help__actions">
            <template v-if="answer.code">
              <button
                type="button"
                class="code-help__btn"
                data-testid="code-help-discard"
                @click="clear"
              >
                Discard
              </button>
              <button
                type="button"
                class="code-help__btn"
                :class="useIsMain ? 'is-main' : 'is-tint'"
                data-testid="code-help-use"
                @click="use"
              >
                Use this code
              </button>
            </template>
            <button
              v-else
              type="button"
              class="code-help__btn"
              data-testid="code-help-clear"
              @click="clear"
            >
              Close
            </button>
          </div>
        </template>
      </AiResultFrame>
    </div>
  </div>
</template>

<style scoped>
.code-help {
  --rail: 34px;
  --quiet: color-mix(in srgb, var(--color-text-secondary) 60%, var(--color-text-tertiary));
  --hair: color-mix(in srgb, var(--color-ai) 14%, transparent);
  --surface: color-mix(in srgb, var(--color-ai) 3%, var(--color-background-primary));
  --lift: 0 1px 2px rgba(118, 75, 162, 0.05), 0 6px 14px -8px rgba(118, 75, 162, 0.26);
  container: code-help / inline-size;
  color: var(--color-text-primary);
  font-size: var(--font-size-md);
  font-weight: 400;
  line-height: 20px;
}
.code-help:focus {
  outline: none;
}
[data-theme="dark"] .code-help {
  --hair: color-mix(in srgb, var(--color-ai) 26%, transparent);
  --surface: color-mix(in srgb, var(--color-ai) 11%, var(--color-background-primary));
  --lift: 0 6px 14px -8px rgba(0, 0, 0, 0.5);
}
.code-help__surface {
  position: relative;
  border: 1px solid var(--color-ai-border);
  border-radius: var(--border-radius-xl);
  background: var(--surface);
  box-shadow: var(--lift);
  transition:
    border-color var(--transition-base) var(--transition-timing),
    box-shadow var(--transition-base) var(--transition-timing);
}
.code-help__surface:hover {
  border-color: color-mix(in srgb, var(--color-ai) 52%, transparent);
}
/* Drawn over the bar's own edge: the drawer's tab pane clips anything outside it. */
.code-help:focus-visible .code-help__surface::after,
.code-help__surface:has(.code-help__row textarea:focus-visible)::after {
  content: "";
  position: absolute;
  inset: -1px;
  border: 1.5px solid var(--color-ai);
  border-radius: inherit;
  pointer-events: none;
}
/* See-through while busy, so the moving light shows under it. */
.code-help__surface.is-busy:has(.code-help__row textarea:focus-visible)::after {
  border-color: color-mix(in srgb, var(--color-ai) 45%, transparent);
}
.code-help__hidden {
  position: absolute;
  width: 1px;
  height: 1px;
  overflow: hidden;
  clip-path: inset(50%);
}

.code-help__row {
  display: flex;
  align-items: flex-end;
  gap: 4px;
  padding: 5px 5px 5px 0;
}
.code-help__mark {
  display: grid;
  flex: none;
  place-items: center;
  align-self: flex-start;
  width: var(--rail);
  height: 28px;
  margin-right: -4px;
  color: var(--color-ai-text);
}
.code-help__mark .material-icons {
  font-size: 16px;
}
.code-help__input {
  flex: 1 1 0;
  min-width: 0;
  margin-right: 4px;
  padding: 4px 0;
}
.code-help__input :deep(.el-textarea__inner),
.code-help__input :deep(.el-textarea__inner:hover),
.code-help__input :deep(.el-textarea__inner:focus) {
  padding: 0;
  border: 0;
  border-radius: 0;
  background: none;
  box-shadow: none;
  color: var(--color-text-primary);
  caret-color: var(--color-ai-text);
  font-size: var(--font-size-md);
  font-weight: 400;
  line-height: 20px;
}
.code-help__input :deep(.el-textarea__inner::placeholder) {
  color: var(--quiet);
  opacity: 1;
}
/* Autosize measures the placeholder too: an empty prompt is one line, however narrow. */
.code-help__input :deep(.el-textarea__inner:placeholder-shown) {
  height: 20px !important;
  min-height: 0 !important;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.code-help__btn {
  display: inline-flex;
  flex: none;
  align-items: center;
  justify-content: center;
  gap: 4px;
  height: 28px;
  padding: 0 11px;
  border: 0;
  border-radius: 7px;
  background: transparent;
  color: var(--color-text-secondary);
  font-family: inherit;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  line-height: 1;
  white-space: nowrap;
  cursor: pointer;
  transition:
    background-color var(--transition-base) var(--transition-timing),
    color var(--transition-base) var(--transition-timing),
    transform var(--transition-fast) var(--transition-timing);
}
.code-help__btn .material-icons {
  font-size: 16px;
}
.code-help__btn:hover {
  background: var(--color-ai-subtle);
  color: var(--color-text-primary);
}
.code-help__btn:active:not(:disabled) {
  transform: scale(0.96);
}
.code-help__btn:focus-visible {
  outline: 2px solid var(--color-ai-text);
  outline-offset: 1px;
}
.code-help__btn.is-small {
  height: 24px;
  margin-bottom: 2px;
  padding: 0 9px;
  border-radius: var(--border-radius-md);
}
.code-help__btn.is-icon {
  width: 28px;
  padding: 0;
}
.code-help__btn.is-soft {
  background: var(--color-ai-subtle);
  color: var(--color-ai-text);
}
.code-help__btn.is-soft:hover,
.code-help__btn.is-tint {
  background: var(--color-ai-subtle-hover);
  color: var(--color-ai-text);
}
.code-help__btn.is-tint:hover {
  background: color-mix(in srgb, var(--color-ai) 20%, transparent);
}
.code-help__btn.is-main {
  background: var(--color-ai);
  color: #ffffff;
}
.code-help__btn.is-main:hover {
  background: color-mix(in srgb, var(--color-ai) 86%, #000000);
}
.code-help__btn:disabled,
.code-help__btn:disabled:hover {
  background: var(--color-ai-subtle);
  color: color-mix(in srgb, var(--color-ai-text) 60%, transparent);
  cursor: default;
}

/* The answer opens in the same surface, on the same left column. */
.code-help__result {
  gap: 0;
  animation: code-help-open 200ms cubic-bezier(0.2, 0, 0, 1) both;
}
@keyframes code-help-open {
  from {
    opacity: 0;
    transform: translateY(-4px);
  }
}
.code-help__line {
  position: relative;
  margin: 0;
  padding: 3px 14px 0 var(--rail);
  overflow-wrap: anywhere;
}
.code-help__said {
  white-space: pre-wrap;
}
.code-help__by {
  margin-right: 4px;
  color: var(--color-ai-text);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
}
.code-help__line code {
  padding: 1.5px 5px;
  border-radius: 5px;
  background: var(--color-ai-subtle);
  color: inherit;
  font-family: var(--font-family-mono);
  font-size: 0.9em;
}
.code-help__check {
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  line-height: 18px;
}
.code-help__check > .material-icons {
  position: absolute;
  top: 4px;
  left: calc(var(--rail) / 2 - 8px);
  font-size: 16px;
  line-height: 18px;
}
.code-help__check.is-ok > .material-icons {
  color: var(--color-success-dark);
}
.code-help__check.is-problem {
  color: var(--color-danger-dark);
}
.code-help__check.is-problem code {
  background: color-mix(in srgb, var(--color-danger) 10%, transparent);
}
.code-help__result :deep(.ai-frame__waiting),
.code-help__result :deep(.ai-frame__error) {
  padding: 1px 14px 9px var(--rail);
}
.code-help__result :deep(.ai-frame__error) {
  color: var(--color-danger-dark);
}
.code-help__result :deep(.ai-not-set-up) {
  margin: 0 14px 10px var(--rail);
}

.code-help__result :deep(.ai-frame__footer) {
  gap: 0;
  justify-content: flex-start;
  margin: 0;
  padding: 5px 5px 5px calc(var(--rail) - 8px);
  border: 0;
}
.code-help__result :deep(.ai-frame__disclosure) {
  display: inline-flex;
  align-items: center;
  height: 28px;
  padding: 0 8px;
  border-radius: 7px;
  color: var(--quiet);
  font-size: var(--font-size-sm);
}
.code-help__result :deep(.ai-frame__disclosure:hover) {
  background: var(--color-ai-subtle);
  color: var(--color-text-primary);
}
.code-help__result :deep(.ai-frame__disclosure:focus-visible) {
  outline: 2px solid var(--color-ai-text);
}
.code-help__result :deep(.ai-frame__model) {
  margin: 0;
  padding: 0 8px 4px;
  font-size: var(--font-size-sm);
}
.code-help__result :deep(.verdict-thumbs) {
  display: contents;
}
.code-help__result :deep(.verdict-thumbs__label) {
  margin: 0 4px 0 8px;
  color: var(--quiet);
}
/* Once judged, the pressed thumb says it. */
.code-help__result :deep(.is-judged .verdict-thumbs__label:not(:has(.verdict-thumbs__note))) {
  position: absolute;
  width: 1px;
  height: 1px;
  overflow: hidden;
  clip-path: inset(50%);
}
.code-help__result :deep(.verdict-thumbs__label:has(.verdict-thumbs__note)) {
  order: 9;
  flex-basis: 100%;
  margin: 2px 8px 4px;
}
.code-help__result :deep(.verdict-thumbs button:focus-visible) {
  outline: 2px solid var(--color-ai-text);
  outline-offset: 1px;
}
.code-help__result :deep(.verdict-thumbs__buttons) {
  gap: 0;
}
.code-help__result :deep(.verdict-thumbs__thumb) {
  width: 28px;
  height: 28px;
  border-color: transparent;
  border-radius: 7px;
  color: var(--quiet);
}
.code-help__result :deep(.verdict-thumbs__thumb:hover) {
  background: var(--color-ai-subtle);
}
.code-help__result :deep(.verdict-thumbs__thumb.is-on) {
  color: var(--color-accent-dark);
}
.code-help__result :deep(.verdict-thumbs__why),
.code-help__result :deep(.verdict-thumbs__error) {
  order: 9;
  margin: 4px 8px 4px;
}
.code-help__result :deep(.verdict-thumbs__error) {
  color: var(--color-danger-dark);
}
.code-help__actions {
  display: flex;
  gap: 4px;
  margin-left: auto;
}

/* Busy: one light goes round the edge. */
@property --code-help-turn {
  syntax: "<angle>";
  inherits: false;
  initial-value: 0deg;
}
.code-help__surface.is-busy::before {
  content: "";
  position: absolute;
  inset: -1px;
  padding: 1.5px;
  border-radius: inherit;
  background: conic-gradient(
    from var(--code-help-turn),
    transparent 0 60%,
    var(--color-gradient-purple-start) 78%,
    var(--color-ai-text) 90%,
    transparent 100%
  );
  -webkit-mask:
    linear-gradient(#000000 0 0) content-box,
    linear-gradient(#000000 0 0);
  -webkit-mask-composite: xor;
  mask:
    linear-gradient(#000000 0 0) content-box exclude,
    linear-gradient(#000000 0 0);
  animation: code-help-turn 2.4s linear infinite;
  pointer-events: none;
}
.is-busy .code-help__mark {
  animation: code-help-breathe 1.6s ease-in-out infinite;
}
@keyframes code-help-turn {
  to {
    --code-help-turn: 360deg;
  }
}
@keyframes code-help-breathe {
  50% {
    opacity: 0.45;
  }
}

@container code-help (max-width: 479px) {
  .code-help__result :deep(.verdict-thumbs__label:not(:has(.verdict-thumbs__note))) {
    position: absolute;
    width: 1px;
    height: 1px;
    overflow: hidden;
    clip-path: inset(50%);
  }
}
@container code-help (max-width: 419px) {
  .has-fix:not(.has-text) .code-help__send {
    display: none;
  }
  .code-help__btn.is-small {
    padding: 0 7px;
  }
  /* The question takes the first line, its three buttons the next. */
  .has-text.has-fix:not(.is-busy) .code-help__row {
    flex-wrap: wrap;
    row-gap: 2px;
  }
  .has-text.has-fix:not(.is-busy) .code-help__input {
    flex-basis: calc(100% - var(--rail) - 8px);
  }
  .has-text.has-fix:not(.is-busy) .code-help__btn.is-small:first-of-type {
    margin-left: auto;
  }
  .code-help__result :deep(.ai-frame__disclosure i) {
    display: none;
  }
  .code-help__actions {
    gap: 0;
  }
  .code-help__actions .code-help__btn {
    padding: 0 8px;
  }
}
@media (prefers-reduced-motion: reduce) {
  .code-help *,
  .code-help *::before {
    animation: none !important;
    transition: none !important;
  }
  .code-help__surface.is-busy {
    border-color: var(--color-ai);
  }
  .code-help__surface.is-busy::before {
    display: none;
  }
}
</style>
