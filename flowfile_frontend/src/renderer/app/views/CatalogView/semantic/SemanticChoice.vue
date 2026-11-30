<template>
  <el-select
    v-if="active"
    ref="selectRef"
    :model-value="modelValue"
    size="small"
    :placeholder="placeholder"
    clearable
    automatic-dropdown
    :fit-input-width="false"
    @update:model-value="pick"
    @visible-change="onVisible"
    @blur="onBlur"
  >
    <el-option
      v-for="o in options"
      :key="o.value"
      :label="o.label"
      :value="o.value"
      class="choice-option"
    >
      <span class="choice-label">{{ o.label }}</span>
      <span class="choice-hint">{{ o.hint }}</span>
    </el-option>
  </el-select>
  <button
    v-else
    ref="buttonRef"
    type="button"
    class="choice-display"
    :class="{ empty: !current }"
    :disabled="disabled"
    @click="activate"
  >
    <span class="choice-text">{{ current?.label ?? placeholder }}</span>
    <i class="fa-solid fa-chevron-down"></i>
  </button>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref } from "vue";

/** A select drawn as a plain button until clicked, since a grid holds hundreds of them. */
export interface ChoiceOption {
  value: string;
  label: string;
  hint: string;
}

const props = withDefaults(
  defineProps<{
    modelValue?: string;
    options: ChoiceOption[];
    disabled?: boolean;
    placeholder?: string;
  }>(),
  { modelValue: undefined, disabled: false, placeholder: "Not set" },
);
const emit = defineEmits<(e: "update:modelValue", value: string | undefined) => void>();

const active = ref(false);
const selectRef = ref<{ focus: () => void; $el?: HTMLElement } | null>(null);
const buttonRef = ref<HTMLButtonElement | null>(null);
const current = computed(() => props.options.find((o) => o.value === props.modelValue));

async function activate() {
  if (props.disabled) return;
  active.value = true;
  await nextTick();
  selectRef.value?.focus();
}

function pick(value: string | undefined) {
  emit("update:modelValue", value || undefined);
}

const open = ref(false);
let blurTimer: ReturnType<typeof setTimeout> | undefined;

function clearBlurTimer() {
  clearTimeout(blurTimer);
  blurTimer = undefined;
}

// Closing from the keyboard or a pick hands focus back to the button that replaces the select.
async function onVisible(shown: boolean) {
  open.value = shown;
  clearBlurTimer();
  if (shown) return;
  const hadFocus = !!selectRef.value?.$el?.contains(document.activeElement);
  active.value = false;
  if (!hadFocus) return;
  await nextTick();
  buttonRef.value?.focus();
}

/** Leaving a closed select reverts it to the button; an open one reverts when its dropdown closes. */
function onBlur() {
  clearBlurTimer();
  blurTimer = setTimeout(() => {
    blurTimer = undefined;
    if (!open.value) active.value = false;
  }, 150);
}

onBeforeUnmount(clearBlurTimer);
</script>

<style scoped>
.choice-display {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  width: 100%;
  height: 24px;
  padding: 0 var(--spacing-2) 0 11px;
  border: 1px solid var(--el-border-color, var(--color-border-primary));
  border-radius: var(--el-border-radius-base, 4px);
  background: var(--el-fill-color-blank, transparent);
  color: var(--el-text-color-regular, var(--color-text-primary));
  font: inherit;
  font-size: 12px;
  text-align: left;
  cursor: pointer;
}

.choice-display:hover:not(:disabled) {
  border-color: var(--el-border-color-hover, var(--color-border-secondary));
}

.choice-display:disabled {
  cursor: not-allowed;
  opacity: 0.6;
}

.choice-display.empty .choice-text {
  color: var(--el-text-color-placeholder, var(--color-text-muted));
}

.choice-text {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.choice-display i {
  font-size: 9px;
  color: var(--el-text-color-placeholder, var(--color-text-muted));
}

.choice-option {
  height: auto;
  line-height: 1.3;
  padding-top: var(--spacing-1);
  padding-bottom: var(--spacing-1);
}

.choice-label {
  display: block;
  font-size: var(--font-size-sm);
}

.choice-hint {
  display: block;
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  white-space: normal;
}
</style>
