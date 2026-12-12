<template>
  <div v-if="identity" class="hub-identity-wrap">
    <span class="hub-identity__sep" aria-hidden="true"></span>
    <span
      v-if="pill"
      class="hub-editing"
      :class="`hub-editing--${pill.kind}`"
      data-testid="hub-editing"
      :title="pill.title"
    >
      <i
        :class="pill.kind === 'branch' ? 'fa-solid fa-code-branch' : 'fa-solid fa-circle'"
        aria-hidden="true"
      ></i>
      <span class="hub-editing__label">{{ pill.label }}</span>
    </span>
    <button
      type="button"
      class="hub-identity"
      data-testid="hub-identity"
      :title="title"
      :aria-label="title"
      @click="openHub"
    >
      <span class="hub-identity__avatar" aria-hidden="true">{{ initial }}</span>
      <span v-if="identity.who" class="hub-identity__who">{{ identity.who }}</span>
      <span class="hub-identity__where">{{ identity.where }}</span>
    </button>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted } from "vue";
import { desktop } from "../../../../lib/desktop";
import { useHubConnectionStore } from "../../../stores/hub-connection-store";
import { editingPill, hubIdentity, hubIdentityInitial, hubIdentityTitle } from "./hubIdentity";

const hub = useHubConnectionStore();
const identity = computed(() => hubIdentity(hub.connection));
const title = computed(() => (identity.value ? hubIdentityTitle(identity.value) : ""));
const pill = computed(() => editingPill(hub.connection));
const initial = computed(() => (identity.value ? hubIdentityInitial(identity.value) : ""));

onMounted(() => void hub.load());

const openHub = () => {
  if (identity.value) void desktop.openExternal(identity.value.url);
};
</script>

<style scoped>
.hub-identity-wrap {
  display: flex;
  align-items: center;
  min-width: 0;
}

.hub-identity__sep {
  flex: none;
  width: 1px;
  height: 18px;
  margin: 0 var(--spacing-1-5);
  background: var(--color-border-primary);
}

.hub-editing {
  flex: none;
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  max-width: 180px;
  height: 22px;
  margin-right: var(--spacing-1-5);
  padding: 0 var(--spacing-2);
  border-radius: var(--border-radius-full);
  font-family: var(--font-family-base);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  cursor: default;
}

.hub-editing i {
  font-size: 10px;
}

.hub-editing--live i {
  font-size: 6px;
}

.hub-editing__label {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.hub-editing--branch {
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
}

.hub-editing--live {
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
}

.hub-identity {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-2);
  min-width: 0;
  max-width: 280px;
  height: 30px;
  padding: 0 var(--spacing-2) 0 var(--spacing-1);
  border: 0;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-primary);
  font-family: var(--font-family-base);
  font-size: var(--font-size-sm);
  cursor: pointer;
  transition: background-color var(--transition-fast);
}

.hub-identity:hover {
  background: var(--color-background-soft);
}

.hub-identity:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}

.hub-identity__avatar {
  flex: none;
  display: grid;
  place-items: center;
  width: 22px;
  height: 22px;
  border-radius: 50%;
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
}

.hub-identity__who {
  font-weight: var(--font-weight-medium);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.hub-identity__where {
  color: var(--color-text-tertiary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
</style>
