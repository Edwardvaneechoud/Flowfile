<template>
  <nav class="app-rail__nav" :class="{ 'is-collapsed': folded }">
    <div
      v-for="section in sections"
      :key="section.key"
      class="app-rail__group"
      :class="{ 'is-section': standsForRows(section) }"
      role="group"
      :aria-label="section.labelKey ? t(section.labelKey) : undefined"
      :data-testid="`rail-group-${section.key}`"
    >
      <div v-if="section.labelKey && !folded" class="app-rail__heading" aria-hidden="true">
        {{ t(section.labelKey) }}
      </div>
      <el-dropdown
        v-if="standsForRows(section)"
        trigger="hover"
        placement="right-start"
        :show-timeout="100"
        popper-class="app-rail-flyout"
        @command="open"
      >
        <router-link
          :to="section.items[0].to"
          class="app-rail__item"
          :class="{ 'is-active': section.key === activeSection }"
          :aria-label="label(section)"
          :data-testid="`rail-section-${section.key}`"
        >
          <span class="app-rail__icon">
            <i :class="section.icon" aria-hidden="true"></i>
            <span
              v-if="statusDotOf(section)"
              class="nav-status-dot"
              :class="`is-${statusDotOf(section)}`"
            ></span>
          </span>
        </router-link>
        <template #dropdown>
          <el-dropdown-menu>
            <li class="app-rail-flyout__heading" role="presentation">{{ label(section) }}</li>
            <el-dropdown-item v-for="item in section.items" :key="item.key" :command="item.key">
              <span
                class="app-rail-flyout__row"
                :class="{ 'is-current': item.key === activeKey }"
                :data-testid="`rail-${item.key}`"
              >
                <i :class="item.icon" aria-hidden="true"></i>
                <span>{{ t(item.labelKey) }}</span>
              </span>
            </el-dropdown-item>
          </el-dropdown-menu>
        </template>
      </el-dropdown>
      <template v-else>
        <el-tooltip
          v-for="item in section.items"
          :key="item.key"
          :content="t(item.labelKey)"
          placement="right"
          :show-after="150"
          :disabled="!folded"
        >
          <router-link
            :to="item.to"
            class="app-rail__item"
            :class="{ 'is-active': item.key === activeKey }"
            :aria-current="item.key === activeKey ? 'page' : undefined"
            :aria-label="t(item.labelKey)"
            :data-testid="`rail-${item.key}`"
          >
            <span class="app-rail__icon">
              <i :class="item.icon" aria-hidden="true"></i>
              <span
                v-if="item.statusDot"
                class="nav-status-dot"
                :class="`is-${item.statusDot}`"
              ></span>
            </span>
            <span class="app-rail__label">{{ t(item.labelKey) }}</span>
          </router-link>
        </el-tooltip>
      </template>
    </div>
  </nav>
</template>

<script setup lang="ts">
import { computed } from "vue";
import { useI18n } from "vue-i18n";
import { useRouter } from "vue-router";
import type { NavItem, NavSection } from "../NavigationRoutes";
import { sectionOfRow, type NavDestination } from "../sidebarNav";

/** A row as drawn: where it leads, and the status dot on its icon (project sync state). */
export interface RailRow extends NavItem {
  to: NavDestination;
  statusDot?: string;
}

export interface RailSection extends Omit<NavSection, "items"> {
  items: RailRow[];
}

const props = defineProps<{
  sections: RailSection[];
  activeKey: string | null;
  folded: boolean;
}>();

const { t } = useI18n();
const router = useRouter();

const label = (section: RailSection) => (section.labelKey ? t(section.labelKey) : "");

/** Folded to icons, a headed section is one icon whose menu lists its rows. */
const standsForRows = (section: RailSection) => props.folded && Boolean(section.icon);
const activeSection = computed(() => sectionOfRow(props.sections, props.activeKey));
const statusDotOf = (section: RailSection) => section.items.find((i) => i.statusDot)?.statusDot;

const open = (key: string) => {
  const row = props.sections.flatMap((s) => s.items).find((i) => i.key === key);
  if (row) void router.push(row.to);
};
</script>

<style scoped>
.app-rail__nav {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  padding: var(--spacing-2) 6px var(--spacing-3);
}

.app-rail__group + .app-rail__group {
  margin-top: var(--spacing-3);
}

.app-rail__heading {
  padding: var(--spacing-1) var(--spacing-2);
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  letter-spacing: 0.04em;
  text-transform: uppercase;
  white-space: nowrap;
  user-select: none;
}

.app-rail__item {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  height: 30px;
  padding: 0 var(--spacing-2);
  border-radius: var(--border-radius-md);
  color: var(--color-text-secondary);
  font-size: var(--font-size-md);
  text-decoration: none;
  transition:
    background-color var(--transition-base) var(--transition-timing),
    color var(--transition-base);
}

.app-rail__item + .app-rail__item {
  margin-top: 1px;
}

.app-rail__icon {
  position: relative;
  display: inline-flex;
  flex-shrink: 0;
  justify-content: center;
  width: 18px;
  color: var(--color-text-tertiary);
  font-size: 13px;
}

.app-rail__label {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.app-rail__item:hover {
  background: var(--color-background-tertiary);
  color: var(--color-text-primary);
}

.app-rail__item.is-active {
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
  font-weight: var(--font-weight-medium);
}

.app-rail__item:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: -2px;
}

.app-rail__item:hover .app-rail__icon,
.app-rail__item.is-active .app-rail__icon {
  color: inherit;
}

.nav-status-dot {
  position: absolute;
  top: -2px;
  right: -2px;
  width: 7px;
  height: 7px;
  border-radius: 50%;
  box-shadow: 0 0 0 1.5px var(--color-background-primary);
}

.nav-status-dot.is-clean {
  background: var(--color-success, #16a34a);
}

.nav-status-dot.is-unsaved {
  background: var(--color-warning, #d97706);
}

.nav-status-dot.is-external {
  background: var(--color-danger, #ef4444);
}

.is-collapsed .app-rail__label {
  display: none;
}

.is-collapsed .app-rail__group + .app-rail__group {
  margin-top: 1px;
}

.is-collapsed .app-rail__group:not(.is-section) + .is-section {
  margin-top: var(--spacing-2);
  padding-top: var(--spacing-2);
  border-top: 1px solid var(--color-border-primary);
}

.app-rail__group .el-dropdown {
  display: block;
}

.is-collapsed .app-rail__item {
  justify-content: center;
  height: 32px;
  padding: 0;
}

.is-collapsed .app-rail__icon {
  font-size: 14px;
}
</style>

<!-- Global: a section's menu is teleported to <body>, out of reach of scoped styles. -->
<style>
.app-rail-flyout .el-dropdown-menu {
  min-width: 11rem;
  padding: var(--spacing-1);
}

.app-rail-flyout__heading {
  padding: var(--spacing-1) var(--spacing-2);
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  letter-spacing: 0.04em;
  list-style: none;
  text-transform: uppercase;
  user-select: none;
}

.app-rail-flyout .el-dropdown-menu .el-dropdown-menu__item,
.app-rail-flyout .el-dropdown-menu .el-dropdown-menu__item:not(.is-disabled):focus,
.app-rail-flyout .el-dropdown-menu .el-dropdown-menu__item:not(.is-disabled):hover {
  padding: 0;
  background: transparent;
  color: var(--color-text-secondary);
  font-size: var(--font-size-md);
  line-height: normal;
}

.app-rail-flyout .el-dropdown-menu__item + .el-dropdown-menu__item {
  margin-top: 1px;
}

.app-rail-flyout__row {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  width: 100%;
  height: 30px;
  padding: 0 var(--spacing-2);
  border-radius: var(--border-radius-md);
}

.app-rail-flyout__row i {
  width: 18px;
  color: var(--color-text-tertiary);
  font-size: 13px;
  text-align: center;
}

.app-rail-flyout .el-dropdown-menu__item:focus .app-rail-flyout__row,
.app-rail-flyout .el-dropdown-menu__item:hover .app-rail-flyout__row {
  background: var(--color-background-tertiary);
  color: var(--color-text-primary);
}

.app-rail-flyout__row.is-current,
.app-rail-flyout .el-dropdown-menu__item:focus .app-rail-flyout__row.is-current,
.app-rail-flyout .el-dropdown-menu__item:hover .app-rail-flyout__row.is-current {
  background: var(--color-accent-subtle);
  color: var(--color-accent-dark);
  font-weight: var(--font-weight-medium);
}

.app-rail-flyout__row:hover i,
.app-rail-flyout__row.is-current i {
  color: inherit;
}
</style>
