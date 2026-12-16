<template>
  <div
    ref="rootEl"
    class="tile"
    :class="{
      'tile-card': (isViz || isKpi || isTable) && !blankInView,
      'tile-blank': blankInView,
      'tile-text': isText,
      'tile-text-view': isText && mode === 'view',
      'tile-separator': isSeparator,
      'tile-separator-vertical': isSeparator && isVertical,
      'tile-separator-edit': isSeparator && mode === 'edit',
      'tile-filter': isFilter,
      'tile-filter-edit': isFilter && mode === 'edit',
      'tile-image': isImage,
      'tile-image-edit': isImage && mode === 'edit',
      'tile-image-unset': isImage && !tile.image,
    }"
    :style="tileStyle"
    @contextmenu="onTileContextMenu"
  >
    <div
      v-if="showHeader"
      class="tile-header"
      :class="{ 'tile-handle': mode === 'edit' && !titleEditing }"
    >
      <input
        v-if="titleEditing"
        ref="titleInputEl"
        v-model="titleDraft"
        class="tile-title-input"
        maxlength="120"
        :placeholder="vizName"
        @mousedown.stop
        @keydown.enter.prevent="commitTitle"
        @keydown.esc.prevent="titleEditing = false"
        @blur="commitTitle"
      />
      <span v-else class="tile-title-group">
        <span
          class="tile-title"
          :class="{ 'tile-title-hidden': titleHidden }"
          :title="mode === 'edit' ? 'Double-click to rename' : undefined"
          @dblclick="startTitleEdit"
          >{{ titleHidden ? "Title hidden" : headerTitle }}</span
        >
        <TileNoteInfo
          v-if="note"
          :note="note"
          :label="menuTitle"
          :model-written="tile.model_written"
        />
      </span>
      <div class="tile-header-actions">
        <span v-if="lastError" class="tile-error" :title="lastError"
          ><el-icon><Warning /></el-icon
        ></span>
        <el-icon v-if="mode === 'edit'" class="tile-drag-icon" title="Drag to move"
          ><Rank
        /></el-icon>
        <el-dropdown v-if="mode === 'edit'" trigger="click" @click.stop>
          <el-icon class="tile-menu" @click.stop><MoreFilled /></el-icon>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item v-if="isTable" @click="tableRef?.openSettings()">
                <el-icon><Grid /></el-icon> Edit table
              </el-dropdown-item>
              <el-dropdown-item v-else :disabled="tile.viz_id == null" @click="emit('edit-viz')">
                <el-icon><Edit /></el-icon> Edit chart
              </el-dropdown-item>
              <el-dropdown-item
                v-if="isViz && viz?.dashboard_id != null"
                data-testid="tile-keep-chart"
                title="List this chart in Charts and keep it when the dashboard goes"
                @click="emit('keep-chart')"
              >
                <el-icon><FolderAdd /></el-icon> Keep as a chart
              </el-dropdown-item>
              <el-dropdown-item
                v-if="isViz"
                :disabled="!tileChart"
                data-testid="tile-format"
                @click="openFormat"
              >
                <el-icon><Operation /></el-icon> Format
              </el-dropdown-item>
              <el-dropdown-item @click="renameFromMenu">
                <el-icon><EditPen /></el-icon> Rename
              </el-dropdown-item>
              <el-dropdown-item @click="toggleTitle">
                <el-icon><component :is="titleHidden ? View : Hide" /></el-icon>
                {{ titleHidden ? "Show title" : "Hide title" }}
              </el-dropdown-item>
              <el-dropdown-item data-testid="tile-note-edit" @click="openNoteDialog">
                <el-icon><InfoFilled /></el-icon> {{ noteMenuLabel(tile) }}
              </el-dropdown-item>
              <el-dropdown-item @click="emit('duplicate')">
                <el-icon><CopyDocument /></el-icon> Duplicate
              </el-dropdown-item>
              <TileMoveToTabItems :tabs="moveTargets ?? []" @select="emit('move-to-tab', $event)" />
              <el-dropdown-item divided @click="emit('remove')">
                <el-icon><Delete /></el-icon> Remove from dashboard
              </el-dropdown-item>
              <TileActionItems :actions="actions" divided @select="onAction" />
            </el-dropdown-menu>
          </template>
        </el-dropdown>
        <TileActionsMenu
          v-else-if="actions.length"
          class="tile-view-actions"
          :actions="actions"
          @select="onAction"
        />
      </div>
    </div>

    <!-- Without a header the viewer's menu and the note's ⓘ float over the tile's corner. -->
    <div v-if="floatingNote && note" class="tile-note-float">
      <TileNoteInfo :note="note" :label="menuTitle" :model-written="tile.model_written" />
    </div>
    <TileActionsMenu
      v-if="floatingActions"
      class="tile-view-actions tile-view-actions-float"
      :class="{ 'tile-float-beside-note': floatingNote }"
      :actions="actions"
      @select="onAction"
    />

    <div
      v-if="!isViz && !isTable && !isFilter && mode === 'edit' && !textEditing"
      class="tile-text-actions"
      @mousedown.stop
    >
      <el-dropdown trigger="click" @click.stop>
        <el-icon class="tile-menu"><MoreFilled /></el-icon>
        <template #dropdown>
          <el-dropdown-menu>
            <el-dropdown-item v-if="isText" @click="toggleTextEdit">
              <el-icon><EditPen /></el-icon> Edit text
            </el-dropdown-item>
            <el-dropdown-item v-if="isKpi" @click="kpiRef?.openSettings()">
              <el-icon><Odometer /></el-icon> Edit KPI
            </el-dropdown-item>
            <template v-if="isImage">
              <el-dropdown-item data-testid="image-replace" @click="imageRef?.chooseImage()">
                <el-icon><Picture /></el-icon> {{ tile.image ? "Replace image…" : "Choose image…" }}
              </el-dropdown-item>
              <template v-if="tile.image">
                <el-dropdown-item
                  v-for="option in imageFitOptions"
                  :key="option.value"
                  :data-testid="`image-fit-${option.value}`"
                  @click="setImageFit(option.value)"
                >
                  <el-icon
                    ><Check
                      :style="{ visibility: imageFit === option.value ? 'visible' : 'hidden' }"
                  /></el-icon>
                  {{ option.label }}
                </el-dropdown-item>
                <el-dropdown-item data-testid="image-alt" @click="editImageAlt">
                  <el-icon><ChatLineSquare /></el-icon> Alt text…
                </el-dropdown-item>
              </template>
            </template>
            <el-dropdown-item v-if="isSeparator || isKpi" @click="openStyleMenu">
              <el-icon><Brush /></el-icon> Style
            </el-dropdown-item>
            <el-dropdown-item v-if="isKpi" data-testid="tile-note-edit" @click="openNoteDialog">
              <el-icon><InfoFilled /></el-icon> {{ noteMenuLabel(tile) }}
            </el-dropdown-item>
            <el-dropdown-item
              v-if="isSeparator"
              @click="setOrientation(isVertical ? 'horizontal' : 'vertical')"
            >
              <el-icon><Switch /></el-icon> Make {{ isVertical ? "horizontal" : "vertical" }}
            </el-dropdown-item>
            <el-dropdown-item @click="emit('duplicate')">
              <el-icon><CopyDocument /></el-icon> Duplicate
            </el-dropdown-item>
            <TileMoveToTabItems :tabs="moveTargets ?? []" @select="emit('move-to-tab', $event)" />
            <el-dropdown-item divided @click="emit('remove')">
              <el-icon><Delete /></el-icon> Remove from dashboard
            </el-dropdown-item>
            <TileActionItems :actions="actions" divided @select="onAction" />
          </el-dropdown-menu>
        </template>
      </el-dropdown>
    </div>

    <div
      v-if="!blankInView"
      class="tile-body"
      :class="{
        'tile-handle': !isViz && !isTable && !isFilter && mode === 'edit' && !textEditing,
      }"
    >
      <div v-if="isSeparator" class="tile-separator-line" :style="separatorLineStyle" />
      <template v-else-if="isText">
        <textarea
          v-if="mode === 'edit' && textEditing"
          ref="textareaEl"
          v-model="textDraft"
          class="text-editor"
          placeholder="# Heading&#10;&#10;Markdown supported."
          @blur="commitText"
        />
        <div
          v-else-if="!renderedHtml"
          class="tile-text-empty"
          :title="mode === 'edit' ? 'Double-click to edit' : undefined"
          @dblclick="enterTextEdit"
        />
        <!-- eslint-disable vue/no-v-html -- renderedHtml is renderDashboardMarkdown's sanitised output -->
        <div
          v-else
          class="text-rendered"
          :class="{ 'tile-text-colored': !!tile.text_color }"
          :style="textStyle"
          :title="mode === 'edit' ? 'Double-click to edit' : undefined"
          @click="openTileLink"
          @dblclick="enterTextEdit"
          v-html="renderedHtml"
        />
        <!-- eslint-enable vue/no-v-html -->
      </template>
      <div v-else-if="isFilter" class="tile-filter-body">
        <div
          class="tile-filter-label"
          :class="{ 'tile-handle': mode === 'edit' }"
          :title="mode === 'edit' ? 'Drag to move' : undefined"
        >
          <el-icon v-if="mode === 'edit'" class="tile-drag-icon"><Rank /></el-icon>
          <span class="tile-filter-title">
            <span class="tile-filter-name">{{
              tileFilter ? tileFilter.label || tileFilter.field_name : "Filter removed"
            }}</span>
            <TileNoteInfo
              v-if="note && tileFilter"
              :note="note"
              :label="tileFilter.label || tileFilter.field_name"
              :model-written="tile.model_written"
            />
          </span>
          <span
            v-if="mode === 'edit' && tileFilter && targetsNoTile(tileFilter)"
            class="tile-filter-no-tiles"
            title="The tiles this filter applied to were removed, so it filters nothing — edit it to choose tiles"
            >no tiles</span
          >
          <span
            v-else-if="mode === 'edit' && tileFilter && noTileHints?.[tileFilter.id]"
            class="tile-filter-no-tiles"
            data-testid="filter-no-source-tile"
            :title="noTileHints[tileFilter.id]"
            >no tiles yet</span
          >
          <el-dropdown v-if="mode === 'edit'" trigger="click" @click.stop>
            <el-icon class="tile-menu" @click.stop><MoreFilled /></el-icon>
            <template #dropdown>
              <el-dropdown-menu>
                <template v-if="tileFilter">
                  <el-dropdown-item @click="emit('edit-filter', tileFilter.id)">
                    <el-icon><EditPen /></el-icon> Edit filter
                  </el-dropdown-item>
                  <el-dropdown-item data-testid="tile-note-edit" @click="openNoteDialog">
                    <el-icon><InfoFilled /></el-icon> {{ noteMenuLabel(tile) }}
                  </el-dropdown-item>
                  <el-dropdown-item @click="emit('move-filter-to-bar', tileFilter.id)">
                    <el-icon><Top /></el-icon> Move to filter bar
                  </el-dropdown-item>
                  <TileMoveToTabItems
                    :tabs="moveTargets ?? []"
                    @select="emit('move-to-tab', $event)"
                  />
                  <el-dropdown-item divided @click="emit('delete-filter', tileFilter.id)">
                    <el-icon><Delete /></el-icon> Delete filter
                  </el-dropdown-item>
                </template>
                <el-dropdown-item v-else @click="emit('remove')">
                  <el-icon><Delete /></el-icon> Remove from dashboard
                </el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>
        <DashboardFilterControl
          v-if="tileFilter"
          :filter="tileFilter"
          variant="tile"
          :get-column-stats="getColumnStats"
          :search-values="searchValues"
          :stats-refresh-nonce="dataRefreshNonce"
          @update:filter="emit('update:filter', $event)"
        />
        <div v-else class="tile-filter-missing">Its filter was deleted; remove this tile.</div>
      </div>
      <KpiTile
        v-else-if="isKpi"
        ref="kpiRef"
        :tile="tile"
        :mode="mode"
        :filters="filters"
        :tile-datasource="tileDatasource"
        :viz-refresh-nonce="refreshNonce"
        @update:tile="emit('update:tile', $event)"
      >
        <template v-if="note" #label-after>
          <TileNoteInfo :note="note" :label="menuTitle" :model-written="tile.model_written" />
        </template>
      </KpiTile>
      <TableTile
        v-else-if="isTable"
        ref="tableRef"
        :tile="tile"
        :mode="mode"
        :filters="filters"
        :tile-datasource="tileDatasource"
        :refresh-nonce="refreshNonce"
        @update:tile="emit('update:tile', $event)"
      />
      <ImageTile
        v-else-if="isImage"
        ref="imageRef"
        :tile="tile"
        :mode="mode"
        @update:tile="emit('update:tile', $event)"
      />
      <template v-else>
        <div
          class="tile-viz-body"
          :class="{ 'tile-viz-clickable': vizClickable }"
          :title="vizClickable ? 'Double-click to edit chart' : undefined"
          @dblclick="onVizDblclick"
        >
          <button
            v-if="vizClickable"
            class="tile-viz-edit-badge"
            :class="{
              'tile-viz-edit-badge-shifted': floatingActions && !floatingNote,
              'tile-viz-edit-badge-beside-note': floatingNote && !floatingActions,
              'tile-viz-edit-badge-shifted-note': floatingNote && floatingActions,
            }"
            type="button"
            title="Edit chart"
            @click.stop="emit('edit-viz')"
          >
            <el-icon><Edit /></el-icon>
          </button>
          <div v-if="loading" class="tile-state">
            <el-skeleton :rows="3" animated />
          </div>
          <div v-else-if="vizMissing" class="tile-state tile-missing">
            <el-icon><WarningFilled /></el-icon>
            <span>Visualization #{{ tile.viz_id }} no longer exists.</span>
          </div>
          <div v-else-if="!chart" class="tile-state">
            <el-empty description="No chart spec at this index" :image-size="48" />
          </div>
          <VueGraphicRenderer
            v-else
            ref="rendererRef"
            :key="rendererKey"
            :chart="chart as any"
            :computation="computation"
            :appearance="appearance"
            :category-colors="categoryColors"
          />
        </div>
      </template>
    </div>

    <TileExpandDialog
      v-if="expandMounted"
      v-model="expandOpen"
      :title="menuTitle"
      :note="note"
      :model-written="tile.model_written"
      :body-style="tileStyle"
    >
      <KpiTile
        v-if="isKpi"
        :tile="tile"
        mode="view"
        :filters="filters"
        :tile-datasource="tileDatasource"
        :viz-refresh-nonce="refreshNonce"
      />
      <TableTile
        v-else-if="isTable"
        :tile="tile"
        mode="view"
        :filters="filters"
        :tile-datasource="tileDatasource"
        :refresh-nonce="refreshNonce"
      />
      <VueGraphicRenderer
        v-else-if="chart"
        :chart="chart as any"
        :computation="computation"
        :appearance="appearance"
        :category-colors="categoryColors"
      />
    </TileExpandDialog>
    <TileRowsDialog
      v-if="rowsMounted"
      v-model="rowsOpen"
      :tile="tile"
      :title="menuTitle"
      :filters="filters"
      :tile-datasource="tileDatasource"
      :chart-filters="tileChart?.filters ?? []"
      :refresh-nonce="refreshNonce"
    />
    <TileNoteDialog
      v-if="noteMounted"
      v-model="noteOpen"
      :note="note"
      :model-written="tile.model_written"
      @save="onNoteSave"
    />
    <ChartFormatDialog
      v-if="formatMounted"
      v-model="formatOpen"
      :chart-format="tile.chart_format"
      :default-titles="defaultAxisTitles"
      @preview="formatDraft = $event"
      @save="onFormatSave"
    />

    <Teleport to="body">
      <div
        v-if="colorMenu.visible"
        ref="colorMenuEl"
        class="tile-color-menu"
        :style="{ left: `${colorMenu.x}px`, top: `${colorMenu.y}px` }"
      >
        <template v-if="isSeparator">
          <div class="tile-color-menu-title">Line</div>
          <div class="tile-color-swatches">
            <button
              v-for="preset in textPresets"
              :key="preset.value ?? 'line-none'"
              type="button"
              class="tile-color-swatch"
              :class="{
                'is-none': preset.value === null,
                'is-active': (tile.line_color ?? null) === preset.value,
              }"
              :style="preset.value ? { background: preset.value } : undefined"
              :title="preset.label"
              @click="setLineColor(preset.value)"
            >
              <el-icon v-if="preset.value === null"><Close /></el-icon>
            </button>
            <label class="tile-color-swatch tile-color-custom" title="Custom color">
              <input
                type="color"
                :value="tile.line_color || '#000000'"
                @change="setLineColor(($event.target as HTMLInputElement).value)"
              />
            </label>
          </div>
          <div class="tile-color-menu-title">Thickness</div>
          <div class="tile-color-swatches">
            <button
              v-for="t in thicknessOptions"
              :key="t"
              type="button"
              class="tile-color-swatch tile-thickness"
              :class="{ 'is-active': separatorThickness === t }"
              :title="`${t}px`"
              @click="setThickness(t)"
            >
              {{ t }}
            </button>
          </div>
          <div class="tile-color-menu-title">Orientation</div>
          <div class="tile-color-swatches">
            <el-button
              size="small"
              :type="isVertical ? undefined : 'primary'"
              @click="setOrientation('horizontal')"
            >
              Horizontal
            </el-button>
            <el-button
              size="small"
              :type="isVertical ? 'primary' : undefined"
              @click="setOrientation('vertical')"
            >
              Vertical
            </el-button>
          </div>
        </template>
        <template v-else>
          <div class="tile-color-menu-title">Background</div>
          <div class="tile-color-swatches">
            <button
              v-for="preset in bgPresets"
              :key="preset.value ?? 'bg-none'"
              type="button"
              class="tile-color-swatch"
              :class="{
                'is-none': preset.value === null,
                'is-active': (tile.bg_color ?? null) === preset.value,
              }"
              :style="preset.value ? { background: preset.value } : undefined"
              :title="preset.label"
              @click="setBg(preset.value)"
            >
              <el-icon v-if="preset.value === null"><Close /></el-icon>
            </button>
            <label class="tile-color-swatch tile-color-custom" title="Custom color">
              <input
                type="color"
                :value="tile.bg_color || '#ffffff'"
                @change="setBg(($event.target as HTMLInputElement).value)"
              />
            </label>
          </div>
          <div class="tile-color-menu-title">Text</div>
          <div class="tile-color-swatches">
            <button
              v-for="preset in textPresets"
              :key="preset.value ?? 'text-none'"
              type="button"
              class="tile-color-swatch"
              :class="{
                'is-none': preset.value === null,
                'is-active': (tile.text_color ?? null) === preset.value,
              }"
              :style="preset.value ? { background: preset.value } : undefined"
              :title="preset.label"
              @click="setTextColor(preset.value)"
            >
              <el-icon v-if="preset.value === null"><Close /></el-icon>
            </button>
            <label class="tile-color-swatch tile-color-custom" title="Custom color">
              <input
                type="color"
                :value="tile.text_color || '#000000'"
                @change="setTextColor(($event.target as HTMLInputElement).value)"
              />
            </label>
          </div>
        </template>
      </div>
    </Teleport>
  </div>
</template>

<script setup lang="ts">
// TODO(refactor): ~484 LOC. Plan to extract:
//   - Move :deep() markdown styles (~lines 399-484) to an external _markdown.css import
//   - TextTile.vue (~62-88) and VizTile.vue (~91-108) child components
//   - useDashboardTileViz composable: viz loading (~lines 155-234)
import { computed, nextTick, onBeforeUnmount, onMounted, ref, toRaw, toRef, watch } from "vue";
import { ElMessageBox } from "element-plus";
import {
  Brush,
  ChatLineSquare,
  Check,
  Close,
  CopyDocument,
  Delete,
  Edit,
  FolderAdd,
  EditPen,
  Grid,
  Hide,
  InfoFilled,
  MoreFilled,
  Odometer,
  Operation,
  Picture,
  Rank,
  Switch,
  Top,
  View,
  Warning,
  WarningFilled,
} from "@element-plus/icons-vue";
import { useDashboardVizCache } from "../../composables/useDashboardVizCache";
import { useDashboardColors } from "../../composables/useDashboardColors";
import {
  useDashboardComputation,
  filtersTargetingTile,
  splitChartFilters,
  tileSourceOf,
  type TileField,
} from "../../composables/useDashboardComputation";
import type {
  CatalogVisualization,
  ColumnStatsResponse,
  DashboardChartFormat,
  DashboardImageFit,
  DashboardFilter,
  DashboardTab,
  DashboardTile,
  SeparatorOrientation,
} from "../../types";
import type { IChart } from "@kanaries/graphic-walker/interfaces";
import ChartFormatDialog from "./ChartFormatDialog.vue";
import { applyTilePresentation } from "./chartPresentation";
import DashboardFilterControl from "./DashboardFilterControl.vue";
import { filterOfTile, targetsNoTile } from "./filterPlacement";
import type { ValueSearchResult } from "./filterValues";
import ImageTile from "./ImageTile.vue";
import { IMAGE_ALT_MAX_LENGTH, withImageAlt, withImageFit } from "./imageTile";
import KpiTile from "./KpiTile.vue";
import TableTile from "./TableTile.vue";
import { autoKpiLabel, isKpiComplete } from "./kpi";
import { mayEdit } from "./dashboardAccess";
import { tileActions, type TileAction } from "./tileActions";
import TileActionItems from "./TileActionItems.vue";
import TileActionsMenu from "./TileActionsMenu.vue";
import TileMoveToTabItems from "./TileMoveToTabItems.vue";
import TileExpandDialog from "./TileExpandDialog.vue";
import TileNoteDialog from "./TileNoteDialog.vue";
import TileNoteInfo from "./TileNoteInfo.vue";
import { noteMenuLabel, tileNote, withNote } from "./tileNote";
import { openTileLink } from "./tileLinks";
import { renderDashboardMarkdown } from "./tileMarkdown";
import TileRowsDialog from "./TileRowsDialog.vue";
import { downloadChartCsv, downloadChartImage } from "./tileDownloads";
import VueGraphicRenderer from "../../components/nodes/node-types/elements/exploreData/vueGraphicWalker/VueGraphicRenderer.vue";

const props = defineProps<{
  tile: DashboardTile;
  mode: "edit" | "view";
  appearance: "light" | "dark" | "media";
  filters: DashboardFilter[];
  /** Bumped by the parent after a viz edit so the renderer remounts and re-fetches. */
  vizRefreshNonce?: number;
  /** Bumped on every dashboard refresh; KPI and table tiles that read a table follow it. */
  dataRefreshNonce?: number;
  /** Resolver for the source key a tile reads (used to gate datasource-bound filters). */
  tileDatasource?: (tileId: string) => string | null;
  /** Column count of the hosting grid; a horizontal separator spans all of them. */
  gridCols?: number;
  /** A filter tile's value list; the same cached lookup the filter strip uses. */
  getColumnStats?: (
    tableId: number,
    column: string,
    limit?: number,
  ) => Promise<ColumnStatsResponse>;
  /** A filter tile's value search; the same cached search the filter strip uses. */
  searchValues?: (filter: DashboardFilter, text: string) => Promise<ValueSearchResult>;
  /** False when the viewer may not edit the dashboard, so the chart's edit shortcut is hidden. */
  canEditChart?: boolean;
  /** The editor's other tabs, offered as "Move to <tab>". */
  moveTargets?: DashboardTab[];
  /** Editor only: why a filter filters nothing because no tile reads its source, by filter id. */
  noTileHints?: Record<string, string>;
}>();

const emit = defineEmits<{
  (e: "remove"): void;
  (e: "duplicate"): void;
  (e: "edit-viz"): void;
  /** Make the tile's chart, which this dashboard owns, a chart of its own. */
  (e: "keep-chart"): void;
  (e: "update:tile", value: DashboardTile): void;
  /** A filter tile's control changed its filter (state only). */
  (e: "update:filter", value: DashboardFilter): void;
  (e: "edit-filter", filterId: string): void;
  (e: "move-filter-to-bar", filterId: string): void;
  (e: "delete-filter", filterId: string): void;
  (e: "move-to-tab", tabId: string): void;
}>();

const isText = computed(() => props.tile.type === "text");
const isSeparator = computed(() => props.tile.type === "separator");
const isKpi = computed(() => props.tile.type === "kpi");
const isViz = computed(() => props.tile.type === "viz");
const isTable = computed(() => props.tile.type === "table");
const isFilter = computed(() => props.tile.type === "filter");
const isImage = computed(() => props.tile.type === "image");
const tileFilter = computed(() => filterOfTile(props.tile, props.filters));
const rootEl = ref<HTMLElement | null>(null);
const kpiRef = ref<InstanceType<typeof KpiTile> | null>(null);
const tableRef = ref<InstanceType<typeof TableTile> | null>(null);
const imageRef = ref<InstanceType<typeof ImageTile> | null>(null);

// Both only ever grow, so their sum moves whenever either does.
const refreshNonce = computed(() => (props.vizRefreshNonce ?? 0) + (props.dataRefreshNonce ?? 0));
const tableSource = computed(() => (isTable.value ? tileSourceOf(props.tile) : null));

// A viewer sees the space a KPI or table still to be set up takes, not a note about it.
const blankInView = computed(
  () =>
    props.mode === "view" &&
    ((isKpi.value && (tileSourceOf(props.tile) == null || !isKpiComplete(props.tile.kpi))) ||
      (isTable.value && tableSource.value == null) ||
      (isFilter.value && tileFilter.value == null) ||
      (isImage.value && !props.tile.image)),
);

// ---- image branch ----
const imageFitOptions: { value: DashboardImageFit; label: string }[] = [
  { value: "contain", label: "Fit whole image" },
  { value: "cover", label: "Fill the tile" },
];
const imageFit = computed(() => props.tile.image?.fit ?? "contain");

const setImageFit = (fit: DashboardImageFit) => {
  const next = withImageFit(props.tile, fit);
  if (next) emit("update:tile", next);
};

const editImageAlt = async () => {
  try {
    const { value } = await ElMessageBox.prompt(
      "Describe the image for people who cannot see it. Leave it empty for a decorative image.",
      "Alt text",
      {
        inputValue: props.tile.image?.alt ?? "",
        inputPlaceholder: "e.g. Acme company logo",
        inputValidator: (v: string) =>
          (v ?? "").trim().length <= IMAGE_ALT_MAX_LENGTH ||
          `At most ${IMAGE_ALT_MAX_LENGTH} characters`,
        confirmButtonText: "Save",
        cancelButtonText: "Cancel",
      },
    );
    const next = withImageAlt(props.tile, value ?? "");
    if (next) emit("update:tile", next);
  } catch {
    // cancelled
  }
};

const downloadTableCsv = () => tableRef.value?.downloadCsv(headerTitle.value);

// ---- separator branch ----
const isVertical = computed(() => props.tile.orientation === "vertical");
const thicknessOptions = [1, 2, 3, 4, 6, 8];
const separatorThickness = computed(() => props.tile.thickness ?? 1);
const separatorLineStyle = computed(() => {
  const size = `${separatorThickness.value}px`;
  const background = props.tile.line_color || undefined;
  return isVertical.value
    ? { width: size, height: "100%", background }
    : { height: size, width: "100%", background };
});

const setLineColor = (value: string | null) => {
  const next = value ?? null;
  if (next !== (props.tile.line_color ?? null)) {
    emit("update:tile", { ...props.tile, line_color: next });
  }
};

const setThickness = (value: number) => {
  if (value !== separatorThickness.value) emit("update:tile", { ...props.tile, thickness: value });
};

// Flipping orientation also swaps the footprint: a full-width row becomes a one-column bar.
const setOrientation = (orientation: SeparatorOrientation) => {
  if (orientation === (props.tile.orientation ?? "horizontal")) return;
  const vertical = orientation === "vertical";
  const cols = props.gridCols ?? 48;
  const w = vertical ? 2 : cols;
  emit("update:tile", {
    ...props.tile,
    orientation,
    x: Math.max(0, Math.min(props.tile.x, cols - w)),
    w,
    h: vertical ? Math.max(props.tile.h, 4) : 1,
  });
};

const openStyleMenu = () => {
  const rect = rootEl.value?.getBoundingClientRect();
  if (!rect) return;
  colorMenu.value = {
    visible: true,
    x: Math.max(8, Math.min(rect.right - 240, window.innerWidth - 240)),
    y: Math.min(rect.bottom + 4, window.innerHeight - 200),
  };
};

// ---- viz branch (unchanged behaviour) ----
const vizCache = useDashboardVizCache();
const dashboardColors = useDashboardColors();
const categoryColors = computed(() => dashboardColors?.categoryColors.value);
const viz = ref<CatalogVisualization | null>(null);
const fields = ref<Record<string, any>[]>([]);
const loading = ref(true);
const vizMissing = ref(false);

// View-mode shortcut: double-click the viz body or click the hover badge to
// jump straight into the chart editor. Edit mode already exposes "Edit chart"
// in the tile dropdown, and dragging dominates there, so we don't compete.
const vizClickable = computed(
  () =>
    isViz.value &&
    props.mode === "view" &&
    props.tile.viz_id != null &&
    !vizMissing.value &&
    props.canEditChart !== false &&
    mayEdit(viz.value?.access),
);

const onVizDblclick = (e: MouseEvent) => {
  if (!vizClickable.value) return;
  e.stopPropagation();
  emit("edit-viz");
};

const tileRef = toRef(props, "tile");
const filtersRef = toRef(props, "filters");

// Cross-source filters only apply where a type-compatible column exists; unknown until loaded.
const tileFields = computed<TileField[] | null>(() =>
  loading.value
    ? null
    : fields.value.map((f) => ({ fid: String(f.fid), semanticType: f.semanticType })),
);

const { computation, lastError, query } = useDashboardComputation({
  tile: tileRef,
  filters: filtersRef,
  tileDatasource: (id) => props.tileDatasource?.(id) ?? null,
  tileFields: () => tileFields.value,
  chartFilters: () => tileChart.value?.filters ?? [],
  onMissing: () => {
    vizMissing.value = true;
  },
});

const vizName = computed(() => {
  if (isTable.value) {
    if (tableRef.value?.sourceName) return tableRef.value.sourceName;
    return tableSource.value ? "Loading…" : "Table";
  }
  if (viz.value?.name) return viz.value.name;
  if (loading.value) return "Loading…";
  if (props.tile.viz_id != null) return `Visualization #${props.tile.viz_id}`;
  return "Untitled";
});

// The chart as the tile draws it: its row filters go with the query, not into the tile.
const tileChart = computed(() => {
  const saved = viz.value?.spec?.[props.tile.chart_index];
  return saved ? splitChartFilters(saved) : null;
});

// ---- chart tile format: the dialog's draft shows on the tile until it closes ----
const formatOpen = ref(false);
const formatMounted = ref(false);
const formatDraft = ref<DashboardChartFormat | null | undefined>(undefined);

const chart = computed(() => {
  const drawn = tileChart.value?.chart;
  if (!drawn) return null;
  const overrides = formatDraft.value !== undefined ? formatDraft.value : props.tile.chart_format;
  return applyTilePresentation(drawn as IChart, overrides);
});

const axisTitle = (shelf: Record<string, any>[] | undefined): string | null => {
  const field = shelf?.[shelf.length - 1];
  if (!field) return null;
  const agg = field.analyticType === "measure" ? (field.aggName ?? "sum") : null;
  return agg && agg !== "expr" && tileChart.value?.chart.config?.defaultAggregated !== false
    ? `${agg}(${field.name})`
    : field.name;
};
const defaultAxisTitles = computed(() => ({
  x: axisTitle(tileChart.value?.chart.encodings?.columns),
  y: axisTitle(tileChart.value?.chart.encodings?.rows),
}));

const openFormat = () => {
  formatMounted.value = true;
  formatOpen.value = true;
};

watch(formatOpen, (open) => {
  if (!open) formatDraft.value = undefined;
});

const onFormatSave = (next: DashboardChartFormat | null) => {
  if (JSON.stringify(next) === JSON.stringify(props.tile.chart_format ?? null)) return;
  emit("update:tile", { ...props.tile, chart_format: next });
};

const filterKey = computed(() => {
  const targeted = filtersTargetingTile(
    props.filters,
    props.tile.id,
    (id) => props.tileDatasource?.(id) ?? null,
    tileFields.value,
  );
  return JSON.stringify(targeted.map((f) => [f.id, f.state]));
});
const rendererKey = computed(
  () => `${props.tile.id}:${props.tile.viz_id}:${props.vizRefreshNonce ?? 0}:${filterKey.value}`,
);

const reloadViz = async () => {
  if (!isViz.value) {
    loading.value = false;
    return;
  }
  loading.value = true;
  vizMissing.value = false;
  if (props.tile.viz_id == null) {
    viz.value = null;
    fields.value = [];
    loading.value = false;
    return;
  }
  try {
    const [vizResp, fieldsResp] = await Promise.all([
      vizCache.getViz(props.tile.viz_id),
      vizCache.getFields(props.tile.viz_id),
    ]);
    viz.value = vizResp;
    fields.value = fieldsResp.fields ?? [];
  } catch (err: any) {
    if (err?.response?.status === 404) {
      vizMissing.value = true;
    } else {
      console.error("Tile load failed:", err);
    }
  } finally {
    loading.value = false;
  }
};

onMounted(reloadViz);

watch(
  () => [props.tile.viz_id, props.tile.type, props.vizRefreshNonce],
  () => {
    reloadViz();
  },
);

// ---- text branch ----
const textEditing = ref(false);
const textDraft = ref(props.tile.text_md ?? "");
const textareaEl = ref<HTMLTextAreaElement | null>(null);

watch(
  () => props.tile.text_md,
  (v) => {
    if (!textEditing.value) textDraft.value = v ?? "";
  },
);

const renderedHtml = computed(() =>
  renderDashboardMarkdown(props.tile.text_md, props.tile.model_written),
);

const commitText = () => {
  const next = textDraft.value;
  if (next !== (props.tile.text_md ?? "")) {
    emit("update:tile", { ...props.tile, text_md: next, model_written: false });
  }
  textEditing.value = false;
};

const enterTextEdit = async () => {
  if (props.mode !== "edit" || !isText.value || textEditing.value) return;
  textEditing.value = true;
  await nextTick();
  textareaEl.value?.focus();
};

const toggleTextEdit = async () => {
  if (textEditing.value) {
    commitText();
  } else {
    await enterTextEdit();
  }
};

const headerTitle = computed(() => props.tile.title?.trim() || vizName.value);

// ---- viewer actions: expand, rows, downloads ----
const actions = computed(() => {
  const tile = props.tile;
  const configured = isViz.value
    ? tile.viz_id != null
    : isKpi.value
      ? tileSourceOf(tile) != null && isKpiComplete(tile.kpi)
      : tableSource.value != null;
  const missing = isViz.value
    ? vizMissing.value
    : isKpi.value
      ? !!kpiRef.value?.missing
      : !!tableRef.value?.missing;
  return tileActions({
    type: tile.type,
    configured,
    missing,
    hasChart: isViz.value && !loading.value && chart.value != null,
  });
});

// A viewer's menu sits in the header when there is one, else over the tile's corner.
const floatingActions = computed(
  () => props.mode === "view" && !showHeader.value && actions.value.length > 0,
);

// ---- the tile's note, behind an ⓘ beside its title ----
const note = computed(() => tileNote(props.tile));
// A chart or table with its title hidden keeps the ⓘ in its top right corner.
const floatingNote = computed(
  () => !!note.value && (isViz.value || isTable.value) && !showHeader.value && !blankInView.value,
);
const noteOpen = ref(false);
const noteMounted = ref(false);

const openNoteDialog = () => {
  noteMounted.value = true;
  noteOpen.value = true;
};

const onNoteSave = (draft: string) => {
  const next = withNote(props.tile, draft);
  if (next) emit("update:tile", next);
};

const menuTitle = computed(() =>
  isKpi.value && props.tile.kpi
    ? props.tile.kpi.label || autoKpiLabel(props.tile.kpi)
    : headerTitle.value,
);

const rendererRef = ref<InstanceType<typeof VueGraphicRenderer> | null>(null);
const expandOpen = ref(false);
const expandMounted = ref(false);
const rowsOpen = ref(false);
const rowsMounted = ref(false);

const onAction = (action: TileAction) => {
  if (action === "expand") {
    expandMounted.value = true;
    expandOpen.value = true;
  } else if (action === "see-rows") {
    rowsMounted.value = true;
    rowsOpen.value = true;
  } else if (action === "download-csv") {
    if (isTable.value) void downloadTableCsv();
    // The saved chart, not the formatted copy: the CSV keeps raw values and field names.
    else if (tileChart.value)
      void downloadChartCsv(toRaw(tileChart.value.chart), query, headerTitle.value);
  } else {
    void downloadImage();
  }
};

const downloadImage = async () =>
  downloadChartImage(
    await rendererRef.value?.exportImage(),
    rootEl.value ? getComputedStyle(rootEl.value).backgroundColor : "",
    headerTitle.value,
  );

// ---- chart tile title ----
const titleHidden = computed(() => props.tile.show_title === false);
// The header is also the drag handle and holds the menu, so the editor always shows it.
const showHeader = computed(
  () => (isViz.value || isTable.value) && (props.mode === "edit" || !titleHidden.value),
);
const titleEditing = ref(false);
const titleDraft = ref("");
const titleInputEl = ref<HTMLInputElement | null>(null);

const startTitleEdit = async () => {
  if (props.mode !== "edit" || !(isViz.value || isTable.value)) return;
  titleDraft.value = props.tile.title ?? "";
  titleEditing.value = true;
  await nextTick();
  titleInputEl.value?.focus();
  titleInputEl.value?.select();
};

// The menu hands focus back to its trigger as it closes, which would blur the input at once.
const renameFromMenu = () => setTimeout(startTitleEdit, 150);

// An empty title falls back to the chart's own name.
const commitTitle = () => {
  if (!titleEditing.value) return;
  titleEditing.value = false;
  const next = titleDraft.value.trim() || null;
  if (next !== (props.tile.title ?? null)) {
    emit("update:tile", { ...props.tile, title: next, show_title: true });
  }
};

const toggleTitle = () => {
  emit("update:tile", { ...props.tile, show_title: titleHidden.value });
};

const tileStyle = computed(() =>
  (isText.value || isKpi.value) && props.tile.bg_color
    ? { background: props.tile.bg_color }
    : undefined,
);
const textStyle = computed(() =>
  isText.value && props.tile.text_color ? { color: props.tile.text_color } : undefined,
);

const bgPresets: { label: string; value: string | null }[] = [
  { label: "Default", value: null },
  { label: "Slate", value: "#f1f5f9" },
  { label: "Amber", value: "#fef3c7" },
  { label: "Green", value: "#dcfce7" },
  { label: "Blue", value: "#dbeafe" },
  { label: "Purple", value: "#ede9fe" },
  { label: "Rose", value: "#fee2e2" },
];
const textPresets: { label: string; value: string | null }[] = [
  { label: "Default", value: null },
  { label: "Black", value: "#0f172a" },
  { label: "Gray", value: "#64748b" },
  { label: "Red", value: "#dc2626" },
  { label: "Green", value: "#16a34a" },
  { label: "Blue", value: "#2563eb" },
  { label: "Purple", value: "#7c3aed" },
];

const colorMenu = ref({ visible: false, x: 0, y: 0 });
const colorMenuEl = ref<HTMLElement | null>(null);

const closeColorMenu = () => {
  colorMenu.value = { ...colorMenu.value, visible: false };
};

const onTileContextMenu = (e: MouseEvent) => {
  if (
    isViz.value ||
    isTable.value ||
    isFilter.value ||
    isImage.value ||
    props.mode !== "edit" ||
    textEditing.value
  ) {
    return;
  }
  e.preventDefault();
  colorMenu.value = {
    visible: true,
    x: Math.min(e.clientX, window.innerWidth - 240),
    y: Math.min(e.clientY, window.innerHeight - 160),
  };
};

const setBg = (value: string | null) => {
  const next = value ?? null;
  if (next !== (props.tile.bg_color ?? null))
    emit("update:tile", { ...props.tile, bg_color: next });
};

const setTextColor = (value: string | null) => {
  const next = value ?? null;
  if (next !== (props.tile.text_color ?? null)) {
    emit("update:tile", { ...props.tile, text_color: next });
  }
};

const onDocPointerDown = (e: MouseEvent) => {
  if (colorMenuEl.value && !colorMenuEl.value.contains(e.target as Node)) closeColorMenu();
};
const onDocKeyDown = (e: KeyboardEvent) => {
  if (e.key === "Escape") closeColorMenu();
};

watch(
  () => colorMenu.value.visible,
  (open) => {
    if (open) {
      document.addEventListener("mousedown", onDocPointerDown, true);
      document.addEventListener("keydown", onDocKeyDown);
      window.addEventListener("scroll", closeColorMenu, true);
      window.addEventListener("resize", closeColorMenu);
    } else {
      document.removeEventListener("mousedown", onDocPointerDown, true);
      document.removeEventListener("keydown", onDocKeyDown);
      window.removeEventListener("scroll", closeColorMenu, true);
      window.removeEventListener("resize", closeColorMenu);
    }
  },
);

onBeforeUnmount(() => {
  document.removeEventListener("mousedown", onDocPointerDown, true);
  document.removeEventListener("keydown", onDocKeyDown);
  window.removeEventListener("scroll", closeColorMenu, true);
  window.removeEventListener("resize", closeColorMenu);
});
</script>

<style scoped>
.tile {
  position: relative;
  display: flex;
  flex-direction: column;
  height: 100%;
  background: var(--el-bg-color);
  overflow: hidden;
}
.tile-text-actions {
  position: absolute;
  top: 4px;
  right: 4px;
  z-index: 2;
  display: flex;
  align-items: center;
  padding: 2px 4px;
  border: 1px solid var(--el-border-color-lighter);
  border-radius: 4px;
  background: var(--el-bg-color);
  color: var(--el-text-color-secondary);
  cursor: default;
  opacity: 0;
  transition: opacity 0.15s;
}
.tile:hover .tile-text-actions {
  opacity: 1;
}
.tile-view-actions {
  opacity: 0;
  transition: opacity 0.15s;
}
.tile:hover .tile-view-actions,
.tile:focus-within .tile-view-actions {
  opacity: 1;
}
.tile-view-actions-float {
  position: absolute;
  top: 4px;
  right: 4px;
  z-index: 2;
  border-radius: 4px;
  background: inherit;
}
.tile-view-actions-float.tile-float-beside-note {
  right: 30px;
}
/* Inset so the ⓘ's wider hit area is not clipped by the tile's edge. */
.tile-note-float {
  position: absolute;
  top: 7px;
  right: 7px;
  z-index: 2;
  display: flex;
  border-radius: 50%;
  background: inherit;
}
/* In view mode text tiles look like part of the page, not a card. */
.tile-text-view {
  border: none;
  background: transparent;
}
.tile-separator {
  border: none;
  background: transparent;
}
.tile-separator .tile-body {
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 0 8px;
}
.tile-separator-vertical .tile-body {
  padding: 8px 0;
}
.tile-separator-line {
  width: 100%;
  height: 1px;
  background: var(--el-border-color);
}
.tile-thickness {
  font-size: 11px;
  font-weight: 600;
}
.tile-separator-edit {
  border-radius: 4px;
  outline: 1px dashed transparent;
  transition: outline-color 0.12s ease;
}
.tile-separator-edit:hover {
  outline-color: var(--el-color-primary-light-5);
}
.tile-filter {
  background: transparent;
}
/* Part of the page, like a text block: no card and no background, in the editor too. */
.tile-image {
  background: transparent;
}
.tile-image-edit {
  border-radius: 6px;
  outline: 1px dashed transparent;
  outline-offset: -1px;
  transition: outline-color 0.12s ease;
}
.tile-image-edit:hover,
.tile-image-edit.tile-image-unset {
  outline-color: var(--el-border-color);
}
.tile-image-edit:hover {
  outline-color: var(--el-color-primary-light-5);
}
.tile-filter .tile-body {
  padding: 4px 6px;
}
.tile-filter-edit {
  border-radius: 6px;
  outline: 1px dashed var(--el-border-color);
  outline-offset: -1px;
}
.tile-filter-edit:hover {
  outline-color: var(--el-color-primary-light-5);
}
.tile-filter-body {
  display: flex;
  flex-direction: column;
  gap: 4px;
  height: 100%;
  min-width: 0;
}
.tile-filter-label {
  display: flex;
  align-items: center;
  gap: 4px;
  min-width: 0;
  font-size: 12px;
  color: var(--el-text-color-secondary);
}
.tile-filter-title {
  flex: 1;
  display: flex;
  align-items: center;
  gap: 4px;
  min-width: 0;
}
.tile-filter-name {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-weight: 500;
}
.tile-filter-no-tiles {
  color: var(--el-color-warning);
  text-transform: uppercase;
  font-size: 10px;
  letter-spacing: 0.04em;
}
.tile-filter-missing {
  font-size: 12px;
  color: var(--el-color-warning);
}
.tile-card {
  border: 1px solid var(--el-border-color-lighter);
  border-radius: 8px;
}
.tile-blank {
  background: transparent;
}
.tile-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 8px 12px 0;
  font-size: 13px;
}
.tile-handle {
  cursor: move;
}
.tile-title-group {
  display: flex;
  align-items: center;
  gap: 4px;
  min-width: 0;
}
.tile-title {
  font-weight: 600;
  color: var(--el-text-color-primary);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.tile-title-hidden {
  font-weight: 400;
  font-style: italic;
  color: var(--el-text-color-placeholder);
}
.tile-title-input {
  flex: 1;
  min-width: 0;
  padding: 1px 6px;
  border: 1px solid var(--el-color-primary-light-5);
  border-radius: 4px;
  outline: none;
  font: inherit;
  font-weight: 600;
  background: var(--el-bg-color);
  color: var(--el-text-color-primary);
}
.tile-header-actions {
  display: flex;
  align-items: center;
  gap: 6px;
  color: var(--el-text-color-secondary);
}
.tile-drag-icon,
.tile-menu,
.tile-action-icon {
  cursor: pointer;
}
.tile-action-icon:hover {
  color: var(--el-color-primary);
}
.tile-error {
  color: var(--el-color-warning);
  cursor: help;
}
.tile-body {
  flex: 1;
  min-height: 0;
  overflow: hidden;
  padding: 4px;
}
.tile-viz-body {
  position: relative;
  height: 100%;
  display: flex;
  flex-direction: column;
}
.tile-viz-clickable {
  cursor: pointer;
  border-radius: 4px;
  transition: outline 0.12s ease;
}
.tile-viz-clickable:hover {
  outline: 1px solid var(--el-color-primary-light-5);
  outline-offset: -1px;
}
.tile-viz-edit-badge {
  position: absolute;
  top: 6px;
  right: 6px;
  z-index: 2;
  width: 26px;
  height: 26px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  border: 1px solid var(--el-border-color-lighter);
  border-radius: 4px;
  background: var(--el-bg-color);
  color: var(--el-text-color-secondary);
  cursor: pointer;
  opacity: 0;
  transition:
    opacity 0.15s,
    color 0.15s,
    border-color 0.15s;
}
.tile-viz-edit-badge-shifted {
  right: 32px;
}
.tile-viz-edit-badge-beside-note {
  right: 28px;
}
.tile-viz-edit-badge-shifted-note {
  right: 52px;
}
.tile:hover .tile-viz-edit-badge,
.tile-viz-edit-badge:focus-visible {
  opacity: 1;
}
.tile-viz-edit-badge:hover {
  color: var(--el-color-primary);
  border-color: var(--el-color-primary-light-5);
}
.tile-text-view .tile-body {
  padding: 0;
}
.tile-state {
  display: flex;
  align-items: center;
  justify-content: center;
  height: 100%;
  color: var(--el-text-color-secondary);
  font-size: 12px;
  gap: 6px;
}
.tile-text-empty {
  height: 100%;
}
.tile-missing {
  color: var(--el-color-warning);
}

.text-editor {
  width: 100%;
  height: 100%;
  border: none;
  outline: none;
  resize: none;
  padding: 8px 12px;
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 13px;
  line-height: 1.5;
  background: var(--el-bg-color);
  color: var(--el-text-color-regular);
  box-sizing: border-box;
}

.text-rendered {
  height: 100%;
  overflow: auto;
  padding: 10px 14px;
  font-size: 14px;
  line-height: 1.5;
  color: var(--el-text-color-primary);
}
.text-rendered.tile-text-colored :deep(*) {
  color: inherit;
}

.tile-color-menu {
  position: fixed;
  z-index: 3000;
  padding: 8px;
  border: 1px solid var(--el-border-color-light);
  border-radius: 6px;
  background: var(--el-bg-color-overlay);
  box-shadow: var(--el-box-shadow-light);
}
.tile-color-menu-title {
  font-size: 11px;
  color: var(--el-text-color-secondary);
  margin-bottom: 6px;
}
.tile-color-swatches {
  display: flex;
  align-items: center;
  gap: 6px;
}
.tile-color-swatch {
  width: 22px;
  height: 22px;
  padding: 0;
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  color: var(--el-text-color-secondary);
  background: var(--el-bg-color);
}
.tile-color-swatch:hover {
  border-color: var(--el-color-primary);
}
.tile-color-swatch.is-active {
  outline: 2px solid var(--el-color-primary);
  outline-offset: 1px;
}
.tile-color-custom {
  position: relative;
  overflow: hidden;
  background: conic-gradient(red, magenta, blue, cyan, lime, yellow, red);
}
.tile-color-custom input[type="color"] {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  margin: 0;
  padding: 0;
  border: none;
  opacity: 0;
  cursor: pointer;
}
.text-rendered :deep(h1) {
  font-size: 22px;
  font-weight: 600;
  margin: 0 0 8px;
}
.text-rendered :deep(h2) {
  font-size: 18px;
  font-weight: 600;
  margin: 12px 0 6px;
}
.text-rendered :deep(h3) {
  font-size: 16px;
  font-weight: 600;
  margin: 10px 0 4px;
}
.text-rendered :deep(h4),
.text-rendered :deep(h5),
.text-rendered :deep(h6) {
  font-size: 14px;
  font-weight: 600;
  margin: 8px 0 4px;
}
.text-rendered :deep(p) {
  margin: 6px 0;
}
.text-rendered :deep(ul),
.text-rendered :deep(ol) {
  padding-left: 22px;
  margin: 6px 0;
}
.text-rendered :deep(li) {
  margin: 2px 0;
}
.text-rendered :deep(code) {
  background: var(--el-fill-color-light);
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 12.5px;
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
}
.text-rendered :deep(pre) {
  background: var(--el-fill-color-light);
  padding: 8px 12px;
  border-radius: 4px;
  overflow: auto;
  margin: 8px 0;
}
.text-rendered :deep(pre code) {
  background: transparent;
  padding: 0;
}
.text-rendered :deep(a) {
  color: var(--el-color-primary);
  text-decoration: none;
}
.text-rendered :deep(a:hover) {
  text-decoration: underline;
}
.text-rendered :deep(blockquote) {
  border-left: 3px solid var(--el-border-color);
  padding-left: 12px;
  margin: 8px 0;
  color: var(--el-text-color-secondary);
}
.text-rendered :deep(img) {
  max-width: 100%;
}
.text-rendered :deep(hr) {
  border: 0;
  border-top: 1px solid var(--el-border-color-lighter);
  margin: 12px 0;
}
.text-rendered :deep(table) {
  border-collapse: collapse;
  margin: 8px 0;
}
.text-rendered :deep(th),
.text-rendered :deep(td) {
  border: 1px solid var(--el-border-color-lighter);
  padding: 4px 8px;
  text-align: left;
}
.text-rendered :deep(th) {
  background: var(--el-fill-color-light);
}
</style>
