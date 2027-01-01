<template>
  <div class="dp-map" data-testid="preview-map">
    <div v-if="answer" class="dp-map__legend">
      <button
        v-for="(column, index) in answer.geometry_columns"
        :key="column.name"
        class="dp-map__column"
        :class="{ 'dp-map__column--off': hidden.has(column.name) }"
        :title="column.crs ? `${column.name} (${column.crs})` : column.name"
        :aria-pressed="!hidden.has(column.name)"
        data-testid="preview-map-column"
        @click="toggleColumn(column.name)"
      >
        <span class="dp-map__swatch" :style="{ background: colorOf(index) }"></span>
        <span class="dp-map__name">{{ column.name }}</span>
        <span class="dp-map__count">{{ formatCount(layers?.drawn[column.name] ?? 0) }}</span>
      </button>
      <span v-for="note in notes" :key="note" class="dp-map__note">{{ note }}</span>
    </div>

    <div v-if="refusal || failed" class="dp-empty" role="status">
      <span class="material-icons dp-empty-icon" aria-hidden="true">map</span>
      <p v-if="refusal">{{ refusal }}</p>
      <template v-else>
        <p>Something went wrong while reading the rows for the map.</p>
        <el-button size="small" data-testid="retry-map" @click="load">Retry</el-button>
      </template>
    </div>
    <div v-else-if="answer && layers && !layers.features.length" class="dp-empty" role="status">
      <span class="material-icons dp-empty-icon" aria-hidden="true">map</span>
      <p>None of these rows holds a shape to draw.</p>
    </div>

    <div v-show="showCanvas" ref="mapElement" class="dp-map__canvas"></div>
    <div v-if="loading" class="dp-map__loading">Reading the rows…</div>
  </div>
</template>

<script setup lang="ts">
// The preview's map: the first rows of the node's result, drawn from GET /node/map_rows.
import { computed, onBeforeUnmount, onMounted, ref, shallowRef, watch } from "vue";
import L from "leaflet";
import "leaflet/dist/leaflet.css";
import { NodeApi } from "../../../api/node.api";
import type { NodeMapRows } from "../../../types/node.types";
import { formatCount } from "./columnQuality";
import {
  MAP_COLORS,
  buildMapLayers,
  hoverLines,
  mapNotes,
  mapRefusal,
  type MapLayers,
} from "./mapFeatures";

const props = defineProps<{
  flowId: number;
  nodeId: number;
  outputHandle?: string;
  // Bumped by the host whenever rows were loaded for the node and output above; the map reads only then.
  refreshKey?: number;
}>();

const mapElement = ref<HTMLElement | null>(null);
const answer = shallowRef<NodeMapRows | null>(null);
const layers = shallowRef<MapLayers | null>(null);
const hidden = ref(new Set<string>());
const loading = ref(false);
const refusal = ref<string | null>(null);
const failed = ref(false);

let map: L.Map | null = null;
let drawn: L.LayerGroup | null = null;
let resizeObserver: ResizeObserver | null = null;
let requestVersion = 0;
// Until the person moves the map themselves, it keeps framing the shapes as the dock is resized.
let movedByHand = false;
const HAND_EVENTS = ["pointerdown", "wheel", "keydown"] as const;
const markMoved = () => {
  movedByHand = true;
};
// Areas first, points last, so a point inside an area can still be pointed at.
const DRAW_ORDER: Record<string, number> = {
  Point: 2,
  MultiPoint: 2,
  LineString: 1,
  MultiLineString: 1,
};

const notes = computed(() =>
  answer.value && layers.value ? mapNotes(answer.value, layers.value) : [],
);
const showCanvas = computed(
  () => !refusal.value && !failed.value && !!layers.value?.features.length,
);
const colorOf = (index: number): string => MAP_COLORS[index % MAP_COLORS.length];

function hoverContent(rowIndex: number, column: string): HTMLElement {
  const box = document.createElement("div");
  box.className = "dp-map__hover";
  const title = document.createElement("div");
  title.className = "dp-map__hover-title";
  title.textContent = column;
  box.appendChild(title);
  for (const [name, value] of hoverLines(
    answer.value?.rows[rowIndex] ?? {},
    answer.value?.columns ?? [],
  )) {
    const line = document.createElement("div");
    const label = document.createElement("span");
    label.className = "dp-map__hover-name";
    label.textContent = `${name}: `;
    line.append(label, value);
    box.appendChild(line);
  }
  return box;
}

function draw(fit: boolean) {
  if (!map || !drawn || !answer.value || !layers.value) return;
  drawn.clearLayers();
  const colors = new Map(
    answer.value.geometry_columns.map((column, index) => [column.name, colorOf(index)]),
  );
  const ordered = [...layers.value.features].sort(
    (a, b) => (DRAW_ORDER[a.geometry.type] ?? 0) - (DRAW_ORDER[b.geometry.type] ?? 0),
  );
  for (const feature of ordered) {
    if (hidden.value.has(feature.column)) continue;
    const color = colors.get(feature.column) ?? MAP_COLORS[0];
    L.geoJSON(feature.geometry, {
      style: { color, weight: 1.5, fillColor: color, fillOpacity: 0.18 },
      pointToLayer: (_point, latlng) =>
        L.circleMarker(latlng, { radius: 5, color, weight: 1, fillColor: color, fillOpacity: 0.7 }),
    })
      .bindTooltip(() => hoverContent(feature.rowIndex, feature.column), { sticky: true })
      .addTo(drawn);
  }
  if (fit) frame();
}

function frame() {
  if (map && layers.value?.bounds)
    map.fitBounds(layers.value.bounds, { padding: [24, 24], maxZoom: 15 });
}

async function load() {
  const version = ++requestVersion;
  loading.value = true;
  refusal.value = null;
  failed.value = false;
  try {
    const rows = await NodeApi.getMapRows(props.flowId, props.nodeId, props.outputHandle);
    if (version !== requestVersion) return;
    answer.value = rows;
    layers.value = buildMapLayers(rows);
    const names = new Set(rows.geometry_columns.map((column) => column.name));
    hidden.value = new Set([...hidden.value].filter((name) => names.has(name)));
    // The canvas is hidden until there is something to draw, so Leaflet measures it only now.
    requestAnimationFrame(() => {
      map?.invalidateSize();
      movedByHand = false;
      draw(true);
    });
  } catch (error) {
    if (version !== requestVersion) return;
    answer.value = null;
    layers.value = null;
    refusal.value = mapRefusal(error);
    failed.value = refusal.value === null;
  } finally {
    if (version === requestVersion) loading.value = false;
  }
}

function toggleColumn(name: string) {
  const next = new Set(hidden.value);
  if (!next.delete(name)) next.add(name);
  hidden.value = next;
  draw(false);
}

onMounted(() => {
  if (!mapElement.value) return;
  map = L.map(mapElement.value, { preferCanvas: true, zoomSnap: 0.5 }).setView([20, 0], 2);
  L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 19,
    attribution: "&copy; OpenStreetMap contributors",
  }).addTo(map);
  drawn = L.layerGroup().addTo(map);
  for (const event of HAND_EVENTS) mapElement.value.addEventListener(event, markMoved, true);
  resizeObserver = new ResizeObserver(() => {
    map?.invalidateSize();
    if (!movedByHand) frame();
  });
  resizeObserver.observe(mapElement.value);
  // The key alone: the host changes the node or output first and bumps it once those rows are in.
  watch(() => props.refreshKey, load, { immediate: true });
});

onBeforeUnmount(() => {
  requestVersion += 1;
  resizeObserver?.disconnect();
  map?.remove();
  map = null;
  drawn = null;
});
</script>

<!-- Unscoped: Leaflet builds the hover outside this component's template. -->
<style>
.dp-map {
  position: relative;
  display: flex;
  flex-direction: column;
  flex: 1;
  min-height: 0;
}

.dp-map__legend {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px 10px;
  padding: 6px 10px;
  border-bottom: 1px solid var(--color-border-primary);
  font-size: 12px;
  flex-shrink: 0;
}

.dp-map__column {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 2px 8px;
  border: 1px solid var(--color-border-primary);
  border-radius: 10px;
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font-size: 12px;
  cursor: pointer;
}

.dp-map__column--off {
  opacity: 0.45;
}

.dp-map__swatch {
  width: 10px;
  height: 10px;
  border-radius: 50%;
}

.dp-map__name {
  font-weight: 500;
}

.dp-map__count,
.dp-map__note {
  color: var(--color-text-secondary);
}

.dp-map__canvas {
  flex: 1;
  min-height: 0;
  z-index: 0;
}

.dp-map__loading {
  position: absolute;
  right: 10px;
  bottom: 10px;
  padding: 2px 8px;
  border-radius: 4px;
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: 12px;
  z-index: 1;
}

.dp-map__hover {
  font-size: 12px;
  line-height: 1.4;
}

.dp-map__hover-title {
  font-weight: 600;
}

.dp-map__hover-name {
  color: #6b7280;
}
</style>
