<script setup lang="ts">
// A simple chart of an answer's own rows: one bar per row, or a line through a trend's points.
import { computed } from "vue";
import { sparklineGeometry } from "../../views/DashboardsView/sparkline";
import type { AnswerChart } from "./answerCard";

const props = defineProps<{ chart: AnswerChart }>();

const WIDTH = 320;
const HEIGHT = 96;

const bars = computed(() => (props.chart.kind === "bar" ? props.chart.bars : []));
// One value column for every bar, so the tracks end at the same place.
const valueChars = computed(() => Math.max(1, ...bars.value.map((bar) => bar.text.length)));
const points = computed(() => (props.chart.kind === "line" ? props.chart.points : []));
const line = computed(() => sparklineGeometry(points.value, WIDTH, HEIGHT, 6));
const description = computed(() =>
  props.chart.kind === "bar"
    ? `${props.chart.measure} by ${props.chart.labels}, one bar per row`
    : `${props.chart.measure} by ${props.chart.labels}, a line over ${points.value.length} points`,
);
</script>

<template>
  <figure
    class="answer-chart"
    data-testid="answer-chart"
    :data-kind="chart.kind"
    :aria-label="description"
  >
    <ul
      v-if="chart.kind === 'bar'"
      class="answer-chart__bars"
      :style="{ '--answer-chart-value': `${valueChars}ch` }"
    >
      <li v-for="(bar, i) in bars" :key="i" class="answer-chart__row">
        <span class="answer-chart__label" :title="bar.label">{{ bar.label }}</span>
        <span class="answer-chart__track" aria-hidden="true">
          <span
            class="answer-chart__bar"
            :class="{ 'is-negative': (bar.value ?? 0) < 0 }"
            :style="{ width: `${bar.share}%` }"
          ></span>
        </span>
        <span class="answer-chart__value">{{ bar.text }}</span>
      </li>
    </ul>
    <template v-else-if="line.line">
      <svg
        class="answer-chart__line"
        :viewBox="`0 0 ${WIDTH} ${HEIGHT}`"
        role="img"
        :aria-label="description"
      >
        <path :d="line.area" class="answer-chart__area" />
        <path :d="line.line" class="answer-chart__stroke" vector-effect="non-scaling-stroke" />
        <circle
          v-for="(p, i) in line.points"
          :key="i"
          :cx="p.x"
          :cy="p.y"
          r="2.5"
          class="answer-chart__dot"
        >
          <title>{{ points[i].label }}: {{ points[i].text }}</title>
        </circle>
      </svg>
      <div class="answer-chart__ends">
        <span>{{ points[0].label }}</span>
        <span>{{ points[points.length - 1].label }}</span>
      </div>
    </template>
  </figure>
</template>

<style scoped>
.answer-chart {
  margin: 0;
}

.answer-chart__bars {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  max-height: 240px;
  margin: 0;
  padding: 0;
  overflow-y: auto;
  list-style: none;
  font-size: var(--font-size-sm);
}

.answer-chart__row {
  display: grid;
  grid-template-columns: minmax(0, 40%) 1fr var(--answer-chart-value);
  align-items: center;
  gap: var(--spacing-2);
}

.answer-chart__label {
  overflow: hidden;
  color: var(--color-text-secondary);
  text-overflow: ellipsis;
  white-space: nowrap;
}

.answer-chart__track {
  height: 10px;
  border-radius: 2px;
  background: var(--color-background-soft);
}

.answer-chart__bar {
  display: block;
  height: 100%;
  border-radius: 2px;
  background: var(--color-accent);
}

.answer-chart__bar.is-negative {
  opacity: 0.5;
}

.answer-chart__value {
  color: var(--color-text-primary);
  font-variant-numeric: tabular-nums;
  text-align: right;
  white-space: nowrap;
}

.answer-chart__line {
  display: block;
  width: 100%;
  height: auto;
}

.answer-chart__area {
  fill: var(--color-accent);
  opacity: 0.12;
}

.answer-chart__stroke {
  fill: none;
  stroke: var(--color-accent);
  stroke-width: 2;
}

.answer-chart__dot {
  fill: var(--color-accent);
}

.answer-chart__ends {
  display: flex;
  justify-content: space-between;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}
</style>
