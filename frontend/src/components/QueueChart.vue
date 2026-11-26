<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { formatClock } from '../utils/format.js'
import { buildChart, nearestIndex, queueNames, ticks } from '../utils/series.js'

const props = defineProps({
  series: { type: Array, required: true },
  now: { type: Number, required: true },
})

const RANGES = [
  { label: '5m', seconds: 300 },
  { label: '15m', seconds: 900 },
]
const SERIES_VARS = ['--series-1', '--series-2', '--series-3', '--series-4']
const HEIGHT = 240
const PAD = { top: 12, right: 72, bottom: 26, left: 40 }

const range = ref(300)
const width = ref(640)
const hoverIndex = ref(-1)
const root = ref(null)
let observer = null

onMounted(() => {
  observer = new ResizeObserver(([entry]) => {
    width.value = Math.max(280, Math.floor(entry.contentRect.width))
  })
  observer.observe(root.value)
})
onBeforeUnmount(() => observer && observer.disconnect())

const tMax = computed(() => props.now)
const tMin = computed(() => props.now - range.value)
const visible = computed(() => props.series.filter((p) => p.ts >= tMin.value))
// Colour is assigned from the full series so it never changes with the visible range.
const names = computed(() => queueNames(props.series))
const colorOf = (name) => `var(${SERIES_VARS[names.value.indexOf(name) % SERIES_VARS.length]})`

const chart = computed(() =>
  buildChart(visible.value, {
    width: width.value,
    height: HEIGHT,
    pad: PAD,
    tMin: tMin.value,
    tMax: tMax.value,
  }),
)
const yTicks = computed(() => ticks(chart.value.yMax))
const xTicks = computed(() => {
  const step = range.value / 5
  return Array.from({ length: 6 }, (_, i) => tMin.value + i * step)
})

const hovered = computed(() => {
  const point = visible.value[hoverIndex.value]
  return point ? { point, x: chart.value.x(point.ts) } : null
})

function onMove(event) {
  const rect = event.currentTarget.getBoundingClientRect()
  const px = ((event.clientX - rect.left) / rect.width) * width.value
  const innerW = width.value - PAD.left - PAD.right
  const ts = tMin.value + ((px - PAD.left) / innerW) * range.value
  hoverIndex.value = nearestIndex(visible.value, ts)
}

const tooltipStyle = computed(() => {
  if (!hovered.value) return {}
  const flip = hovered.value.x > width.value * 0.6
  return flip
    ? { right: `${width.value - hovered.value.x + 10}px` }
    : { left: `${hovered.value.x + 10}px` }
})
</script>

<template>
  <section class="card">
    <div class="card-head">
      <h2>Queue depth</h2>
      <div class="ranges" role="group" aria-label="Time range">
        <button
          v-for="r in RANGES"
          :key="r.seconds"
          :aria-pressed="range === r.seconds"
          :class="{ active: range === r.seconds }"
          @click="range = r.seconds"
        >
          {{ r.label }}
        </button>
      </div>
    </div>

    <ul v-if="names.length > 1" class="legend">
      <li v-for="name in names" :key="name">
        <span class="swatch" :style="{ background: colorOf(name) }"></span>{{ name }}
      </li>
    </ul>

    <div ref="root" class="plot">
      <svg
        :viewBox="`0 0 ${width} ${HEIGHT}`"
        :width="width"
        :height="HEIGHT"
        role="img"
        :aria-label="`Queue depth over the last ${range / 60} minutes`"
        @mousemove="onMove"
        @mouseleave="hoverIndex = -1"
      >
        <g class="grid">
          <line
            v-for="t in yTicks"
            :key="t"
            :x1="PAD.left"
            :x2="width - PAD.right"
            :y1="chart.y(t)"
            :y2="chart.y(t)"
          />
        </g>
        <line
          class="baseline"
          :x1="PAD.left"
          :x2="width - PAD.right"
          :y1="chart.y(0)"
          :y2="chart.y(0)"
        />
        <g class="axis">
          <text v-for="t in yTicks" :key="t" :x="PAD.left - 6" :y="chart.y(t) + 4" text-anchor="end">
            {{ t }}
          </text>
          <text
            v-for="(t, i) in xTicks"
            :key="t"
            :x="chart.x(t)"
            :y="HEIGHT - 6"
            :text-anchor="i === 0 ? 'start' : i === xTicks.length - 1 ? 'end' : 'middle'"
          >
            {{ formatClock(t).slice(0, 5) }}
          </text>
        </g>

        <g v-for="line in chart.lines" :key="line.name">
          <path :d="line.d" fill="none" :stroke="colorOf(line.name)" stroke-width="2"
                stroke-linejoin="round" stroke-linecap="round" />
          <template v-if="line.last && !hovered">
            <circle :cx="line.last[0]" :cy="line.last[1]" r="4" :fill="colorOf(line.name)"
                    stroke="var(--surface)" stroke-width="2" />
            <text class="direct" :x="line.last[0] + 8" :y="line.last[1] + 4">{{ line.name }}</text>
          </template>
        </g>

        <g v-if="hovered">
          <line class="crosshair" :x1="hovered.x" :x2="hovered.x" :y1="PAD.top"
                :y2="HEIGHT - PAD.bottom" />
          <circle
            v-for="name in names.filter((n) => n in hovered.point.queues)"
            :key="name"
            :cx="hovered.x"
            :cy="chart.y(hovered.point.queues[name])"
            r="4"
            :fill="colorOf(name)"
            stroke="var(--surface)"
            stroke-width="2"
          />
        </g>
      </svg>

      <div v-if="hovered" class="tooltip" :style="tooltipStyle">
        <div class="muted">{{ formatClock(hovered.point.ts) }}</div>
        <div v-for="name in names" :key="name" class="row">
          <span class="swatch" :style="{ background: colorOf(name) }"></span>
          <span>{{ name }}</span>
          <strong class="num">{{ hovered.point.queues[name] ?? '—' }}</strong>
        </div>
      </div>

      <div v-if="!visible.length" class="empty overlay">Waiting for the first sample…</div>
    </div>
  </section>
</template>

<style scoped>
.ranges {
  display: flex;
  gap: 4px;
}

.ranges button.active {
  border-color: var(--accent);
  font-weight: 600;
}

.legend {
  list-style: none;
  display: flex;
  flex-wrap: wrap;
  gap: 14px;
  margin: 0 0 8px;
  padding: 0;
  font-size: 12.5px;
  color: var(--text-2);
}

.swatch {
  display: inline-block;
  width: 10px;
  height: 10px;
  border-radius: 3px;
  margin-right: 6px;
  vertical-align: -1px;
}

.plot {
  position: relative;
  width: 100%;
}

svg {
  display: block;
  width: 100%;
  height: auto;
  overflow: visible;
}

.grid line {
  stroke: var(--grid);
  stroke-width: 1;
}

.baseline {
  stroke: var(--axis);
}

.axis text {
  fill: var(--text-2);
  font-size: 11px;
  font-variant-numeric: tabular-nums;
}

.direct {
  fill: var(--text);
  font-size: 12px;
}

.crosshair {
  stroke: var(--axis);
  stroke-dasharray: 3 3;
}

.tooltip {
  position: absolute;
  top: 8px;
  pointer-events: none;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 8px 10px;
  font-size: 12.5px;
  box-shadow: 0 4px 14px rgba(0, 0, 0, 0.12);
  min-width: 140px;
}

.tooltip .row {
  display: flex;
  align-items: center;
  gap: 4px;
}

.tooltip .num {
  margin-left: auto;
  padding-left: 12px;
}

.overlay {
  position: absolute;
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
}
</style>
