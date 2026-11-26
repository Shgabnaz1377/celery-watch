<script setup>
import { computed } from 'vue'
import { formatCount, formatDuration, formatPercent } from '../utils/format.js'

const props = defineProps({
  snapshot: { type: Object, required: true },
})

const tiles = computed(() => {
  const m = props.snapshot.metrics
  const workers = props.snapshot.workers
  const online = workers.filter((w) => w.status === 'online').length
  const backlog = Object.values(props.snapshot.queues).reduce((a, b) => a + b, 0)
  const windowMin = Math.round(m.window_seconds / 60)
  return [
    { label: 'Workers online', value: `${online} / ${workers.length}` },
    { label: 'Messages queued', value: formatCount(backlog) },
    { label: `Throughput (${windowMin}m)`, value: `${m.throughput_per_min.toFixed(1)}/min` },
    {
      label: `Failure rate (${windowMin}m)`,
      value: formatPercent(m.failure_rate),
      hint: `${m.failed} of ${m.finished} finished`,
    },
    {
      label: 'Runtime p50 / p90',
      value: `${formatDuration(m.runtime.p50)} / ${formatDuration(m.runtime.p90)}`,
      hint: `p99 ${formatDuration(m.runtime.p99)}`,
    },
  ]
})
</script>

<template>
  <section class="tiles" aria-label="Summary">
    <div v-for="tile in tiles" :key="tile.label" class="tile card">
      <div class="label muted">{{ tile.label }}</div>
      <div class="value">{{ tile.value }}</div>
      <div v-if="tile.hint" class="hint muted">{{ tile.hint }}</div>
    </div>
  </section>
</template>

<style scoped>
.tiles {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
  gap: 12px;
}

.tile {
  padding: 14px 16px;
}

.label {
  font-size: 12.5px;
}

.value {
  font-size: 22px;
  font-weight: 600;
  margin-top: 2px;
}

.hint {
  font-size: 12px;
}
</style>
