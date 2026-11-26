<script setup>
import { computed } from 'vue'
import { formatDuration, formatPercent } from '../utils/format.js'

const props = defineProps({
  byTask: { type: Object, required: true },
  windowSeconds: { type: Number, required: true },
})

const rows = computed(() =>
  Object.entries(props.byTask)
    .map(([name, s]) => ({ name, ...s }))
    .sort((a, b) => b.finished + b.retried - (a.finished + a.retried)),
)
</script>

<template>
  <section class="card">
    <div class="card-head">
      <h2>Tasks</h2>
      <span class="muted">last {{ Math.round(windowSeconds / 60) }} min</span>
    </div>
    <div v-if="!rows.length" class="empty">No finished tasks in the window.</div>
    <div v-else class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Task</th>
            <th class="num">Succeeded</th>
            <th class="num">Failed</th>
            <th class="num">Retried</th>
            <th class="num">Failure rate</th>
            <th class="num">p50</th>
            <th class="num">p90</th>
            <th class="num">p99</th>
            <th class="num">Max</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="row in rows" :key="row.name">
            <td class="mono">{{ row.name }}</td>
            <td class="num">{{ row.succeeded }}</td>
            <td class="num">{{ row.failed }}</td>
            <td class="num">{{ row.retried }}</td>
            <td class="num">{{ formatPercent(row.failure_rate) }}</td>
            <td class="num">{{ formatDuration(row.runtime.p50) }}</td>
            <td class="num">{{ formatDuration(row.runtime.p90) }}</td>
            <td class="num">{{ formatDuration(row.runtime.p99) }}</td>
            <td class="num">{{ formatDuration(row.runtime.max) }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </section>
</template>
