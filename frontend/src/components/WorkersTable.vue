<script setup>
import { formatAgo, formatCount, splitHostname } from '../utils/format.js'

defineProps({
  workers: { type: Array, required: true },
  now: { type: Number, required: true },
})
</script>

<template>
  <section class="card">
    <h2>Workers</h2>
    <div v-if="!workers.length" class="empty">
      No workers seen yet. Workers must run with events enabled (<span class="mono">-E</span>).
    </div>
    <div v-else class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Worker</th>
            <th>Status</th>
            <th class="num">Active</th>
            <th class="num">Reserved</th>
            <th class="num">Processed</th>
            <th class="num">Load (1m)</th>
            <th>Last seen</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="w in workers" :key="w.hostname">
            <td>
              <strong>{{ splitHostname(w.hostname).name }}</strong>
              <span class="muted">@{{ splitHostname(w.hostname).host }}</span>
            </td>
            <td>
              <span class="pill" :title="w.offline_reason || ''">
                <span
                  class="dot"
                  :style="{ background: w.status === 'online' ? 'var(--good)' : 'var(--critical)' }"
                  aria-hidden="true"
                ></span>
                {{ w.status }}
                <span v-if="w.offline_reason" class="muted">({{ w.offline_reason }})</span>
              </span>
            </td>
            <td class="num">{{ w.active }}</td>
            <td class="num">{{ w.reserved ?? '—' }}</td>
            <td class="num">{{ formatCount(w.processed) }}</td>
            <td class="num">{{ w.loadavg ? w.loadavg[0].toFixed(2) : '—' }}</td>
            <td class="muted">{{ formatAgo(w.last_seen, now) }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </section>
</template>
