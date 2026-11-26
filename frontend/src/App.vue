<script setup>
import { computed } from 'vue'
import AlertPanel from './components/AlertPanel.vue'
import FailureList from './components/FailureList.vue'
import QueueChart from './components/QueueChart.vue'
import StatTiles from './components/StatTiles.vue'
import TaskStats from './components/TaskStats.vue'
import WorkersTable from './components/WorkersTable.vue'
import { useLiveSnapshot } from './composables/useLiveSnapshot.js'
import { sortAlerts } from './utils/alerts.js'
import { formatClock } from './utils/format.js'

const { snapshot, series, connection, error, refresh } = useLiveSnapshot()

// The server clock drives every "ago" label, so a skewed browser clock does not matter.
const now = computed(() => snapshot.value?.ts ?? Date.now() / 1000)
const alerts = computed(() => sortAlerts(snapshot.value?.alerts ?? []))
const firing = computed(() => alerts.value.filter((a) => a.status === 'firing').length)
const connectionLabel = computed(
  () => ({ live: 'Live', connecting: 'Connecting…', reconnecting: 'Reconnecting…' })[connection.value],
)
</script>

<template>
  <header class="top">
    <div class="brand">
      <span class="logo" aria-hidden="true"></span>
      <h1>celery-watch</h1>
    </div>
    <div class="status">
      <span v-if="firing" class="firing">! {{ firing }} alert{{ firing > 1 ? 's' : '' }} firing</span>
      <span class="pill">
        <span
          class="dot"
          :style="{ background: connection === 'live' ? 'var(--good)' : 'var(--warning)' }"
          aria-hidden="true"
        ></span>
        {{ connectionLabel }}
      </span>
      <span v-if="snapshot" class="muted">updated {{ formatClock(snapshot.ts) }}</span>
    </div>
  </header>

  <main>
    <p v-if="error" class="banner" role="alert">{{ error }}</p>
    <p v-if="snapshot?.health?.probe_error" class="banner" role="alert">
      Queue lengths unavailable: {{ snapshot.health.probe_error }}
    </p>

    <div v-if="!snapshot" class="loading muted">Waiting for the first snapshot from the monitor…</div>

    <template v-else>
      <StatTiles :snapshot="snapshot" />

      <div class="grid two">
        <QueueChart :series="series" :now="now" />
        <AlertPanel :alerts="alerts" :now="now" />
      </div>

      <WorkersTable :workers="snapshot.workers" :now="now" />

      <div class="grid two">
        <FailureList :failures="snapshot.failures" :now="now" @changed="refresh" />
        <TaskStats :by-task="snapshot.by_task" :window-seconds="snapshot.metrics.window_seconds" />
      </div>
    </template>
  </main>
</template>

<style scoped>
.top {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 8px 16px;
  padding: 12px 24px;
  background: var(--surface);
  border-bottom: 1px solid var(--border);
}

.brand {
  display: flex;
  align-items: center;
  gap: 10px;
}

.logo {
  width: 18px;
  height: 18px;
  border-radius: 50%;
  border: 4px solid var(--accent);
}

h1 {
  font-size: 17px;
  margin: 0;
}

.status {
  display: flex;
  align-items: center;
  gap: 14px;
  font-size: 13px;
}

.firing {
  color: var(--critical-text);
  font-weight: 600;
}

main {
  max-width: 1320px;
  margin: 0 auto;
  padding: 20px 24px 40px;
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.grid.two {
  display: grid;
  grid-template-columns: minmax(0, 3fr) minmax(0, 2fr);
  gap: 16px;
}

.banner {
  margin: 0;
  padding: 10px 14px;
  border-radius: 8px;
  border: 1px solid var(--critical);
  color: var(--critical-text);
  background: var(--surface);
}

.loading {
  padding: 60px 0;
  text-align: center;
}

@media (max-width: 900px) {
  .grid.two {
    grid-template-columns: minmax(0, 1fr);
  }

  main,
  .top {
    padding-left: 16px;
    padding-right: 16px;
  }
}
</style>
