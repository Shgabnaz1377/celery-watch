<script setup>
import { formatAgo } from '../utils/format.js'
import { alertBadge } from '../utils/alerts.js'

defineProps({
  alerts: { type: Array, required: true },
  now: { type: Number, required: true },
})
</script>

<template>
  <section class="card">
    <h2>Alerts</h2>
    <div v-if="!alerts.length" class="empty">
      No rules configured. Set <span class="mono">CW_ALERTS_FILE</span> to a TOML file of rules.
    </div>
    <ul v-else class="list">
      <li v-for="alert in alerts" :key="alert.name">
        <span class="badge" :style="{ '--tone': `var(${alertBadge(alert).tone})` }">
          <span aria-hidden="true">{{ alertBadge(alert).icon }}</span>
          {{ alertBadge(alert).label }}
        </span>
        <div class="body">
          <div>
            <strong>{{ alert.name }}</strong>
            <span class="muted"> · {{ alert.severity }}</span>
          </div>
          <div class="muted">{{ alert.condition }}</div>
          <div v-if="alert.status !== 'ok' || alert.value !== null" class="small">
            {{ alert.message }}
            <span v-if="alert.status !== 'ok' && alert.since" class="muted">
              · since {{ formatAgo(alert.since, now) }}
            </span>
          </div>
        </div>
      </li>
    </ul>
  </section>
</template>

<style scoped>
.list {
  list-style: none;
  margin: 0;
  padding: 0;
}

.list li {
  display: flex;
  gap: 12px;
  padding: 9px 0;
  border-bottom: 1px solid var(--grid);
}

.list li:last-child {
  border-bottom: none;
}

.badge {
  flex: none;
  width: 92px;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  height: 24px;
  padding: 0 8px;
  border-radius: 12px;
  font-size: 12px;
  font-weight: 600;
  border: 1px solid var(--tone);
  border-left-width: 4px;
}

.body {
  min-width: 0;
}

.small {
  font-size: 12.5px;
}
</style>
