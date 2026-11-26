<script setup>
import { reactive, ref } from 'vue'
import { api } from '../api.js'
import { formatAgo } from '../utils/format.js'

defineProps({
  failures: { type: Array, required: true },
  now: { type: Number, required: true },
})
const emit = defineEmits(['changed'])

const busy = reactive({})
const notice = ref(null)
const expanded = ref(null)
const traceback = ref('')

async function retry(task) {
  busy[task.id] = true
  try {
    const result = await api.retry(task.id)
    notice.value = { kind: 'ok', text: `Re-sent ${task.name} as ${result.new_task_id.slice(0, 8)}…` }
    emit('changed')
  } catch (err) {
    notice.value = { kind: 'error', text: `Retry failed: ${err.message}` }
  } finally {
    busy[task.id] = false
  }
}

async function toggle(task) {
  if (expanded.value === task.id) {
    expanded.value = null
    return
  }
  expanded.value = task.id
  traceback.value = 'Loading…'
  try {
    const detail = await api.task(task.id)
    traceback.value = detail.traceback || '(no traceback in the event)'
  } catch (err) {
    traceback.value = `Could not load task: ${err.message}`
  }
}
</script>

<template>
  <section class="card">
    <div class="card-head">
      <h2>Recent failures</h2>
      <span class="muted">{{ failures.length }} shown</span>
    </div>
    <p v-if="notice" class="notice" :class="notice.kind" role="status">
      <span aria-hidden="true">{{ notice.kind === 'ok' ? '✓' : '!' }}</span> {{ notice.text }}
    </p>
    <div v-if="!failures.length" class="empty">No failed tasks in memory.</div>
    <ul v-else class="list">
      <li v-for="task in failures" :key="task.id">
        <div class="row">
          <div class="main">
            <div>
              <strong>{{ task.name || 'unknown task' }}</strong>
              <span class="muted"> · {{ formatAgo(task.finished_at, now) }}</span>
              <span v-if="task.worker" class="muted"> · {{ task.worker }}</span>
            </div>
            <div class="exc mono">{{ task.exception || 'no exception recorded' }}</div>
            <div class="muted mono small">{{ task.id }} · args {{ task.args ?? '—' }}</div>
          </div>
          <div class="actions">
            <button @click="toggle(task)">
              {{ expanded === task.id ? 'Hide' : 'Traceback' }}
            </button>
            <button
              :disabled="busy[task.id] || !!task.retried_as"
              :title="task.retried_as ? `Already retried as ${task.retried_as}` : 'Send again'"
              @click="retry(task)"
            >
              {{ task.retried_as ? 'Retried' : busy[task.id] ? 'Retrying…' : 'Retry' }}
            </button>
          </div>
        </div>
        <pre v-if="expanded === task.id" class="tb mono">{{ traceback }}</pre>
      </li>
    </ul>
  </section>
</template>

<style scoped>
.list {
  list-style: none;
  margin: 0;
  padding: 0;
  max-height: 460px;
  overflow-y: auto;
}

.list li {
  border-bottom: 1px solid var(--grid);
  padding: 10px 0;
}

.list li:last-child {
  border-bottom: none;
}

.row {
  display: flex;
  gap: 12px;
  align-items: flex-start;
}

.main {
  flex: 1;
  min-width: 0;
}

.exc {
  color: var(--critical-text);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.small {
  font-size: 11.5px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.actions {
  display: flex;
  gap: 6px;
  flex: none;
}

.tb {
  background: var(--surface-2);
  border-radius: 6px;
  padding: 10px;
  margin: 8px 0 0;
  max-height: 240px;
  overflow: auto;
  white-space: pre-wrap;
}

.notice {
  margin: 0 0 8px;
  font-size: 13px;
}

.notice.ok {
  color: var(--good-text);
}

.notice.error {
  color: var(--critical-text);
}
</style>
