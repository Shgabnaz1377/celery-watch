import { onBeforeUnmount, onMounted, ref, shallowRef } from 'vue'
import { api, websocketUrl } from '../api.js'
import { appendSample } from '../utils/series.js'

const HISTORY_SECONDS = 15 * 60

/**
 * Live dashboard state: the latest snapshot over a WebSocket, with exponential-backoff
 * reconnects, plus a client-side queue depth series seeded from the history endpoint.
 */
export function useLiveSnapshot() {
  const snapshot = shallowRef(null)
  const series = shallowRef([])
  const connection = ref('connecting') // connecting | live | reconnecting
  const error = ref(null)

  let socket = null
  let retryDelay = 1000
  let retryTimer = null
  let closed = false

  function accept(data) {
    snapshot.value = data
    series.value = appendSample(series.value, { ts: data.ts, queues: data.queues }, HISTORY_SECONDS)
  }

  async function seedHistory() {
    try {
      const points = await api.queueHistory(HISTORY_SECONDS)
      // Merge without clobbering samples that arrived over the socket meanwhile.
      let merged = []
      for (const p of points) merged = appendSample(merged, p, HISTORY_SECONDS)
      for (const p of series.value) merged = appendSample(merged, p, HISTORY_SECONDS)
      series.value = merged
    } catch (err) {
      error.value = `Could not load history: ${err.message}`
    }
  }

  function connect() {
    if (closed) return
    socket = new WebSocket(websocketUrl())
    socket.onopen = () => {
      connection.value = 'live'
      error.value = null
      retryDelay = 1000
    }
    socket.onmessage = (event) => {
      const message = JSON.parse(event.data)
      if (message.type === 'snapshot') accept(message.data)
    }
    socket.onclose = () => {
      if (closed) return
      connection.value = 'reconnecting'
      retryTimer = setTimeout(connect, retryDelay)
      retryDelay = Math.min(retryDelay * 2, 15000)
    }
    socket.onerror = () => socket.close()
  }

  async function refresh() {
    if (socket && socket.readyState === WebSocket.OPEN) {
      socket.send('refresh')
      return
    }
    try {
      accept(await api.overview())
    } catch (err) {
      error.value = err.message
    }
  }

  onMounted(() => {
    seedHistory()
    connect()
  })

  onBeforeUnmount(() => {
    closed = true
    clearTimeout(retryTimer)
    if (socket) socket.close()
  })

  return { snapshot, series, connection, error, refresh }
}
