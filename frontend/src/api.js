// Thin wrapper over the celery-watch REST API. All paths are relative so the same build
// works behind the Vite dev proxy and behind nginx.

async function request(path, options = {}) {
  const response = await fetch(path, {
    headers: { 'Content-Type': 'application/json' },
    ...options,
  })
  const body = await response.json().catch(() => ({}))
  if (!response.ok) {
    const detail = typeof body.detail === 'string' ? body.detail : response.statusText
    throw new Error(detail || `HTTP ${response.status}`)
  }
  return body
}

export const api = {
  overview: () => request('/api/overview'),
  queueHistory: (seconds) => request(`/api/queues/history?seconds=${seconds}`),
  task: (id) => request(`/api/tasks/${encodeURIComponent(id)}`),
  retry: (id) => request(`/api/tasks/${encodeURIComponent(id)}/retry`, { method: 'POST' }),
  revoke: (id, terminate = false) =>
    request(`/api/tasks/${encodeURIComponent(id)}/revoke`, {
      method: 'POST',
      body: JSON.stringify({ terminate }),
    }),
}

export function websocketUrl(path = '/ws', location = window.location) {
  const scheme = location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${scheme}//${location.host}${path}`
}
