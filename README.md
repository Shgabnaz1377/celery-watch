# celery-watch

A lightweight live monitor for [Celery](https://docs.celeryq.dev/) clusters: which workers are
up, how deep the queues are, how often tasks fail, how long they take — plus alert rules with a
webhook and one-click retry/revoke.

It is a single FastAPI process with a small Vue dashboard. No agents on the workers, no
database required (SQLite history is optional), no changes to your tasks beyond turning events on.

## The problem

When a Celery deployment misbehaves, the questions are usually the same:

- Is a worker down, or just slow?
- Is a queue backing up, and since when?
- Did the failure rate jump, and for which task?
- Did p90 runtime creep up after the last deploy?

Celery exposes the raw material for all of this — the **event stream** and the **remote-control
inspect API** — but not a view over time, and nothing that pages you when a backlog has been
growing for five minutes. celery-watch fills that gap with a deliberately small footprint.

## Features

- **Workers**: online/offline (heartbeat timeout or clean shutdown), active, reserved,
  processed, load average.
- **Queues**: depth sampled straight from Redis every tick, with history (in memory, or SQLite
  for longer ranges).
- **Tasks**: success / failure / retry counts and rates, throughput and runtime percentiles
  (p50/p90/p99/max) over a rolling window, overall and per task name.
- **Failures**: recent failed tasks with exception, traceback and arguments.
- **Actions**: retry a failed task (re-sent with its original arguments), revoke a pending or
  running task (optionally terminating it).
- **Alerts**: queue length, failure rate and missing-worker rules, each with a "for N seconds"
  pending period and an optional "clear for N seconds" period, delivered to a webhook.
- **Live updates** over a WebSocket; REST endpoints for everything.
- **Synthetic mode**: a built-in simulated cluster so you can run the whole thing with no broker.

## Architecture

```mermaid
flowchart LR
    subgraph cluster[Celery cluster]
        W1[worker-a]
        W2[worker-b]
        R[(Redis broker)]
        P[producer] -->|publish tasks| R
        R --> W1
        R --> W2
        W1 -. "events (-E)" .-> R
        W2 -. "events (-E)" .-> R
    end

    subgraph monitor[celery-watch backend]
        ES[CeleryEventSource<br/>thread] -->|raw dict| ING[Monitor.ingest<br/>parse + apply]
        ING --> ST[ClusterState<br/>workers, tasks]
        ING --> MT[TaskMetrics<br/>rolling window]
        TICK[tick loop] -->|LLEN| R
        TICK --> QH[QueueHistory]
        TICK --> AE[AlertEvaluator]
        INS[inspect loop] -->|active / reserved| R
        AE --> WH[WebhookNotifier]
        TICK --> DB[(SQLite<br/>optional)]
        API[FastAPI<br/>REST + /ws]
    end

    R -. event stream .-> ES
    INS --> ST
    ST --> API
    MT --> API
    QH --> API
    AE --> API
    API <-->|JSON / WebSocket| UI[Vue dashboard]
    API -->|send_task / revoke| R
    WH --> HOOK[Your webhook]
```

The backend only talks to the outside world through four small protocols in
[`sources.py`](backend/celery_watch/sources.py) — an event source, a queue probe, an inspector and
a controller. The Celery/Redis implementations live in
[`celery_backend.py`](backend/celery_watch/celery_backend.py); the tests and the synthetic mode
plug in fakes instead, which is why the whole test suite runs without a broker.

## Quickstart

### With Docker (full demo)

```bash
cp .env.example .env        # optional, every setting has a default
docker compose up --build
```

This starts Redis, two demo workers, a producer that publishes tasks in bursts, the monitor and
the dashboard. Open <http://localhost:8080>. The API is also exposed directly on
<http://localhost:8000> (try <http://localhost:8000/docs>).

The demo tasks in [`demo/tasks.py`](demo/tasks.py) fail, retry and slow down on purpose, and the
producer sends periodic bursts, so the example alert rules in
[`alerts.example.toml`](alerts.example.toml) actually fire. Stop `worker-b` with
`docker compose stop worker-b` to see the missing-worker alert.

### Without Docker (synthetic cluster)

Requires Python 3.12+ and Node 20+.

```bash
# backend
cd backend
python -m venv .venv
. .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
CW_SOURCE=synthetic CW_QUEUES=celery,reports CW_ALERTS_FILE=../alerts.example.toml celery-watch

# dashboard, in a second terminal
cd frontend
npm install
npm run dev                   # http://localhost:5173, proxies /api and /ws to :8000
```

### Against your own cluster

1. Enable events on your workers: start them with `-E`, or set `worker_send_task_events = True`.
   Setting `task_send_sent_event = True` as well lets the monitor see the queue and arguments at
   publish time, which retry uses.
2. Run the monitor pointing at the same Redis broker:

   ```bash
   CW_BROKER_URL=redis://your-redis:6379/0 CW_QUEUES=default,emails celery-watch
   ```

All settings are environment variables with a `CW_` prefix; [`.env.example`](.env.example)
lists and explains each one.

## How the event pipeline works

1. **Capture.** `CeleryEventSource` runs `app.events.Receiver.capture()` in a background thread
   with a catch-all handler. On startup it calls `control.enable_events()` (so workers started
   without `-E` still report) and asks every worker for an immediate heartbeat. Connection errors
   are retried with exponential backoff up to 30 s.
2. **Parse.** Each raw event dict goes through `parse_event()`, which turns the eleven event types
   we track (`task-sent/received/started/succeeded/failed/retried/revoked/rejected`,
   `worker-online/heartbeat/offline`) into small frozen dataclasses. Unknown types (custom events)
   are counted and ignored; known types with missing or malformed fields are counted as parse
   errors and dropped, never raised into the receiver thread.
3. **Apply.** Under one lock, `ClusterState.apply()` updates the task record (an LRU bounded by
   `CW_MAX_TASKS`) and the worker record. Late lifecycle events — for example a `task-started`
   that arrives after `task-succeeded` — do not downgrade a final state. Every success, failure
   or retry becomes an `Outcome` in `TaskMetrics`, timestamped with the **monitor's** clock so
   worker clock skew cannot distort the windows.
4. **Tick** (every `CW_TICK_SECONDS`, default 2 s). Outside the lock the monitor reads queue
   depths from Redis (`LLEN` on each queue plus kombu's priority sub-queues, in one pipeline).
   Then, under the lock, it records the sample, marks workers with no heartbeat for
   `CW_WORKER_TIMEOUT` as offline, prunes old outcomes, evaluates alert rules, and flushes new
   outcomes, samples and alert transitions to SQLite if enabled. Finally the snapshot is pushed
   to every connected WebSocket client, and alert transitions are sent to the webhook as
   background tasks so a slow receiver cannot stall the loop.
5. **Inspect** (every `CW_INSPECT_SECONDS`). `inspect().active()` and `inspect().reserved()`
   supply per-worker reserved counts — something the event stream does not carry — and refresh
   active counts.

Percentiles use linear interpolation between closest ranks (the same definition as numpy's
default). While the monitor has been up for less than the window, throughput is divided by the
time actually observed rather than the full window, so it does not read low right after a restart.

## Alerts

Rules live in a TOML file referenced by `CW_ALERTS_FILE`:

```toml
[webhook]
url = "https://hooks.example.com/celery-watch"   # or CW_WEBHOOK_URL

[[rule]]
name = "default queue backlog"
kind = "queue_length"
queue = "celery"
threshold = 50            # fires when depth > 50 ...
for_seconds = 30          # ... continuously for 30 s
clear_for_seconds = 15    # and resolves only after 15 s back under
severity = "warning"

[[rule]]
name = "high failure rate"
kind = "failure_rate"
threshold = 15            # percent of finished tasks
window_seconds = 120
min_samples = 20          # don't alert on 1 failure out of 2
for_seconds = 30
severity = "critical"

[[rule]]
name = "reports worker missing"
kind = "worker_missing"
worker = "*-b@*"          # fnmatch on hostname
min_count = 1             # fires when fewer than 1 match is online
for_seconds = 10
severity = "critical"
```

Each rule is a small state machine:

```mermaid
stateDiagram-v2
    [*] --> ok
    ok --> pending: condition true
    pending --> ok: condition false (flap, nothing sent)
    pending --> firing: true for for_seconds / send "firing"
    firing --> resolving: condition false
    resolving --> firing: condition true again (nothing sent)
    resolving --> ok: false for clear_for_seconds / send "resolved"
```

The webhook receives one JSON `POST` per transition:

```json
{
  "source": "celery-watch",
  "rule": "default queue backlog",
  "status": "firing",
  "severity": "warning",
  "value": 132.0,
  "message": "queue celery has 132 messages",
  "at": "2026-01-01T12:00:00+00:00"
}
```

Unknown keys in a rule are rejected at startup, so a typo such as `thresold` fails loudly instead
of silently using the default.

## API

| Method | Path | Description |
|---|---|---|
| GET | `/api/health` | Source connection, probe/inspect errors, counters |
| GET | `/api/overview` | The full dashboard snapshot (same payload as the WebSocket) |
| GET | `/api/workers` | Worker table |
| GET | `/api/queues` | Latest queue depths |
| GET | `/api/queues/history?seconds=900&bucket=60` | Depth series, optionally bucketed (max per bucket); ranges beyond the in-memory history are served from SQLite |
| GET | `/api/metrics?window=300` | Overall and per-task rates and runtime percentiles |
| GET | `/api/tasks/failed?limit=50` | Recent failures |
| GET | `/api/tasks/{id}` | One task, including traceback |
| POST | `/api/tasks/{id}/retry` | Re-send a failed task with its original arguments |
| POST | `/api/tasks/{id}/revoke` | Body `{"terminate": false, "signal": "SIGTERM"}` |
| GET | `/api/alerts` | Rule states, recent transitions, webhook delivery stats |
| WS | `/ws` | Pushes `{"type": "snapshot", "data": ...}` every tick; send `refresh` for an immediate one |

## Development

```bash
cd backend && ruff check . ../demo && ruff format --check . ../demo && pytest
cd frontend && npm test && npm run build
```

The backend tests drive the monitor through a fake event source, a static queue probe and a
recording controller with a manual clock, so alert hysteresis and window maths are tested
deterministically. One test boots the full app with the synthetic cluster and checks that the
background loop pushes snapshots over the WebSocket.

## Project layout

```
backend/celery_watch/   FastAPI app, monitor, metrics, alerts, storage, Celery adapters
backend/tests/          pytest suite (no broker needed)
frontend/src/           Vue 3 dashboard; utils/ holds the pure, unit-tested helpers
demo/                   Example Celery app and bursty task producer
alerts.example.toml     Example alert rules used by docker-compose
```

## Limitations

- **Redis brokers only** for queue depth: it is read with `LLEN` on the Redis list layout that
  kombu uses. RabbitMQ would need a different `QueueProbe` (e.g. the management API).
- **Events must be enabled.** Without `-E` (or `enable_events()` succeeding), workers send no
  task events and only inspect data is available.
- **Retry depends on argument reprs.** Celery puts a *repr* of the arguments in events, truncated
  past `argsrepr_maxsize`. Retry only works when the repr is a plain Python literal
  (`ast.literal_eval`); custom objects, datetimes or truncated arguments are refused with a 409
  rather than guessed. Retry also re-sends by task name, so it needs the `task-received` (or
  `task-sent`) event to have been seen.
- **One monitor per cluster, state in memory.** Restarting loses the in-memory task table and
  rolling metrics; SQLite keeps queue samples, outcomes and alert transitions, but the dashboard's
  live window starts fresh. Running two monitors will deliver each webhook twice.
- **Events can be lost.** Celery events are fire-and-forget; if the monitor is down or
  disconnected, the outcomes in that gap are not counted.
- **No authentication.** The API includes retry/revoke actions; put it behind your own auth proxy
  or keep it on a private network.
- **Scale.** Everything happens in one process with one lock, and percentiles are computed by
  sorting the window on each request. That is fine for small and medium clusters, but it has not
  been benchmarked against very high event rates, which would want sampling or a streaming
  quantile sketch.

## License

[MIT](LICENSE)
