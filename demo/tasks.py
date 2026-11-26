"""Example Celery app whose tasks fail, retry and slow down on purpose.

Run a worker with events enabled:

    celery -A tasks worker -E -n worker-a@%h -Q celery
"""

from __future__ import annotations

import os
import random
import time

from celery import Celery

BROKER_URL = os.environ.get("DEMO_BROKER_URL", "redis://localhost:6379/0")

app = Celery("demo", broker=BROKER_URL)
app.conf.update(
    worker_send_task_events=True,  # same as `-E`
    task_send_sent_event=True,  # lets the monitor see queue and args at publish time
    task_default_queue="celery",
    task_routes={"demo.generate_report": {"queue": "reports"}},
    worker_prefetch_multiplier=1,  # keep the backlog visible in Redis, not in worker buffers
    task_acks_late=True,
    broker_connection_retry_on_startup=True,
)

# A crude "bad minute" switch: every few minutes the payment provider gets slow.
SLOW_PERIOD_SECONDS = 240
SLOW_WINDOW_SECONDS = 45


def _in_slow_window() -> bool:
    return (time.time() % SLOW_PERIOD_SECONDS) < SLOW_WINDOW_SECONDS


class PaymentDeclined(Exception):
    pass


@app.task(name="demo.process_order")
def process_order(order_id: int, amount: float) -> dict:
    delay = random.uniform(0.05, 0.4)
    if _in_slow_window():
        delay *= 6
    time.sleep(delay)
    if random.random() < 0.05:
        raise PaymentDeclined(f"order {order_id}: card declined for {amount:.2f}")
    return {"order_id": order_id, "status": "paid"}


@app.task(name="demo.send_email", bind=True, max_retries=3, default_retry_delay=2)
def send_email(self, recipient: str, template: str = "receipt") -> str:
    time.sleep(random.uniform(0.02, 0.15))
    if random.random() < 0.12:
        raise self.retry(exc=ConnectionError("SMTP server busy"))
    return f"sent {template} to {recipient}"


@app.task(name="demo.flaky_sync")
def flaky_sync(batch: int) -> int:
    time.sleep(random.uniform(0.1, 0.8))
    if random.random() < 0.25:
        raise TimeoutError(f"upstream inventory API timed out on batch {batch}")
    return batch


@app.task(name="demo.generate_report")
def generate_report(report_id: int, rows: int = 1000) -> str:
    seconds = random.lognormvariate(0.8, 0.5)
    if random.random() < 0.03:
        seconds *= 8  # the occasional pathological report
    time.sleep(seconds)
    if random.random() < 0.05:
        raise RuntimeError(f"report {report_id} with {rows} rows exceeded the memory budget")
    return f"report-{report_id}.csv"
