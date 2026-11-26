"""Publishes a steady stream of demo tasks, with periodic bursts that build a backlog."""

from __future__ import annotations

import itertools
import math
import os
import random
import time

from tasks import flaky_sync, generate_report, process_order, send_email

BASE_RATE = float(os.environ.get("DEMO_RATE", "4"))  # tasks per second
BURST_EVERY = float(os.environ.get("DEMO_BURST_EVERY", "150"))  # seconds
BURST_LENGTH = float(os.environ.get("DEMO_BURST_LENGTH", "20"))
BURST_RATE = float(os.environ.get("DEMO_BURST_RATE", "25"))


def rate_at(elapsed: float) -> float:
    wave = BASE_RATE * (1 + 0.5 * math.sin(elapsed / 40))
    burst = BURST_RATE if (elapsed % BURST_EVERY) < BURST_LENGTH else 0.0
    return wave + burst


def publish(counter: int) -> None:
    roll = random.random()
    if roll < 0.45:
        process_order.delay(counter, round(random.uniform(5, 500), 2))
    elif roll < 0.75:
        send_email.delay(f"user{counter}@example.com")
    elif roll < 0.92:
        flaky_sync.delay(counter)
    else:
        generate_report.delay(counter, rows=random.choice([100, 1000, 50_000]))


def main() -> None:
    started = time.monotonic()
    print(f"producing ~{BASE_RATE}/s with bursts of {BURST_RATE}/s every {BURST_EVERY:.0f}s")
    for counter in itertools.count(1):
        publish(counter)
        rate = rate_at(time.monotonic() - started)
        time.sleep(random.expovariate(rate))


if __name__ == "__main__":
    main()
