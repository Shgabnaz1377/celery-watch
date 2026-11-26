"""Alert rules, their evaluation (with pending/clearing hysteresis) and webhook delivery.

Each rule moves through a small state machine::

    ok --breach--> pending --breach held for_seconds--> firing
    pending --clear--> ok                                (flap suppressed, nothing sent)
    firing --clear--> resolving --clear held clear_for_seconds--> ok (resolved sent)
    resolving --breach--> firing                         (nothing sent)

Only ``pending -> firing`` and ``resolving/firing -> ok`` produce notifications.
"""

from __future__ import annotations

import fnmatch
import logging
import tomllib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger(__name__)

KINDS = ("queue_length", "failure_rate", "worker_missing")
SEVERITIES = ("info", "warning", "critical")


@dataclass(frozen=True, slots=True)
class AlertRule:
    name: str
    kind: str
    threshold: float = 0.0
    for_seconds: float = 0.0
    clear_for_seconds: float = 0.0
    severity: str = "warning"
    queue: str | None = None
    window_seconds: float = 300.0
    min_samples: int = 10
    worker: str = "*"
    min_count: int = 1

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("alert rule needs a name")
        if self.kind not in KINDS:
            raise ValueError(f"rule {self.name!r}: kind must be one of {KINDS}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"rule {self.name!r}: severity must be one of {SEVERITIES}")
        if self.for_seconds < 0 or self.clear_for_seconds < 0:
            raise ValueError(f"rule {self.name!r}: durations must be >= 0")
        if self.kind == "queue_length" and not self.queue:
            raise ValueError(f"rule {self.name!r}: queue_length rules need 'queue'")
        if self.kind == "failure_rate":
            if not 0 < self.threshold <= 100:
                raise ValueError(f"rule {self.name!r}: threshold is a percentage in (0, 100]")
            if self.window_seconds <= 0:
                raise ValueError(f"rule {self.name!r}: window_seconds must be > 0")
        if self.kind == "worker_missing" and self.min_count < 1:
            raise ValueError(f"rule {self.name!r}: min_count must be >= 1")

    def describe(self) -> str:
        if self.kind == "queue_length":
            cond = f"queue {self.queue} > {self.threshold:g}"
        elif self.kind == "failure_rate":
            cond = f"failure rate > {self.threshold:g}% over {self.window_seconds:g}s"
        else:
            cond = f"fewer than {self.min_count} online worker(s) matching {self.worker!r}"
        if self.for_seconds:
            cond += f" for {self.for_seconds:g}s"
        return cond


_RULE_FIELDS = set(AlertRule.__dataclass_fields__)


def parse_rules(data: Mapping[str, Any]) -> list[AlertRule]:
    """Build rules from a parsed config mapping: ``{"rule": [{...}, ...]}``."""
    raw_rules = data.get("rule", [])
    if not isinstance(raw_rules, list):
        raise ValueError("'rule' must be an array of tables ([[rule]])")
    rules = []
    for index, raw in enumerate(raw_rules):
        if not isinstance(raw, Mapping):
            raise ValueError(f"rule #{index} must be a table")
        unknown = set(raw) - _RULE_FIELDS
        if unknown:
            raise ValueError(f"rule #{index}: unknown keys {sorted(unknown)}")
        rules.append(AlertRule(**raw))
    names = [r.name for r in rules]
    duplicates = {n for n in names if names.count(n) > 1}
    if duplicates:
        raise ValueError(f"duplicate rule names: {sorted(duplicates)}")
    return rules


def load_config(path: str | Path) -> tuple[list[AlertRule], str | None]:
    """Read a TOML alert file. Returns ``(rules, webhook_url)``."""
    with open(path, "rb") as fh:
        data = tomllib.load(fh)
    webhook = data.get("webhook", {})
    url = webhook.get("url") if isinstance(webhook, Mapping) else None
    return parse_rules(data), url


@dataclass(frozen=True, slots=True)
class AlertContext:
    """Read-only view of the cluster used to evaluate rules."""

    queue_lengths: Mapping[str, int]
    online_workers: Sequence[str]
    outcome_counts: Callable[[float], Mapping[str, int]]


@dataclass(frozen=True, slots=True)
class Measurement:
    breached: bool
    value: float | None
    message: str


def measure(rule: AlertRule, ctx: AlertContext) -> Measurement:
    if rule.kind == "queue_length":
        length = ctx.queue_lengths.get(rule.queue or "")
        if length is None:
            return Measurement(False, None, f"queue {rule.queue} not sampled")
        return Measurement(
            length > rule.threshold, float(length), f"queue {rule.queue} has {length} messages"
        )
    if rule.kind == "failure_rate":
        counts = ctx.outcome_counts(rule.window_seconds)
        finished = counts.get("succeeded", 0) + counts.get("failed", 0)
        if finished < rule.min_samples:
            return Measurement(
                False, None, f"only {finished} finished task(s), need {rule.min_samples}"
            )
        rate = 100.0 * counts.get("failed", 0) / finished
        return Measurement(
            rate > rule.threshold,
            round(rate, 2),
            f"{rate:.1f}% of {finished} tasks failed in the last {rule.window_seconds:g}s",
        )
    matching = [h for h in ctx.online_workers if fnmatch.fnmatchcase(h, rule.worker)]
    return Measurement(
        len(matching) < rule.min_count,
        float(len(matching)),
        f"{len(matching)} online worker(s) match {rule.worker!r} (need {rule.min_count})",
    )


@dataclass(slots=True)
class RuleState:
    status: str = "ok"  # ok | pending | firing | resolving
    since: float | None = None
    value: float | None = None
    message: str = ""
    fired_at: float | None = None
    last_evaluated: float | None = None


@dataclass(frozen=True, slots=True)
class Transition:
    rule: str
    status: str  # firing | resolved
    severity: str
    value: float | None
    message: str
    at: float

    def to_payload(self) -> dict:
        return {
            "source": "celery-watch",
            "rule": self.rule,
            "status": self.status,
            "severity": self.severity,
            "value": self.value,
            "message": self.message,
            "at": datetime.fromtimestamp(self.at, tz=UTC).isoformat(),
        }


@dataclass
class AlertEvaluator:
    rules: Sequence[AlertRule]
    states: dict[str, RuleState] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for rule in self.rules:
            self.states.setdefault(rule.name, RuleState())

    def evaluate(self, now: float, ctx: AlertContext) -> list[Transition]:
        transitions = []
        for rule in self.rules:
            transition = self._step(rule, self.states[rule.name], measure(rule, ctx), now)
            if transition is not None:
                transitions.append(transition)
        return transitions

    @staticmethod
    def _step(rule: AlertRule, st: RuleState, m: Measurement, now: float) -> Transition | None:
        st.value, st.message, st.last_evaluated = m.value, m.message, now

        def fire() -> Transition:
            st.status, st.since, st.fired_at = "firing", now, now
            return Transition(rule.name, "firing", rule.severity, m.value, m.message, now)

        def resolve() -> Transition:
            st.status, st.since, st.fired_at = "ok", now, None
            return Transition(rule.name, "resolved", rule.severity, m.value, m.message, now)

        if m.breached:
            if st.status == "ok":
                st.status, st.since = "pending", now
                return fire() if rule.for_seconds == 0 else None
            if st.status == "pending":
                assert st.since is not None
                return fire() if now - st.since >= rule.for_seconds else None
            if st.status == "resolving":
                st.status, st.since = "firing", st.fired_at
            return None

        if st.status == "pending":
            st.status, st.since = "ok", now
        elif st.status == "firing":
            if rule.clear_for_seconds == 0:
                return resolve()
            st.status, st.since = "resolving", now
        elif st.status == "resolving":
            assert st.since is not None
            if now - st.since >= rule.clear_for_seconds:
                return resolve()
        return None

    def status(self) -> list[dict]:
        out = []
        for rule in self.rules:
            st = self.states[rule.name]
            out.append(
                {
                    "name": rule.name,
                    "kind": rule.kind,
                    "severity": rule.severity,
                    "condition": rule.describe(),
                    "status": st.status,
                    "since": st.since,
                    "fired_at": st.fired_at,
                    "value": st.value,
                    "message": st.message,
                }
            )
        return out


class WebhookNotifier:
    """POSTs each transition as JSON. Failures are logged and counted, never raised."""

    def __init__(
        self,
        url: str,
        *,
        timeout: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.url = url
        self.timeout = timeout
        self._transport = transport
        self.sent = 0
        self.failed = 0
        self.last_error: str | None = None

    async def send(self, transition: Transition) -> bool:
        try:
            async with httpx.AsyncClient(timeout=self.timeout, transport=self._transport) as client:
                response = await client.post(self.url, json=transition.to_payload())
                response.raise_for_status()
        except httpx.HTTPError as exc:
            self.failed += 1
            self.last_error = f"{type(exc).__name__}: {exc}"
            log.warning("webhook delivery for %s failed: %s", transition.rule, self.last_error)
            return False
        self.sent += 1
        return True

    def status(self) -> dict:
        return {
            "url": self.url,
            "sent": self.sent,
            "failed": self.failed,
            "last_error": self.last_error,
        }
