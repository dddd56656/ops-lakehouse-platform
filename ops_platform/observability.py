"""Resilience, W3C Trace Context, and Prometheus observability primitives (pure stdlib).

Includes:
- Thread-safe Token-Bucket Rate Limiter
- Thread-safe Circuit Breaker (`CLOSED -> OPEN -> HALF_OPEN -> CLOSED`)
- W3C `traceparent` parser / generator (`00-<32hex>-<16hex>-01`)
- Thread-safe Prometheus text exposition 0.0.4 Metrics Registry (counters, gauges, histograms)
"""

from __future__ import annotations

from collections import defaultdict
import re
import secrets
import threading
import time
from typing import Any, Callable

TRACEPARENT_RE = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def generate_trace_id() -> str:
    return secrets.token_hex(16)


def generate_span_id() -> str:
    return secrets.token_hex(8)


def parse_traceparent(header_value: str | None) -> tuple[str, str]:
    """Parse incoming W3C `traceparent` header or mint a fresh `(trace_id, span_id)` pair."""
    if header_value:
        match = TRACEPARENT_RE.match(header_value.strip().lower())
        if match and match.group(1) != "0" * 32 and match.group(2) != "0" * 16:
            return match.group(1), match.group(2)
    return generate_trace_id(), generate_span_id()


def format_traceparent(trace_id: str, span_id: str | None = None) -> str:
    tid = trace_id if len(trace_id) == 32 else generate_trace_id()
    sid = span_id if (span_id and len(span_id) == 16) else generate_span_id()
    return f"00-{tid}-{sid}-01"


class TokenBucketRateLimiter:
    """Thread-safe per-key token-bucket rate limiter."""

    def __init__(
        self,
        rate_per_sec: float = 50.0,
        burst: int = 120,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if rate_per_sec <= 0 or burst < 1:
            raise ValueError("rate_per_sec must be > 0 and burst >= 1")
        self.rate = float(rate_per_sec)
        self.burst = float(burst)
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[float, float]] = {}  # key -> (tokens, last_ts)

    def allow(self, key: str, cost: float = 1.0) -> tuple[bool, float]:
        """Return `(allowed, retry_after_seconds)`."""
        now = self._clock()
        with self._lock:
            tokens, last_ts = self._buckets.get(key, (self.burst, now))
            elapsed = max(0.0, now - last_ts)
            tokens = min(self.burst, tokens + elapsed * self.rate)
            if tokens >= cost:
                self._buckets[key] = (tokens - cost, now)
                return True, 0.0
            deficit = cost - tokens
            retry_after = deficit / self.rate
            self._buckets[key] = (tokens, now)
            return False, round(retry_after, 3)

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()


class CircuitBreakerOpenError(RuntimeError):
    """Raised when a call is rejected because the circuit breaker is OPEN."""


class CircuitBreaker:
    """Thread-safe circuit breaker (`CLOSED -> OPEN -> HALF_OPEN -> CLOSED`)."""

    def __init__(
        self,
        name: str = "downstream",
        *,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 15.0,
        half_open_max_calls: int = 1,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self.failure_threshold = int(failure_threshold)
        self.recovery_timeout_s = float(recovery_timeout_s)
        self.half_open_max_calls = int(half_open_max_calls)
        self._clock = clock
        self._lock = threading.Lock()
        self._state = "CLOSED"
        self._consecutive_failures = 0
        self._opened_at = 0.0
        self._half_open_inflight = 0

    @property
    def state(self) -> str:
        with self._lock:
            if self._state == "OPEN" and (self._clock() - self._opened_at) >= self.recovery_timeout_s:
                self._state = "HALF_OPEN"
                self._half_open_inflight = 0
            return self._state

    def state_numeric(self) -> int:
        return {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}[self.state]

    def before_call(self) -> None:
        with self._lock:
            now = self._clock()
            if self._state == "OPEN":
                if now - self._opened_at >= self.recovery_timeout_s:
                    self._state = "HALF_OPEN"
                    self._half_open_inflight = 0
                else:
                    raise CircuitBreakerOpenError(f"Circuit breaker '{self.name}' is OPEN")
            if self._state == "HALF_OPEN":
                if self._half_open_inflight >= self.half_open_max_calls:
                    raise CircuitBreakerOpenError(f"Circuit breaker '{self.name}' HALF_OPEN probe in flight")
                self._half_open_inflight += 1

    def record_success(self) -> None:
        with self._lock:
            self._consecutive_failures = 0
            self._half_open_inflight = 0
            self._state = "CLOSED"

    def record_failure(self) -> None:
        with self._lock:
            self._half_open_inflight = 0
            self._consecutive_failures += 1
            if self._state == "HALF_OPEN" or self._consecutive_failures >= self.failure_threshold:
                self._state = "OPEN"
                self._opened_at = self._clock()

    def call(self, fn: Callable[[], Any]) -> Any:
        self.before_call()
        try:
            result = fn()
        except Exception:
            self.record_failure()
            raise
        self.record_success()
        return result


def _esc_label(val: str) -> str:
    return val.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _fmt_labels(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{_esc_label(v)}"' for k, v in labels)
    return "{" + inner + "}"


class MetricsRegistry:
    """Minimal thread-safe Prometheus 0.0.4 text exposition registry."""

    DEFAULT_BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5)

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(dict)
        self._gauges: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(dict)
        self._histograms: dict[str, dict[tuple[tuple[str, str], ...], dict[str, Any]]] = defaultdict(dict)
        self._help: dict[str, str] = {}
        self._type: dict[str, str] = {}

    def register(self, name: str, metric_type: str, help_text: str) -> None:
        with self._lock:
            self._type[name] = metric_type
            self._help[name] = help_text

    def inc_counter(self, name: str, value: float = 1.0, labels: dict[str, str] | None = None) -> None:
        key = tuple(sorted((labels or {}).items()))
        with self._lock:
            self._type.setdefault(name, "counter")
            self._counters[name][key] = self._counters[name].get(key, 0.0) + float(value)

    def set_gauge(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        key = tuple(sorted((labels or {}).items()))
        with self._lock:
            self._type.setdefault(name, "gauge")
            self._gauges[name][key] = float(value)

    def observe_histogram(
        self,
        name: str,
        value: float,
        labels: dict[str, str] | None = None,
        buckets: tuple[float, ...] = DEFAULT_BUCKETS,
    ) -> None:
        key = tuple(sorted((labels or {}).items()))
        with self._lock:
            self._type.setdefault(name, "histogram")
            bucket_state = self._histograms[name].get(key)
            if bucket_state is None:
                bucket_state = {
                    "buckets": list(buckets),
                    "counts": [0 for _ in buckets],
                    "sum": 0.0,
                    "count": 0,
                }
                self._histograms[name][key] = bucket_state
            bucket_state["count"] += 1
            bucket_state["sum"] += float(value)
            for idx, upper in enumerate(bucket_state["buckets"]):
                if value <= upper:
                    bucket_state["counts"][idx] += 1

    def render_prometheus(self) -> str:
        lines: list[str] = []
        with self._lock:
            all_names = sorted(set(self._counters) | set(self._gauges) | set(self._histograms))
            for name in all_names:
                mtype = self._type.get(name, "untyped")
                help_txt = self._help.get(name, f"Metric {name}")
                lines.append(f"# HELP {name} {help_txt}")
                lines.append(f"# TYPE {name} {mtype}")
                if name in self._counters:
                    for key, val in sorted(self._counters[name].items()):
                        lines.append(f"{name}{_fmt_labels(key)} {val}")
                if name in self._gauges:
                    for key, val in sorted(self._gauges[name].items()):
                        lines.append(f"{name}{_fmt_labels(key)} {val}")
                if name in self._histograms:
                    for key, state in sorted(self._histograms[name].items()):
                        for upper, cnt in zip(state["buckets"], state["counts"]):
                            b_labels = tuple(sorted((*key, ("le", str(upper)))))
                            lines.append(f"{name}_bucket{_fmt_labels(b_labels)} {cnt}")
                        inf_labels = tuple(sorted((*key, ("le", "+Inf"))))
                        lines.append(f"{name}_bucket{_fmt_labels(inf_labels)} {state['count']}")
                        lines.append(f"{name}_sum{_fmt_labels(key)} {state['sum']:.6f}")
                        lines.append(f"{name}_count{_fmt_labels(key)} {state['count']}")
        return "\n".join(lines) + "\n"
