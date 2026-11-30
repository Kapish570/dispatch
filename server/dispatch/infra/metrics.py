"""Метрики запитів: Prometheus (гістограма за маршрутом) і знімок JSON (перцентилі, черга, відмови).

Middleware записує кожен запит. Значення, які знає лише застосунок (довжина черги, відхилені),
реєструються так: `gauge("queue_length", lambda: queue.qsize())`.
/health і /metrics не входять у перцентилі затримки: під навантаженням вони приховали б
затримку справжніх запитів.
"""

import statistics
import threading
import time
from collections import Counter, deque
from collections.abc import Callable

BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
WINDOW = 2000  # останні N затримок: перцентилі відображають поточне навантаження
SERVICE_ROUTES = {"/health", "/ready", "/metrics", "/metrics/prom"}

_lock = threading.Lock()
_requests: Counter[tuple[str, str, int]] = Counter()
_buckets: Counter[tuple[str, float]] = Counter()
_sum: Counter[str] = Counter()
_count: Counter[str] = Counter()
_latencies_ms: deque[float] = deque(maxlen=WINDOW)
_statuses: Counter[int] = Counter()
_in_flight = 0
_gauges: dict[str, Callable[[], float | int | None]] = {}
_started = time.time()


def gauge(name: str, read: Callable[[], float | int | None]) -> None:
    _gauges[name] = read


def request_started() -> None:
    global _in_flight
    with _lock:
        _in_flight += 1


def request_finished(method: str, route: str, status: int, seconds: float) -> None:
    global _in_flight
    with _lock:
        _in_flight -= 1
        _requests[(method, route, status)] += 1
        _statuses[status] += 1
        _sum[route] += seconds
        _count[route] += 1
        for bound in BUCKETS:
            if seconds <= bound:
                _buckets[(route, bound)] += 1
        if route not in SERVICE_ROUTES:
            _latencies_ms.append(seconds * 1000)


def _percentile(values: list[float], q: int) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return round(values[0], 1)
    return round(statistics.quantiles(values, n=100, method="inclusive")[q - 1], 1)


def snapshot() -> dict[str, object]:
    with _lock:
        values = list(_latencies_ms)
        statuses = {str(code): count for code, count in sorted(_statuses.items())}
        in_flight = _in_flight
    return {
        "uptime_s": round(time.time() - _started, 1),
        "latency_ms": {"p50": _percentile(values, 50), "p95": _percentile(values, 95), "p99": _percentile(values, 99)},
        "http_in_flight": in_flight,
        "responses": statuses,
        **{name: read() for name, read in _gauges.items()},
    }


def _label(value: object) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"')


def prometheus() -> str:
    lines = ["# TYPE http_requests_total counter"]
    with _lock:
        for (method, route, status), n in sorted(_requests.items()):
            lines.append(f'http_requests_total{{method="{method}",route="{_label(route)}",status="{status}"}} {n}')
        lines.append("# TYPE http_request_duration_seconds histogram")
        for route in sorted(_count):
            r = _label(route)
            for bound in BUCKETS:
                lines.append(
                    f'http_request_duration_seconds_bucket{{route="{r}",le="{bound}"}} {_buckets[(route, bound)]}'
                )
            lines.append(f'http_request_duration_seconds_bucket{{route="{r}",le="+Inf"}} {_count[route]}')
            lines.append(f'http_request_duration_seconds_sum{{route="{r}"}} {_sum[route]:.6f}')
            lines.append(f'http_request_duration_seconds_count{{route="{r}"}} {_count[route]}')
    snap = snapshot()
    lines.append(f"http_in_flight {snap['http_in_flight']}")
    for name in _gauges:
        value = snap.get(name)
        if isinstance(value, int | float):
            lines.append(f"{name} {value}")
    return "\n".join(lines) + "\n"
