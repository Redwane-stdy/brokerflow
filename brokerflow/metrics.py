import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque


@dataclass
class MetricsSnapshot:
    broker: str
    total_published: int
    total_consumed: int
    lag: int
    throughput_pub: float    # msg/s over last window
    throughput_con: float
    latency_avg_ms: float
    latency_p99_ms: float
    latency_min_ms: float
    latency_max_ms: float
    uptime_s: float


class MetricsCollector:
    """Thread-safe (asyncio) in-memory metrics store."""

    def __init__(self, broker: str, window: int = 1000):
        self.broker = broker
        self._window = window
        self._latencies: Deque[float] = deque(maxlen=window)
        self._pub_timestamps: Deque[float] = deque(maxlen=window)
        self._con_timestamps: Deque[float] = deque(maxlen=window)
        self._total_published = 0
        self._total_consumed = 0
        self._start = time.time()

    def record_publish(self, latency_ms: float) -> None:
        self._latencies.append(latency_ms)
        self._pub_timestamps.append(time.time())
        self._total_published += 1

    def record_consume(self) -> None:
        self._con_timestamps.append(time.time())
        self._total_consumed += 1

    def snapshot(self) -> MetricsSnapshot:
        now = time.time()
        window_s = 5.0

        pub_recent = sum(1 for t in self._pub_timestamps if now - t <= window_s)
        con_recent = sum(1 for t in self._con_timestamps if now - t <= window_s)

        lats = list(self._latencies)
        sorted_lats = sorted(lats) if lats else [0.0]

        return MetricsSnapshot(
            broker=self.broker,
            total_published=self._total_published,
            total_consumed=self._total_consumed,
            lag=self._total_published - self._total_consumed,
            throughput_pub=pub_recent / window_s,
            throughput_con=con_recent / window_s,
            latency_avg_ms=sum(sorted_lats) / len(sorted_lats),
            latency_p99_ms=sorted_lats[int(len(sorted_lats) * 0.99)],
            latency_min_ms=sorted_lats[0],
            latency_max_ms=sorted_lats[-1],
            uptime_s=now - self._start,
        )

    def reset(self) -> None:
        self._latencies.clear()
        self._pub_timestamps.clear()
        self._con_timestamps.clear()
        self._total_published = 0
        self._total_consumed = 0
        self._start = time.time()