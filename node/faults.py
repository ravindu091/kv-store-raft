"""Runtime fault injection state holder (M3).

Day 1 skeleton: stores FaultConfig and exposes skewed wall time via ``now()``.
Day 5 wires full transport-layer blocking, delay, and packet drop enforcement.
"""

from __future__ import annotations

import threading
import time
from typing import Any


class Faults:
    """Thread-safe container for injected network and clock faults."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._blocked_peers: set[str] = set()
        self._delay_ms: int = 0
        self._drop_rate: float = 0.0
        self._clock_offset_s: float = 0.0

    def set(self, config: Any) -> None:
        """Apply a proto FaultConfig (or mapping/object with matching fields)."""
        with self._lock:
            self._blocked_peers = set(config.blocked_peers)
            self._delay_ms = max(0, int(config.delay_ms))
            self._drop_rate = max(0.0, min(1.0, float(config.drop_rate)))
            self._clock_offset_s = float(config.clock_offset_s)

    def now(self) -> float:
        """Return skewed wall clock timestamp (never used for Raft timers)."""
        with self._lock:
            offset = self._clock_offset_s
        return time.time() + offset

    @property
    def offset_s(self) -> float:
        with self._lock:
            return self._clock_offset_s

    @property
    def delay_ms(self) -> int:
        with self._lock:
            return self._delay_ms

    @property
    def drop_rate(self) -> float:
        with self._lock:
            return self._drop_rate

    def is_blocked(self, peer_id: str) -> bool:
        with self._lock:
            return peer_id in self._blocked_peers

    def clear(self) -> None:
        """Reset all injected faults back to normal operation."""
        with self._lock:
            self._blocked_peers.clear()
            self._delay_ms = 0
            self._drop_rate = 0.0
            self._clock_offset_s = 0.0

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "blocked_peers": sorted(self._blocked_peers),
                "delay_ms": self._delay_ms,
                "drop_rate": self._drop_rate,
                "clock_offset_s": self._clock_offset_s,
            }
