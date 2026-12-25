"""Lamport logical clock for causal event ordering across nodes (M1)."""

from __future__ import annotations

import threading


class LamportClock:
    """Thread-safe Lamport clock implementing the happens-before rules.

    Rules:
    - Before a local event or sending a message: ``tick()`` -> L = L + 1.
    - Upon receiving a message with timestamp ``received``:
      ``update(received)`` -> L = max(L, received) + 1.

    Total ordering tie-breaker across nodes: ``(lamport, node_id)``.
    Note: ``L(a) < L(b)`` does NOT imply ``a -> b`` (limitation vs vector clocks).
    """

    def __init__(self, initial: int = 0) -> None:
        if initial < 0:
            raise ValueError("Lamport clock cannot be negative")
        self._time = int(initial)
        self._lock = threading.Lock()

    @property
    def value(self) -> int:
        with self._lock:
            return self._time

    def tick(self) -> int:
        """Increment clock for a local event or outbound RPC send."""
        with self._lock:
            self._time += 1
            return self._time

    def update(self, received: int) -> int:
        """Advance clock on receiving a remote timestamp."""
        with self._lock:
            self._time = max(self._time, int(received)) + 1
            return self._time

    def key(self, node_id: str) -> tuple[int, str]:
        """Return total-order sort key ``(lamport, node_id)``."""
        return (self.value, node_id)
