"""Structured JSON event log recording both Lamport and wall clocks (M1)."""

from __future__ import annotations

import json
import sys
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any, Callable

from node.clock import LamportClock


class EventLog:
    """Bounded in-memory event log serving Admin.GetEvents and offline analysis."""

    def __init__(
        self,
        node_id: str,
        clock: LamportClock,
        time_fn: Callable[[], float] = time.time,
        offset_fn: Callable[[], float] = lambda: 0.0,
        max_events: int = 5000,
        log_path: str | Path | None = None,
        echo_stdout: bool = False,
    ) -> None:
        self.node_id = node_id
        self.clock = clock
        self._time_fn = time_fn
        self._offset_fn = offset_fn
        self._max_events = max_events
        self._buffer: deque[tuple[int, str]] = deque(maxlen=max_events)
        self._seq = 0
        self._lock = threading.Lock()
        self._echo_stdout = echo_stdout
        self._log_path = Path(log_path) if log_path else None
        if self._log_path is not None:
            self._log_path.parent.mkdir(parents=True, exist_ok=True)

    def emit(
        self,
        kind: str,
        lamport: int | None = None,
        tick: bool = False,
        **data: Any,
    ) -> dict[str, Any]:
        """Record a structured event with both Lamport time and wall clock."""
        if lamport is None:
            ts = self.clock.tick() if tick else self.clock.value
        else:
            ts = int(lamport)

        with self._lock:
            self._seq += 1
            seq = self._seq
            event: dict[str, Any] = {
                "seq": seq,
                "node_id": self.node_id,
                "kind": kind,
                "lamport": ts,
                "wall_time": round(self._time_fn(), 6),
                "mono_time": round(time.monotonic(), 6),
                "clock_offset_s": round(float(self._offset_fn()), 6),
                **data,
            }
            line = json.dumps(event, sort_keys=True, separators=(",", ":"))
            self._buffer.append((seq, line))
            if self._log_path is not None:
                with self._log_path.open("a", encoding="utf-8") as f:
                    f.write(line + "\n")

        if self._echo_stdout:
            print(line, file=sys.stdout, flush=True)
        return event

    def since(self, after: int = 0) -> tuple[list[str], int]:
        """Return (json_lines, last_seq) for events with seq > after."""
        with self._lock:
            lines = [line for seq, line in self._buffer if seq > after]
            last = self._seq
        return lines, last

    @property
    def last_seq(self) -> int:
        with self._lock:
            return self._seq

    @staticmethod
    def sort_total_order(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Sort events across nodes by total Lamport order (lamport, node_id, seq)."""
        return sorted(
            events,
            key=lambda e: (int(e["lamport"]), str(e["node_id"]), int(e.get("seq", 0))),
        )
