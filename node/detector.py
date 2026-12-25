"""Monotonic election timer, heartbeat loop, and peer failure tracking (M3).

All timers strictly use ``time.monotonic()`` so injected wall-clock skew cannot
trigger false elections or alter heartbeat cadence.
"""

from __future__ import annotations

import asyncio
import random
import time
from typing import Awaitable, Callable


class ElectionTimer:
    """Randomized election timeout detector using monotonic time."""

    def __init__(
        self,
        min_ms: int,
        max_ms: int,
        on_timeout: Callable[[], Awaitable[None]],
        rng: random.Random | None = None,
    ) -> None:
        self.min_s = min_ms / 1000.0
        self.max_s = max_ms / 1000.0
        self._on_timeout = on_timeout
        self._rng = rng or random.Random()
        self._deadline = self._next_deadline()
        self._task: asyncio.Task[None] | None = None
        self._stopped = False

    def _next_deadline(self) -> float:
        return time.monotonic() + self._rng.uniform(self.min_s, self.max_s)

    def reset(self) -> None:
        """Reset timeout upon valid leader contact, vote grant, or election start."""
        self._deadline = self._next_deadline()

    def start(self) -> None:
        self._stopped = False
        self.reset()
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stopped = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _run(self) -> None:
        while not self._stopped:
            remaining = self._deadline - time.monotonic()
            if remaining > 0:
                await asyncio.sleep(min(remaining, 0.05))
                continue
            # Deadline expired — pick a fresh deadline before running callback so
            # we never spin tightly even if start_election returns quickly.
            self.reset()
            try:
                await self._on_timeout()
            except asyncio.CancelledError:
                raise
            except Exception:
                # Keep timer alive if an individual election attempt errors out.
                pass


class HeartbeatLoop:
    """Periodic leader heartbeat / replication loop using monotonic time."""

    def __init__(
        self,
        interval_ms: int,
        on_tick: Callable[[], Awaitable[None]],
    ) -> None:
        self.interval_s = interval_ms / 1000.0
        self._on_tick = on_tick
        self._task: asyncio.Task[None] | None = None
        self._stopped = False

    def start(self) -> None:
        self._stopped = False
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stopped = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _run(self) -> None:
        next_at = time.monotonic() + self.interval_s
        while not self._stopped:
            remaining = next_at - time.monotonic()
            if remaining > 0:
                await asyncio.sleep(remaining)
            next_at = time.monotonic() + self.interval_s
            try:
                await self._on_tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                pass


class PeerDetector:
    """Tracks last successful contact per peer using monotonic timestamps."""

    def __init__(self, peer_ids: list[str], suspect_after_ms: int = 500) -> None:
        self._suspect_after_s = suspect_after_ms / 1000.0
        self._last_seen: dict[str, float | None] = {pid: None for pid in peer_ids}
        self._started_at = time.monotonic()

    def mark_alive(self, peer_id: str) -> None:
        if peer_id in self._last_seen:
            self._last_seen[peer_id] = time.monotonic()

    def mark_failed(self, peer_id: str) -> None:
        # Leave last_seen unchanged; age check transitions peer to suspected.
        _ = peer_id

    def status_map(self) -> dict[str, str]:
        now = time.monotonic()
        result: dict[str, str] = {}
        for pid, seen in self._last_seen.items():
            if seen is None:
                if now - self._started_at > self._suspect_after_s:
                    result[pid] = "suspected"
                else:
                    result[pid] = "unknown"
            elif now - seen <= self._suspect_after_s:
                result[pid] = "alive"
            else:
                result[pid] = "suspected"
        return result
