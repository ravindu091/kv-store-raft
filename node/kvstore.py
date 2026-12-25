"""Replicated key-value state machine with idempotency and CAS (M4)."""

from __future__ import annotations

import json
import threading
from typing import Any

from proto import kv_pb2


class KVStore:
    """Deterministic key-value state machine applied strictly in Raft log order.

    Duplicate suppression rule: each client sends one request at a time with a
    unique ``(client_id, seq)``. Retrying with the same pair returns the cached
    Result without re-executing the mutation.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._data: dict[str, str] = {}
        self._dedup: dict[str, tuple[int, kv_pb2.Result]] = {}
        self._history: dict[tuple[str, int], kv_pb2.Result] = {}

    @staticmethod
    def _clone_result(res: kv_pb2.Result) -> kv_pb2.Result:
        out = kv_pb2.Result()
        out.CopyFrom(res)
        return out

    def apply(self, cmd: kv_pb2.Command) -> kv_pb2.Result:
        """Apply a committed Command once and return its Result."""
        op = cmd.op.upper()
        if op == "NOOP":
            return kv_pb2.Result(ok=True)

        dedup_key = (cmd.client_id, int(cmd.seq)) if cmd.client_id and cmd.seq > 0 else None

        with self._lock:
            if dedup_key is not None and dedup_key in self._history:
                return self._clone_result(self._history[dedup_key])

            if op == "LIST":
                # A committed read returns a consistent snapshot of all keys.
                res = kv_pb2.Result(ok=True, value=json.dumps(self._data, sort_keys=True))
            elif op == "PUT":
                self._data[cmd.key] = cmd.value
                res = kv_pb2.Result(ok=True, value=cmd.value)
            elif op == "GET":
                if cmd.key in self._data:
                    res = kv_pb2.Result(ok=True, value=self._data[cmd.key])
                else:
                    res = kv_pb2.Result(ok=False, error="NOT_FOUND")
            elif op == "CAS":
                current = self._data.get(cmd.key)
                if cmd.expected == "" and current is None:
                    # Create-if-absent semantics when expected is empty and key missing.
                    self._data[cmd.key] = cmd.value
                    res = kv_pb2.Result(ok=True, value=cmd.value)
                elif current == cmd.expected:
                    self._data[cmd.key] = cmd.value
                    res = kv_pb2.Result(ok=True, value=cmd.value)
                else:
                    res = kv_pb2.Result(
                        ok=False,
                        value="" if current is None else current,
                        error="CAS_MISMATCH",
                    )
            else:
                res = kv_pb2.Result(ok=False, error="UNKNOWN_OP")

            if dedup_key is not None:
                self._history[dedup_key] = self._clone_result(res)
                self._dedup[cmd.client_id] = (int(cmd.seq), self._clone_result(res))
            return self._clone_result(res)

    def read(self, key: str) -> kv_pb2.Result:
        """Stale local read directly from this node's store (bypasses Raft)."""
        with self._lock:
            if key in self._data:
                return kv_pb2.Result(ok=True, value=self._data[key])
            return kv_pb2.Result(ok=False, error="NOT_FOUND")

    def snapshot(self) -> dict[str, Any]:
        """Return a shallow copy of stored key-value pairs for verification."""
        with self._lock:
            return dict(self._data)
