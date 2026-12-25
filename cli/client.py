"""Client library with leader redirect, retries, and idempotency (M4)."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Mapping

import grpc

from node.clock import LamportClock
from node.config import DEFAULT_CLIENT_NODES
from proto import kv_pb2, kv_pb2_grpc


@dataclass(frozen=True)
class Observation:
    client_id: str
    seq: int
    op: str
    key: str
    node_id: str
    ok: bool
    value: str
    error: str
    leader_id: str
    latency_ms: float
    wall_time: float
    mono_time: float
    lamport: int
    attempt: int
    stale: bool = False


class KVClient:
    """Async gRPC KV client enforcing one-in-flight `(client_id, seq)` retries."""

    def __init__(
        self,
        nodes: Mapping[str, str] | None = None,
        client_id: str = "c1",
        rpc_timeout_s: float = 1.0,
        max_retries: int = 20,
        retry_backoff_s: float = 0.08,
    ) -> None:
        self.nodes: dict[str, str] = dict(nodes or DEFAULT_CLIENT_NODES)
        self.node_ids: list[str] = list(sorted(self.nodes))
        self.client_id = client_id
        self.rpc_timeout_s = rpc_timeout_s
        self.max_retries = max_retries
        self.retry_backoff_s = retry_backoff_s
        self.clock = LamportClock()
        self.leader_hint: str | None = None
        self._seq = 0
        self.observations: list[Observation] = []

    def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _pick_node(self, attempt: int, explicit: str | None) -> str:
        if explicit is not None:
            return explicit
        if attempt == 0 and self.leader_hint in self.nodes:
            return self.leader_hint
        if self.leader_hint in self.nodes and attempt % 2 == 0:
            return self.leader_hint
        return self.node_ids[attempt % len(self.node_ids)]

    async def execute(
        self,
        cmd: kv_pb2.Command,
        target_node: str | None = None,
    ) -> kv_pb2.Result:
        """Send a command, retrying with the SAME (client_id, seq) until decided.

        For `GET --stale`, sends directly to the chosen node without redirecting.
        """
        req = kv_pb2.Command()
        req.CopyFrom(cmd)
        if not req.client_id:
            req.client_id = self.client_id
        if req.seq == 0:
            req.seq = self.next_seq()

        is_stale_get = req.op.upper() == "GET" and bool(req.stale)
        attempts = 1 if is_stale_get else self.max_retries
        last_res = kv_pb2.Result(ok=False, error="TIMEOUT", lamport=self.clock.value)

        for attempt in range(attempts):
            node_id = self._pick_node(attempt, target_node if is_stale_get else None)
            addr = self.nodes[node_id]
            req.lamport = self.clock.tick()

            t0 = time.monotonic()
            try:
                async with grpc.aio.insecure_channel(addr) as ch:
                    stub = kv_pb2_grpc.KVStub(ch)
                    res = await stub.Execute(req, timeout=self.rpc_timeout_s)
            except (grpc.aio.AioRpcError, asyncio.TimeoutError):
                res = kv_pb2.Result(ok=False, error="TIMEOUT", lamport=self.clock.value)
            except Exception:
                res = kv_pb2.Result(ok=False, error="TIMEOUT", lamport=self.clock.value)

            t1 = time.monotonic()
            latency_ms = (t1 - t0) * 1000.0
            if res.lamport > 0:
                self.clock.update(res.lamport)
            if res.leader_id in self.nodes:
                self.leader_hint = res.leader_id

            self.observations.append(
                Observation(
                    client_id=req.client_id,
                    seq=int(req.seq),
                    op=req.op,
                    key=req.key,
                    node_id=node_id,
                    ok=res.ok,
                    value=res.value,
                    error=res.error,
                    leader_id=res.leader_id,
                    latency_ms=round(latency_ms, 3),
                    wall_time=time.time(),
                    mono_time=t1,
                    lamport=int(res.lamport),
                    attempt=attempt + 1,
                    stale=is_stale_get,
                )
            )
            last_res = res

            if is_stale_get:
                return res

            # Decided results (success or application-level errors) stop retries.
            if res.ok or res.error in ("CAS_MISMATCH", "NOT_FOUND", "UNKNOWN_OP"):
                return res

            if res.error == "NOT_LEADER":
                # If follower gave a valid leader hint that differs from node_id,
                # retry immediately against the hint on the next iteration.
                if res.leader_id in self.nodes and res.leader_id != node_id:
                    target_node = None
                    self.leader_hint = res.leader_id
                    await asyncio.sleep(0.01)
                    continue
                self.leader_hint = None

            if res.error == "TIMEOUT":
                # Outcome is UNKNOWN — keep same (client_id, seq) and try another node.
                if self.leader_hint == node_id:
                    self.leader_hint = None

            await asyncio.sleep(self.retry_backoff_s)

        return last_res

    async def put(self, key: str, value: str) -> kv_pb2.Result:
        return await self.execute(kv_pb2.Command(op="PUT", key=key, value=value))

    async def get(self, key: str, stale: bool = False, node: str | None = None) -> kv_pb2.Result:
        return await self.execute(
            kv_pb2.Command(op="GET", key=key, stale=stale),
            target_node=node,
        )

    async def cas(self, key: str, expected: str, value: str) -> kv_pb2.Result:
        return await self.execute(
            kv_pb2.Command(op="CAS", key=key, expected=expected, value=value)
        )
