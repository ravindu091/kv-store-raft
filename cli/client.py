"""Client library for communicating with the Raft KV cluster (M4).

Day 1 skeleton: sends a Command over gRPC and logs observations.
Leader redirect, retries, and duplicate-suppression sequencing land on Day 4.
"""

from __future__ import annotations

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
    lamport: int


class KVClient:
    """Async gRPC KV client skeleton."""

    def __init__(
        self,
        nodes: Mapping[str, str] | None = None,
        client_id: str = "c1",
        rpc_timeout_s: float = 0.5,
    ) -> None:
        self.nodes: dict[str, str] = dict(nodes or DEFAULT_CLIENT_NODES)
        self.client_id = client_id
        self.rpc_timeout_s = rpc_timeout_s
        self.clock = LamportClock()
        self.leader_hint: str | None = None
        self._seq = 0
        self.observations: list[Observation] = []

    def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    async def execute(
        self,
        cmd: kv_pb2.Command,
        target_node: str | None = None,
    ) -> kv_pb2.Result:
        node_id = target_node or self.leader_hint or next(iter(self.nodes))
        addr = self.nodes[node_id]
        if not cmd.client_id:
            cmd.client_id = self.client_id
        if cmd.seq == 0:
            cmd.seq = self.next_seq()
        cmd.lamport = self.clock.tick()

        t0 = time.monotonic()
        try:
            async with grpc.aio.insecure_channel(addr) as ch:
                stub = kv_pb2_grpc.KVStub(ch)
                res = await stub.Execute(cmd, timeout=self.rpc_timeout_s)
        except grpc.aio.AioRpcError:
            res = kv_pb2.Result(ok=False, error="TIMEOUT", lamport=self.clock.value)
        latency_ms = (time.monotonic() - t0) * 1000.0
        self.clock.update(res.lamport)
        if res.leader_id in self.nodes:
            self.leader_hint = res.leader_id

        self.observations.append(
            Observation(
                client_id=cmd.client_id,
                seq=cmd.seq,
                op=cmd.op,
                key=cmd.key,
                node_id=node_id,
                ok=res.ok,
                value=res.value,
                error=res.error,
                leader_id=res.leader_id,
                latency_ms=round(latency_ms, 3),
                wall_time=time.time(),
                lamport=res.lamport,
            )
        )
        return res
