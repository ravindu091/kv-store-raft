"""Async gRPC peer transport with RPC deadlines and fault hooks (M3)."""

from __future__ import annotations

import asyncio
import random
from typing import Any

import grpc

from node.config import NodeConfig
from node.events import EventLog
from node.faults import Faults
from proto import kv_pb2, kv_pb2_grpc


class Transport:
    """Manages persistent grpc.aio channels to peers and applies fault injection."""

    def __init__(
        self,
        config: NodeConfig,
        faults: Faults,
        events: EventLog,
        rng: random.Random | None = None,
    ) -> None:
        self.config = config
        self.faults = faults
        self.events = events
        self._rng = rng or random.Random()
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._stubs: dict[str, kv_pb2_grpc.RaftStub] = {}
        self._timeout_s = max(0.05, config.rpc_timeout_ms / 1000.0)
        self._closed = False

    def _get_stub(self, peer_id: str) -> kv_pb2_grpc.RaftStub:
        stub = self._stubs.get(peer_id)
        if stub is not None:
            return stub
        addr = self.config.peers[peer_id]
        ch = grpc.aio.insecure_channel(addr)
        stub = kv_pb2_grpc.RaftStub(ch)
        self._channels[peer_id] = ch
        self._stubs[peer_id] = stub
        return stub

    async def call(self, peer_id: str, rpc: str, req: Any) -> Any | None:
        """Send RequestVote or AppendEntries to peer_id.

        Returns the proto reply, or None on fault/drop/timeout/RPC error.
        """
        if self._closed or peer_id not in self.config.peers:
            return None

        # Fault hooks (blocked peers, delay, random drop) enforced inside transport
        # so the host CLI can still inspect nodes in a minority partition.
        if self.faults.is_blocked(peer_id):
            self.events.emit("rpc_blocked", to=peer_id, rpc=rpc)
            return None

        delay_ms = self.faults.delay_ms
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)

        drop_rate = self.faults.drop_rate
        if drop_rate > 0.0 and self._rng.random() < drop_rate:
            self.events.emit("rpc_dropped", to=peer_id, rpc=rpc)
            return None

        stub = self._get_stub(peer_id)
        try:
            if rpc == "RequestVote":
                return await stub.RequestVote(req, timeout=self._timeout_s)
            if rpc == "AppendEntries":
                return await stub.AppendEntries(req, timeout=self._timeout_s)
            raise ValueError(f"Unknown Raft RPC: {rpc!r}")
        except (grpc.aio.AioRpcError, asyncio.TimeoutError):
            return None
        except Exception:
            return None

    async def close(self) -> None:
        self._closed = True
        channels = list(self._channels.values())
        self._channels.clear()
        self._stubs.clear()
        for ch in channels:
            try:
                await ch.close()
            except Exception:
                pass
