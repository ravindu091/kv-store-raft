"""Async gRPC server wiring Raft, KV, and Admin services on one node (M3).

Day 1 skeleton: boots a node serving Raft stubs, KV stub, and Admin RPCs.
"""

from __future__ import annotations

import asyncio
import signal
from pathlib import Path

import grpc

from node.clock import LamportClock
from node.config import NodeConfig
from node.detector import ElectionTimer, HeartbeatLoop, PeerDetector
from node.events import EventLog
from node.faults import Faults
from node.kv_service import KVService
from node.kvstore import KVStore
from node.raft import Raft
from node.storage import Storage
from node.transport import Transport
from proto import kv_pb2, kv_pb2_grpc


class RaftServicer(kv_pb2_grpc.RaftServicer):
    def __init__(self, raft: Raft) -> None:
        self._raft = raft

    async def RequestVote(
        self,
        request: kv_pb2.VoteRequest,
        context: grpc.aio.ServicerContext,
    ) -> kv_pb2.VoteReply:
        return self._raft.handle_vote(request)

    async def AppendEntries(
        self,
        request: kv_pb2.AppendRequest,
        context: grpc.aio.ServicerContext,
    ) -> kv_pb2.AppendReply:
        return self._raft.handle_append(request)


class AdminServicer(kv_pb2_grpc.AdminServicer):
    def __init__(self, raft: Raft, events: EventLog, faults: Faults) -> None:
        self._raft = raft
        self._events = events
        self._faults = faults

    async def GetStatus(
        self,
        request: kv_pb2.Empty,
        context: grpc.aio.ServicerContext,
    ) -> kv_pb2.Status:
        st = self._raft.status()
        return kv_pb2.Status(
            node_id=st["node_id"],
            role=st["role"],
            term=st["term"],
            leader_id=st["leader_id"],
            lamport=st["lamport"],
            last_log_index=st["last_log_index"],
            commit_index=st["commit_index"],
            last_applied=st["last_applied"],
            peers=st["peers"],
        )

    async def GetEvents(
        self,
        request: kv_pb2.EventsRequest,
        context: grpc.aio.ServicerContext,
    ) -> kv_pb2.EventsReply:
        lines, last = self._events.since(request.after)
        return kv_pb2.EventsReply(json_lines=lines, last=last)

    async def SetFault(
        self,
        request: kv_pb2.FaultConfig,
        context: grpc.aio.ServicerContext,
    ) -> kv_pb2.Empty:
        self._faults.set(request)
        self._events.emit("fault_set", tick=True, **self._faults.snapshot())
        return kv_pb2.Empty()


class NodeServer:
    """Encapsulates one node's lifecycle for standalone or embedded test execution."""

    def __init__(self, config: NodeConfig, echo_stdout: bool = True) -> None:
        self.config = config
        self.clock = LamportClock()
        self.faults = Faults()
        log_path = Path(config.data_dir) / "events.jsonl"
        self.events = EventLog(
            node_id=config.node_id,
            clock=self.clock,
            time_fn=self.faults.now,
            offset_fn=lambda: self.faults.offset_s,
            max_events=config.event_buffer_size,
            log_path=log_path,
            echo_stdout=echo_stdout,
        )
        self.storage = Storage(config.data_dir)
        self.store = KVStore()
        self.transport = Transport(config=config, faults=self.faults, events=self.events)
        self.detector = PeerDetector(
            config.peer_ids,
            suspect_after_ms=max(config.election_min_ms, config.heartbeat_ms * 4),
        )
        self.raft = Raft(
            config=config,
            clock=self.clock,
            events=self.events,
            transport=self.transport,
            storage=self.storage,
            apply_fn=self.store.apply,
            on_peer_alive=self.detector.mark_alive,
            on_peer_failed=self.detector.mark_failed,
            peer_status_fn=self.detector.status_map,
        )
        self.kv_service = KVService(
            raft=self.raft,
            store=self.store,
            clock=self.clock,
            events=self.events,
        )
        self.election_timer = ElectionTimer(
            min_ms=config.election_min_ms,
            max_ms=config.election_max_ms,
            on_timeout=self.raft.start_election,
        )
        self.raft.timer = self.election_timer
        self.heartbeat_loop = HeartbeatLoop(
            interval_ms=config.heartbeat_ms,
            on_tick=self.raft.broadcast_heartbeats,
        )
        self._server: grpc.aio.Server | None = None

    async def start(self) -> int:
        """Restore persisted Raft state, start gRPC server and timers."""
        self.raft.restore()
        self._server = grpc.aio.server()
        kv_pb2_grpc.add_RaftServicer_to_server(RaftServicer(self.raft), self._server)
        kv_pb2_grpc.add_KVServicer_to_server(self.kv_service, self._server)
        kv_pb2_grpc.add_AdminServicer_to_server(
            AdminServicer(self.raft, self.events, self.faults),
            self._server,
        )
        bound = self._server.add_insecure_port(f"[::]:{self.config.listen_port}")
        if bound == 0:
            raise RuntimeError(f"Failed to bind port {self.config.listen_port}")
        await self._server.start()
        self.events.emit("node_start", tick=True, port=bound)
        self.election_timer.start()
        self.heartbeat_loop.start()
        return bound

    async def stop(self, grace: float = 0.5) -> None:
        await self.heartbeat_loop.stop()
        await self.election_timer.stop()
        await self.transport.close()
        if self._server is not None:
            self.events.emit("node_stop", tick=True)
            await self._server.stop(grace)
            self._server = None

    async def run_forever(self) -> None:
        await self.start()
        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                # Windows event loop does not implement add_signal_handler.
                signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop_event.set))
        await stop_event.wait()
        await self.stop()


async def _main() -> None:
    config = NodeConfig.from_env()
    node = NodeServer(config)
    await node.run_forever()


if __name__ == "__main__":
    asyncio.run(_main())
