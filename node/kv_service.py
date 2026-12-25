"""KV gRPC service entrypoint delegating writes/reads to Raft or local store (M4)."""

from __future__ import annotations

from node.clock import LamportClock
from node.events import EventLog
from node.kvstore import KVStore
from node.raft import Raft
from proto import kv_pb2, kv_pb2_grpc


class KVService(kv_pb2_grpc.KVServicer):
    """Implements the KV.Execute gRPC endpoint."""

    def __init__(
        self,
        raft: Raft,
        store: KVStore,
        clock: LamportClock,
        events: EventLog,
    ) -> None:
        self._raft = raft
        self._store = store
        self._clock = clock
        self._events = events

    async def Execute(
        self,
        request: kv_pb2.Command,
        context=None,
    ) -> kv_pb2.Result:
        recv_ts = self._clock.update(request.lamport)
        self._events.emit(
            "kv_req",
            lamport=recv_ts,
            op=request.op,
            key=request.key,
            client_id=request.client_id,
            seq=request.seq,
            stale=request.stale,
        )

        # Stale GET bypasses Raft and reads this node's local state machine directly.
        if request.op.upper() == "GET" and request.stale:
            res = self._store.read(request.key)
            res.leader_id = self._raft.leader_id
            res.lamport = self._clock.tick()
            self._events.emit(
                "kv_stale_read",
                lamport=res.lamport,
                key=request.key,
                ok=res.ok,
                value=res.value,
                error=res.error,
                client_id=request.client_id,
                seq=request.seq,
            )
            return res

        # Linearizable PUT, CAS, and normal GET go through the Raft log.
        res = await self._raft.propose(request)
        if res.lamport == 0:
            res.lamport = self._clock.tick()
        self._events.emit(
            "kv_res",
            lamport=res.lamport,
            op=request.op,
            key=request.key,
            ok=res.ok,
            error=res.error,
            leader_id=res.leader_id,
            client_id=request.client_id,
            seq=request.seq,
        )
        return res
