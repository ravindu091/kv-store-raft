"""Raft consensus implementation: election, log replication, commit, and recovery (M2).

Log indexes are 1-based externally; entry at Raft index `i` is stored at `self.log[i - 1]`.
"""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Protocol

from node.clock import LamportClock
from node.config import NodeConfig
from node.events import EventLog
from proto import kv_pb2


class TransportLike(Protocol):
    async def call(self, peer_id: str, rpc: str, req: Any) -> Any | None: ...


class TimerLike(Protocol):
    def reset(self) -> None: ...


class StorageLike(Protocol):
    def save(self, term: int, voted_for: str | None, log: list[kv_pb2.LogEntry]) -> None: ...
    def load(self) -> tuple[int, str | None, list[kv_pb2.LogEntry]]: ...


class Raft:
    """Core Raft consensus state machine."""

    def __init__(
        self,
        config: NodeConfig,
        clock: LamportClock,
        events: EventLog,
        transport: TransportLike | None = None,
        timer: TimerLike | None = None,
        storage: StorageLike | None = None,
        apply_fn: Callable[[kv_pb2.Command], kv_pb2.Result] | None = None,
        on_peer_alive: Callable[[str], None] | None = None,
        on_peer_failed: Callable[[str], None] | None = None,
        peer_status_fn: Callable[[], dict[str, str]] | None = None,
    ) -> None:
        self.config = config
        self.node_id = config.node_id
        self.clock = clock
        self.events = events
        self.transport = transport
        self.timer = timer
        self.storage = storage
        self.apply_fn = apply_fn
        self._on_peer_alive = on_peer_alive
        self._on_peer_failed = on_peer_failed
        self._peer_status_fn = peer_status_fn

        # Persistent state (restored from Storage if available).
        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[kv_pb2.LogEntry] = []

        # Volatile state.
        self.role: str = "follower"
        self.leader_id: str = ""
        self.commit_index: int = 0
        self.last_applied: int = 0
        self.votes_received: set[str] = set()
        self.next_index: dict[str, int] = {pid: 1 for pid in config.peer_ids}
        self.match_index: dict[str, int] = {pid: 0 for pid in config.peer_ids}

        # Pending client propose futures keyed by log index -> (term, Future[Result]).
        self._pending: dict[int, tuple[int, asyncio.Future[kv_pb2.Result]]] = {}
        self._propose_timeout_s: float = max(1.5, config.election_max_ms / 1000.0 * 2.0)
        self._recovering: bool = False

    def restore(self) -> None:
        """Load persistent (term, vote, log) from Storage on startup/restart."""
        if self.storage is None:
            return
        term, voted_for, log = self.storage.load()
        self.current_term = term
        self.voted_for = voted_for
        self.log = list(log)
        self._recovering = len(self.log) > 0
        self.events.emit(
            "storage_restored",
            tick=True,
            term=self.current_term,
            voted_for=self.voted_for or "",
            log_len=len(self.log),
        )

    def _persist(self) -> None:
        if self.storage is not None:
            self.storage.save(self.current_term, self.voted_for, self.log)

    # --- Log indexing helpers (1-based) ---

    @property
    def last_log_index(self) -> int:
        return len(self.log)

    def term_at(self, index: int) -> int:
        if index <= 0 or index > len(self.log):
            return 0
        return int(self.log[index - 1].term)

    @property
    def last_log_term(self) -> int:
        return self.term_at(self.last_log_index)

    def _is_log_up_to_date(self, cand_last_index: int, cand_last_term: int) -> bool:
        my_term = self.last_log_term
        my_index = self.last_log_index
        if cand_last_term != my_term:
            return cand_last_term > my_term
        return cand_last_index >= my_index

    def _reset_timer(self) -> None:
        if self.timer is not None:
            self.timer.reset()

    def _fail_pending(self, error: str = "NOT_LEADER", leader_id: str = "") -> None:
        pending = list(self._pending.items())
        self._pending.clear()
        for _, (_, fut) in pending:
            if not fut.done():
                fut.set_result(
                    kv_pb2.Result(
                        ok=False,
                        error=error,
                        leader_id=leader_id,
                        lamport=self.clock.tick(),
                    )
                )

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index and self.last_applied < len(self.log):
            self.last_applied += 1
            idx = self.last_applied
            entry = self.log[idx - 1]
            if self.apply_fn is not None:
                res = self.apply_fn(entry.command)
            else:
                res = kv_pb2.Result(ok=True)
            res.leader_id = self.leader_id
            res.lamport = self.clock.tick()
            self.events.emit(
                "apply",
                lamport=res.lamport,
                index=idx,
                term=int(entry.term),
                op=entry.command.op,
                key=entry.command.key,
                client_id=entry.command.client_id,
                req_seq=entry.command.seq,
                ok=res.ok,
            )
            pending_entry = self._pending.pop(idx, None)
            if pending_entry is not None:
                expected_term, fut = pending_entry
                if not fut.done():
                    if expected_term == int(entry.term):
                        fut.set_result(res)
                    else:
                        fut.set_result(
                            kv_pb2.Result(
                                ok=False,
                                error="NOT_LEADER",
                                leader_id=self.leader_id,
                                lamport=res.lamport,
                            )
                        )
        self._emit_caught_up_if_ready()

    def _advance_commit_index(self) -> None:
        if self.role != "leader":
            return
        # Raft safety rule: only commit entries from the leader's CURRENT term
        # by counting replicas. Earlier-term entries are committed indirectly.
        for idx in range(self.last_log_index, self.commit_index, -1):
            if self.term_at(idx) != self.current_term:
                continue
            replicated = 1  # self
            for pid in self.config.peer_ids:
                if self.match_index.get(pid, 0) >= idx:
                    replicated += 1
            if replicated >= self.config.majority:
                self.commit_index = idx
                self.events.emit(
                    "commit",
                    tick=True,
                    term=self.current_term,
                    commit_index=self.commit_index,
                    replicated=replicated,
                )
                self._apply_committed()
                break

    def _step_down(self, new_term: int, leader_id: str = "") -> None:
        old_role = self.role
        old_term = self.current_term
        changed_term = int(new_term) != self.current_term
        self.current_term = int(new_term)
        if changed_term:
            self.voted_for = None
        self.role = "follower"
        self.leader_id = leader_id
        self.votes_received.clear()
        if changed_term:
            self._persist()
        if old_role == "leader":
            self._fail_pending("NOT_LEADER", leader_id=leader_id)
        if old_role != "follower" or old_term != self.current_term:
            self.events.emit(
                "step_down",
                term=self.current_term,
                from_role=old_role,
                leader_id=leader_id,
            )

    def _become_leader(self) -> None:
        if self.role == "leader":
            return
        self.role = "leader"
        self.leader_id = self.node_id
        next_idx = self.last_log_index + 1
        for pid in self.config.peer_ids:
            self.next_index[pid] = next_idx
            self.match_index[pid] = 0

        # Append a NOOP entry in the new term (commits prior-term entries safely).
        noop = kv_pb2.LogEntry(
            term=self.current_term,
            command=kv_pb2.Command(op="NOOP", lamport=self.clock.tick()),
        )
        self.log.append(noop)
        self._persist()

        self.events.emit(
            "became_leader",
            tick=True,
            term=self.current_term,
            votes=len(self.votes_received),
            noop_index=self.last_log_index,
        )
        # Single-node cluster commits immediately.
        self._advance_commit_index()
        if self.transport is not None:
            asyncio.create_task(self.broadcast_heartbeats())

    def _emit_caught_up_if_ready(self) -> None:
        if self._recovering and self.commit_index > 0 and self.last_applied >= self.commit_index:
            self._recovering = False
            self.events.emit(
                "recovery_complete",
                tick=True,
                term=self.current_term,
                commit_index=self.commit_index,
                last_applied=self.last_applied,
            )

    # --- RPC handlers ---

    def handle_vote(self, req: kv_pb2.VoteRequest) -> kv_pb2.VoteReply:
        recv_ts = self.clock.update(req.lamport)
        self.events.emit(
            "rpc_recv",
            lamport=recv_ts,
            rpc="RequestVote",
            from_node=req.candidate_id,
            term=int(req.term),
            req_lamport=int(req.lamport),
        )
        if self._on_peer_alive is not None and req.candidate_id:
            self._on_peer_alive(req.candidate_id)

        if req.term < self.current_term:
            ts = self.clock.tick()
            self.events.emit(
                "vote_denied",
                lamport=ts,
                candidate=req.candidate_id,
                req_term=req.term,
                term=self.current_term,
                reason="stale_term",
            )
            return kv_pb2.VoteReply(term=self.current_term, granted=False, lamport=ts)

        if req.term > self.current_term:
            self._step_down(req.term)

        can_vote = self.voted_for is None or self.voted_for == req.candidate_id
        up_to_date = self._is_log_up_to_date(req.last_log_index, req.last_log_term)

        granted = bool(can_vote and up_to_date)
        if granted:
            self.voted_for = req.candidate_id
            self._persist()
            self._reset_timer()

        ts = self.clock.tick()
        self.events.emit(
            "vote_granted" if granted else "vote_denied",
            lamport=ts,
            candidate=req.candidate_id,
            req_term=req.term,
            term=self.current_term,
            reason="" if granted else ("already_voted" if not can_vote else "log_behind"),
        )
        return kv_pb2.VoteReply(term=self.current_term, granted=granted, lamport=ts)

    def handle_append(self, req: kv_pb2.AppendRequest) -> kv_pb2.AppendReply:
        recv_ts = self.clock.update(req.lamport)
        if req.entries:
            self.events.emit(
                "rpc_recv",
                lamport=recv_ts,
                rpc="AppendEntries",
                from_node=req.leader_id,
                term=int(req.term),
                req_lamport=int(req.lamport),
                prev_idx=int(req.prev_log_index),
                count=len(req.entries),
            )
        if self._on_peer_alive is not None and req.leader_id:
            self._on_peer_alive(req.leader_id)

        if req.term < self.current_term:
            ts = self.clock.tick()
            return kv_pb2.AppendReply(
                term=self.current_term,
                success=False,
                match_index=self.last_log_index,
                lamport=ts,
            )

        if req.term > self.current_term or self.role != "follower":
            self._step_down(req.term, leader_id=req.leader_id)
        else:
            self.leader_id = req.leader_id

        self._reset_timer()

        # Check prev_log consistency.
        if req.prev_log_index > self.last_log_index:
            ts = self.clock.tick()
            return kv_pb2.AppendReply(
                term=self.current_term,
                success=False,
                match_index=self.last_log_index,
                lamport=ts,
            )

        if req.prev_log_index > 0 and self.term_at(req.prev_log_index) != req.prev_log_term:
            # Conflict at prev_log_index: drop uncommitted conflicting suffix.
            if req.prev_log_index > self.commit_index:
                del self.log[req.prev_log_index - 1 :]
                self._persist()
            ts = self.clock.tick()
            return kv_pb2.AppendReply(
                term=self.current_term,
                success=False,
                match_index=self.last_log_index,
                lamport=ts,
            )

        # Append any new entries, resolving conflicts by truncating the suffix.
        modified = False
        idx = int(req.prev_log_index)
        for entry in req.entries:
            idx += 1
            if idx <= self.last_log_index:
                if self.term_at(idx) != entry.term:
                    # Never truncate committed entries.
                    if idx <= self.commit_index:
                        break
                    del self.log[idx - 1 :]
                    cloned = kv_pb2.LogEntry()
                    cloned.CopyFrom(entry)
                    self.log.append(cloned)
                    modified = True
            else:
                cloned = kv_pb2.LogEntry()
                cloned.CopyFrom(entry)
                self.log.append(cloned)
                modified = True

        if modified:
            self._persist()
            self.events.emit(
                "log_append",
                tick=True,
                term=self.current_term,
                leader_id=req.leader_id,
                count=len(req.entries),
                last_log_index=self.last_log_index,
            )

        if req.leader_commit > self.commit_index:
            new_commit = min(int(req.leader_commit), self.last_log_index)
            if new_commit > self.commit_index:
                self.commit_index = new_commit
                self._apply_committed()

        ts = self.clock.tick()
        return kv_pb2.AppendReply(
            term=self.current_term,
            success=True,
            match_index=int(req.prev_log_index) + len(req.entries),
            lamport=ts,
        )

    # --- Active Raft actions ---

    async def start_election(self) -> None:
        if self.role == "leader":
            return

        self.current_term += 1
        self.role = "candidate"
        self.voted_for = self.node_id
        self.leader_id = ""
        self.votes_received = {self.node_id}
        self._persist()
        self._reset_timer()

        term = self.current_term
        last_idx = self.last_log_index
        last_term = self.last_log_term
        ts = self.clock.tick()
        self.events.emit(
            "election_start",
            lamport=ts,
            term=term,
            last_log_index=last_idx,
            last_log_term=last_term,
        )

        if len(self.votes_received) >= self.config.majority:
            self._become_leader()
            return

        if self.transport is None:
            return

        tasks = [
            asyncio.create_task(self._request_vote_from(pid, term, last_idx, last_term))
            for pid in self.config.peer_ids
        ]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _request_vote_from(
        self,
        peer_id: str,
        term: int,
        last_idx: int,
        last_term: int,
    ) -> None:
        assert self.transport is not None
        req = kv_pb2.VoteRequest(
            term=term,
            candidate_id=self.node_id,
            last_log_index=last_idx,
            last_log_term=last_term,
            lamport=self.clock.tick(),
        )
        self.events.emit(
            "rpc_send",
            lamport=req.lamport,
            rpc="RequestVote",
            to=peer_id,
            term=term,
        )
        reply = await self.transport.call(peer_id, "RequestVote", req)
        if reply is None:
            if self._on_peer_failed is not None:
                self._on_peer_failed(peer_id)
            return

        if self._on_peer_alive is not None:
            self._on_peer_alive(peer_id)
        self.clock.update(reply.lamport)

        if reply.term > self.current_term:
            self._step_down(reply.term)
            return

        if self.role != "candidate" or self.current_term != term:
            return

        if reply.granted:
            self.votes_received.add(peer_id)
            if len(self.votes_received) >= self.config.majority:
                self._become_leader()

    async def broadcast_heartbeats(self) -> None:
        if self.role != "leader" or self.transport is None:
            return
        tasks = [
            asyncio.create_task(self.replicate_to(pid))
            for pid in self.config.peer_ids
        ]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def replicate_to(self, peer_id: str) -> None:
        if self.role != "leader" or self.transport is None:
            return

        term = self.current_term
        next_idx = max(1, min(self.next_index.get(peer_id, 1), self.last_log_index + 1))
        prev_idx = next_idx - 1
        prev_term = self.term_at(prev_idx)
        entries = self.log[prev_idx:]

        req = kv_pb2.AppendRequest(
            term=term,
            leader_id=self.node_id,
            prev_log_index=prev_idx,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=self.commit_index,
            lamport=self.clock.tick(),
        )
        if entries:
            self.events.emit(
                "rpc_send",
                lamport=req.lamport,
                rpc="AppendEntries",
                to=peer_id,
                term=term,
                prev_idx=prev_idx,
                count=len(entries),
            )

        reply = await self.transport.call(peer_id, "AppendEntries", req)
        if reply is None:
            if self._on_peer_failed is not None:
                self._on_peer_failed(peer_id)
            return

        if self._on_peer_alive is not None:
            self._on_peer_alive(peer_id)
        self.clock.update(reply.lamport)

        if reply.term > self.current_term:
            self._step_down(reply.term)
            return

        if self.role != "leader" or self.current_term != term:
            return

        if reply.success:
            new_match = int(reply.match_index)
            if new_match > self.match_index.get(peer_id, 0):
                self.match_index[peer_id] = new_match
            new_next = new_match + 1
            if new_next > self.next_index.get(peer_id, 1):
                self.next_index[peer_id] = new_next
            self._advance_commit_index()
        else:
            # Backtrack next_index efficiently toward follower's reported match_index.
            suggested = int(reply.match_index) + 1
            cur_next = self.next_index.get(peer_id, 1)
            self.next_index[peer_id] = max(1, min(cur_next - 1, suggested))

    async def propose(self, cmd: kv_pb2.Command) -> kv_pb2.Result:
        if self.role != "leader":
            ts = self.clock.tick()
            return kv_pb2.Result(
                ok=False,
                error="NOT_LEADER",
                leader_id=self.leader_id,
                lamport=ts,
            )

        term = self.current_term
        cloned_cmd = kv_pb2.Command()
        cloned_cmd.CopyFrom(cmd)
        if cloned_cmd.lamport == 0:
            cloned_cmd.lamport = self.clock.tick()

        entry = kv_pb2.LogEntry(term=term, command=cloned_cmd)
        self.log.append(entry)
        idx = self.last_log_index
        self._persist()

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[kv_pb2.Result] = loop.create_future()
        self._pending[idx] = (term, fut)

        self.events.emit(
            "propose",
            tick=True,
            term=term,
            index=idx,
            op=cmd.op,
            key=cmd.key,
            client_id=cmd.client_id,
            req_seq=cmd.seq,
        )

        # Handle single-node cluster or immediately trigger replication.
        self._advance_commit_index()
        if not fut.done() and self.transport is not None:
            asyncio.create_task(self.broadcast_heartbeats())

        try:
            return await asyncio.wait_for(fut, timeout=self._propose_timeout_s)
        except asyncio.TimeoutError:
            self._pending.pop(idx, None)
            ts = self.clock.tick()
            return kv_pb2.Result(
                ok=False,
                error="TIMEOUT",
                leader_id=self.leader_id,
                lamport=ts,
            )

    def status(self) -> dict[str, Any]:
        peers = (
            self._peer_status_fn()
            if self._peer_status_fn is not None
            else {pid: "unknown" for pid in self.config.peer_ids}
        )
        return {
            "node_id": self.node_id,
            "role": self.role,
            "term": self.current_term,
            "leader_id": self.leader_id,
            "lamport": self.clock.value,
            "last_log_index": self.last_log_index,
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "peers": peers,
        }
