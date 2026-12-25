"""Raft consensus implementation: leader election and voting (M2, Day 2).

Day 2 implements follower/candidate/leader state transitions, voting rules,
up-to-date log checks, higher-term step-down, and periodic heartbeats.
Day 3 adds durable persistence, AppendEntries replication, and majority commits.
Day 4 adds next_index repair, conflict truncation, and leader NOOP.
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


class Raft:
    """Core Raft consensus state machine (1-based log indexing)."""

    def __init__(
        self,
        config: NodeConfig,
        clock: LamportClock,
        events: EventLog,
        transport: TransportLike | None = None,
        timer: TimerLike | None = None,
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
        self._on_peer_alive = on_peer_alive
        self._on_peer_failed = on_peer_failed
        self._peer_status_fn = peer_status_fn

        # Persistent state (wired to Storage on Day 3).
        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[kv_pb2.LogEntry] = []  # 1-based externally: entry i is log[i-1]

        # Volatile state.
        self.role: str = "follower"
        self.leader_id: str = ""
        self.commit_index: int = 0
        self.last_applied: int = 0
        self.votes_received: set[str] = set()
        self.next_index: dict[str, int] = {pid: 1 for pid in config.peer_ids}
        self.match_index: dict[str, int] = {pid: 0 for pid in config.peer_ids}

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

    def _step_down(self, new_term: int, leader_id: str = "") -> None:
        old_role = self.role
        old_term = self.current_term
        self.current_term = int(new_term)
        self.voted_for = None
        self.role = "follower"
        self.leader_id = leader_id
        self.votes_received.clear()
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
        self.events.emit(
            "became_leader",
            tick=True,
            term=self.current_term,
            votes=len(self.votes_received),
        )
        # Immediately send heartbeats to assert authority.
        asyncio.create_task(self.broadcast_heartbeats())

    # --- RPC handlers ---

    def handle_vote(self, req: kv_pb2.VoteRequest) -> kv_pb2.VoteReply:
        self.clock.update(req.lamport)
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
        self.clock.update(req.lamport)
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

        # Day 2 accepts heartbeats cleanly; full prev_log matching & commit land Day 3.
        ts = self.clock.tick()
        return kv_pb2.AppendReply(
            term=self.current_term,
            success=True,
            match_index=self.last_log_index,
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

        # Single-node cluster becomes leader immediately.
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
        prev_idx = self.last_log_index
        prev_term = self.term_at(prev_idx)
        req = kv_pb2.AppendRequest(
            term=term,
            leader_id=self.node_id,
            prev_log_index=prev_idx,
            prev_log_term=prev_term,
            entries=[],
            leader_commit=self.commit_index,
            lamport=self.clock.tick(),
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

    async def propose(self, cmd: kv_pb2.Command) -> kv_pb2.Result:
        ts = self.clock.tick()
        return kv_pb2.Result(
            ok=False,
            error="NOT_LEADER",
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
