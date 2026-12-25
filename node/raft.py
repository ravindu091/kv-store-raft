"""Raft consensus module (M2).

Day 1 stub matching the agreed shared interface contract.
Full election, replication, commit, NOOP, and log repair follow on Days 2-4.
"""

from __future__ import annotations

from typing import Any

from node.clock import LamportClock
from node.config import NodeConfig
from node.events import EventLog
from proto import kv_pb2


class Raft:
    """Raft state machine stub for Day 1 bring-up."""

    def __init__(
        self,
        config: NodeConfig,
        clock: LamportClock,
        events: EventLog,
    ) -> None:
        self.config = config
        self.node_id = config.node_id
        self.clock = clock
        self.events = events

        self.role: str = "follower"
        self.current_term: int = 0
        self.voted_for: str | None = None
        self.leader_id: str = ""
        self.log: list[kv_pb2.LogEntry] = []
        self.commit_index: int = 0
        self.last_applied: int = 0
        self.peer_states: dict[str, str] = {pid: "unknown" for pid in config.peer_ids}

    def handle_vote(self, req: kv_pb2.VoteRequest) -> kv_pb2.VoteReply:
        ts = self.clock.update(req.lamport)
        return kv_pb2.VoteReply(term=self.current_term, granted=False, lamport=ts)

    def handle_append(self, req: kv_pb2.AppendRequest) -> kv_pb2.AppendReply:
        ts = self.clock.update(req.lamport)
        return kv_pb2.AppendReply(
            term=self.current_term,
            success=False,
            match_index=len(self.log),
            lamport=ts,
        )

    async def start_election(self) -> None:
        self.events.emit("election_stub", tick=True, term=self.current_term)

    async def replicate_to(self, peer_id: str) -> None:
        return None

    async def propose(self, cmd: kv_pb2.Command) -> kv_pb2.Result:
        ts = self.clock.tick()
        return kv_pb2.Result(
            ok=False,
            error="NOT_LEADER",
            leader_id=self.leader_id,
            lamport=ts,
        )

    def status(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "role": self.role,
            "term": self.current_term,
            "leader_id": self.leader_id,
            "lamport": self.clock.value,
            "last_log_index": len(self.log),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "peers": dict(self.peer_states),
        }
