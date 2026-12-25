"""Tests for M2 Raft election, voting rules, and single-leader-per-term invariant."""

from __future__ import annotations

import asyncio
from pathlib import Path

from node.clock import LamportClock
from node.config import NodeConfig
from node.events import EventLog
from node.raft import Raft
from node.server import NodeServer
from proto import kv_pb2


def _make_raft(node_id: str, peer_ids: list[str]) -> Raft:
    peers = {pid: f"127.0.0.1:{5000 + i}" for i, pid in enumerate(peer_ids)}
    cfg = NodeConfig(node_id=node_id, peers=peers)
    clk = LamportClock()
    ev = EventLog(node_id, clk)
    return Raft(cfg, clk, ev)


def test_vote_once_per_term_and_higher_term_step_down() -> None:
    r = _make_raft("node1", ["node1", "node2", "node3", "node4", "node5"])
    # Grants first vote in term 1
    rep1 = r.handle_vote(kv_pb2.VoteRequest(term=1, candidate_id="node2", last_log_index=0, last_log_term=0, lamport=1))
    assert rep1.granted
    assert rep1.term == 1
    assert r.voted_for == "node2"

    # Denies second different candidate in same term
    rep2 = r.handle_vote(kv_pb2.VoteRequest(term=1, candidate_id="node3", last_log_index=0, last_log_term=0, lamport=2))
    assert not rep2.granted

    # Re-grants to same candidate (idempotent on retry)
    rep3 = r.handle_vote(kv_pb2.VoteRequest(term=1, candidate_id="node2", last_log_index=0, last_log_term=0, lamport=3))
    assert rep3.granted

    # Rejects stale term
    rep_old = r.handle_vote(kv_pb2.VoteRequest(term=0, candidate_id="node4", last_log_index=0, last_log_term=0, lamport=4))
    assert not rep_old.granted
    assert rep_old.term == 1

    # Higher term resets vote and grants to node4
    rep_new = r.handle_vote(kv_pb2.VoteRequest(term=2, candidate_id="node4", last_log_index=0, last_log_term=0, lamport=5))
    assert rep_new.granted
    assert r.current_term == 2
    assert r.voted_for == "node4"


def test_log_up_to_date_check() -> None:
    r = _make_raft("node1", ["node1", "node2", "node3"])
    r.log.append(kv_pb2.LogEntry(term=2, command=kv_pb2.Command(op="PUT", key="k", value="v")))

    # Lower term rejected even if longer log
    rep_low = r.handle_vote(kv_pb2.VoteRequest(term=3, candidate_id="node2", last_log_index=5, last_log_term=1, lamport=1))
    assert not rep_low.granted
    assert r.current_term == 3

    # Same term but shorter log rejected
    rep_short = r.handle_vote(kv_pb2.VoteRequest(term=3, candidate_id="node2", last_log_index=0, last_log_term=2, lamport=2))
    assert not rep_short.granted

    # Same term and equal length accepted
    rep_ok = r.handle_vote(kv_pb2.VoteRequest(term=3, candidate_id="node3", last_log_index=1, last_log_term=2, lamport=3))
    assert rep_ok.granted


async def test_five_node_cluster_elects_single_leader_per_term(tmp_path: Path) -> None:
    ports = {f"node{i}": 55200 + i for i in range(1, 6)}
    peers = {nid: f"127.0.0.1:{port}" for nid, port in ports.items()}
    nodes = [
        NodeServer(
            NodeConfig(
                node_id=nid,
                listen_port=port,
                peers=peers,
                data_dir=str(tmp_path / nid),
                heartbeat_ms=50,
                election_min_ms=200,
                election_max_ms=450,
                rpc_timeout_ms=150,
            ),
            echo_stdout=False,
        )
        for nid, port in ports.items()
    ]
    for n in nodes:
        await n.start()

    try:
        # Wait for an election to complete
        leaders = []
        for _ in range(40):
            leaders = [n for n in nodes if n.raft.role == "leader"]
            if len(leaders) == 1:
                break
            await asyncio.sleep(0.05)

        assert len(leaders) == 1
        leader = leaders[0]
        # Verify at most one leader per term across all node event logs
        import json

        leaders_by_term: dict[int, set[str]] = {}
        for n in nodes:
            lines, _ = n.events.since(0)
            for line in lines:
                ev = json.loads(line)
                if ev["kind"] == "became_leader":
                    leaders_by_term.setdefault(ev["term"], set()).add(ev["node_id"])
        for term, nids in leaders_by_term.items():
            assert len(nids) <= 1, f"Multiple leaders in term {term}: {nids}"

        # All other nodes recognize the leader after heartbeats settle
        await asyncio.sleep(0.2)
        for n in nodes:
            if n.config.node_id != leader.config.node_id:
                assert n.raft.leader_id == leader.config.node_id
    finally:
        for n in nodes:
            await n.stop(0.1)


async def test_put_replicates_to_all_five_nodes_and_follower_redirects(tmp_path: Path) -> None:
    import grpc
    from proto import kv_pb2_grpc

    ports = {f"node{i}": 55300 + i for i in range(1, 6)}
    peers = {nid: f"127.0.0.1:{port}" for nid, port in ports.items()}
    nodes = [
        NodeServer(
            NodeConfig(
                node_id=nid,
                listen_port=port,
                peers=peers,
                data_dir=str(tmp_path / nid),
                heartbeat_ms=50,
                election_min_ms=200,
                election_max_ms=450,
                rpc_timeout_ms=150,
            ),
            echo_stdout=False,
        )
        for nid, port in ports.items()
    ]
    for n in nodes:
        await n.start()

    try:
        leader = None
        for _ in range(50):
            leaders = [n for n in nodes if n.raft.role == "leader"]
            if len(leaders) == 1:
                leader = leaders[0]
                break
            await asyncio.sleep(0.05)
        assert leader is not None

        follower = next(n for n in nodes if n.config.node_id != leader.config.node_id)

        # Follower returns NOT_LEADER with leader hint
        async with grpc.aio.insecure_channel(peers[follower.config.node_id]) as ch:
            res = await kv_pb2_grpc.KVStub(ch).Execute(
                kv_pb2.Command(op="PUT", key="seat", value="A", client_id="c1", seq=1, lamport=1),
                timeout=2.0,
            )
            assert not res.ok
            assert res.error == "NOT_LEADER"
            assert res.leader_id == leader.config.node_id
            assert res.lamport > 1

        # Leader commits and replicates PUT to all 5 nodes
        async with grpc.aio.insecure_channel(peers[leader.config.node_id]) as ch:
            res = await kv_pb2_grpc.KVStub(ch).Execute(
                kv_pb2.Command(op="PUT", key="seat", value="A", client_id="c1", seq=1, lamport=res.lamport + 1),
                timeout=2.0,
            )
            assert res.ok
            assert res.value == "A"

        # Wait briefly for followers to learn commit_index and apply
        await asyncio.sleep(0.25)
        for n in nodes:
            assert n.store.read("seat").value == "A", f"{n.config.node_id} missing replicated key"
    finally:
        for n in nodes:
            await n.stop(0.1)


def test_leader_does_not_commit_old_term_entry_directly() -> None:
    r = _make_raft("node1", ["node1", "node2", "node3", "node4", "node5"])
    r.role = "leader"
    r.current_term = 2
    # Log index 1 belongs to old term 1
    r.log.append(kv_pb2.LogEntry(term=1, command=kv_pb2.Command(op="PUT", key="k", value="v1")))
    r.match_index = {"node2": 1, "node3": 1, "node4": 0, "node5": 0}
    r._advance_commit_index()
    assert r.commit_index == 0  # must NOT commit term-1 entry directly

    # Appending term-2 entry replicated on majority commits BOTH index 1 and 2
    r.log.append(kv_pb2.LogEntry(term=2, command=kv_pb2.Command(op="NOOP")))
    r.match_index = {"node2": 2, "node3": 2, "node4": 0, "node5": 0}
    r._advance_commit_index()
    assert r.commit_index == 2


def test_divergent_log_truncation_and_repair() -> None:
    r = _make_raft("node2", ["node1", "node2", "node3"])
    r.current_term = 2
    # Follower has uncommitted stale entry at index 2 from old term 1
    r.log = [
        kv_pb2.LogEntry(term=1, command=kv_pb2.Command(op="PUT", key="a", value="1")),
        kv_pb2.LogEntry(term=1, command=kv_pb2.Command(op="PUT", key="b", value="stale")),
    ]
    # Leader in term 2 sends index 2..3 with term 2
    rep = r.handle_append(
        kv_pb2.AppendRequest(
            term=2,
            leader_id="node1",
            prev_log_index=1,
            prev_log_term=1,
            entries=[
                kv_pb2.LogEntry(term=2, command=kv_pb2.Command(op="PUT", key="b", value="good")),
                kv_pb2.LogEntry(term=2, command=kv_pb2.Command(op="PUT", key="c", value="3")),
            ],
            leader_commit=3,
            lamport=10,
        )
    )
    assert rep.success
    assert rep.match_index == 3
    assert len(r.log) == 3
    assert r.log[1].term == 2
    assert r.log[1].command.value == "good"
    assert r.log[2].command.key == "c"
    assert r.commit_index == 3


async def test_restart_follower_catches_up_and_client_retries_apply_once(tmp_path: Path) -> None:
    from cli.client import KVClient

    ports = {f"node{i}": 55400 + i for i in range(1, 6)}
    peers = {nid: f"127.0.0.1:{port}" for nid, port in ports.items()}

    def make_node(nid: str) -> NodeServer:
        return NodeServer(
            NodeConfig(
                node_id=nid,
                listen_port=ports[nid],
                peers=peers,
                data_dir=str(tmp_path / nid),
                heartbeat_ms=50,
                election_min_ms=200,
                election_max_ms=450,
                rpc_timeout_ms=150,
            ),
            echo_stdout=False,
        )

    nodes = {nid: make_node(nid) for nid in ports}
    for n in nodes.values():
        await n.start()

    try:
        leader = None
        for _ in range(50):
            leaders = [n for n in nodes.values() if n.raft.role == "leader"]
            if len(leaders) == 1:
                leader = leaders[0]
                break
            await asyncio.sleep(0.05)
        assert leader is not None

        follower_id = next(nid for nid in sorted(ports) if nid != leader.config.node_id)
        client = KVClient(nodes=peers, client_id="c-day4", rpc_timeout_s=0.5)

        # Write initial keys via client (intentionally point first request at a follower).
        cmd1 = kv_pb2.Command(op="PUT", key="k0", value="v0", client_id="c-day4", seq=1)
        res1 = await client.execute(cmd1, target_node=follower_id)
        assert res1.ok and res1.value == "v0"

        # Stop follower, write 20 more keys while it is down.
        await nodes[follower_id].stop(0.1)
        for i in range(1, 21):
            r = await client.put(f"k{i}", f"v{i}")
            assert r.ok

        # Retry original command (client_id="c-day4", seq=1) after value changed.
        assert (await client.put("k0", "v0-new")).ok
        retry = await client.execute(cmd1)
        assert retry.ok and retry.value == "v0"
        assert (await client.get("k0")).value == "v0-new"

        # Restart follower from persisted disk state and verify full catch-up.
        restarted = make_node(follower_id)
        nodes[follower_id] = restarted
        await restarted.start()

        for _ in range(60):
            if restarted.store.read("k20").ok and restarted.raft.last_applied >= leader.raft.commit_index:
                break
            await asyncio.sleep(0.05)

        assert restarted.store.snapshot() == leader.store.snapshot()
        assert restarted.store.read("k0").value == "v0-new"
        assert restarted.store.read("k20").value == "v20"
    finally:
        for n in nodes.values():
            await n.stop(0.1)
