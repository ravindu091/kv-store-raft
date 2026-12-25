"""Integration tests for Day 5: partitions, stale reads, clock skew, and ordering analysis."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from cli.client import KVClient
from node.config import NodeConfig
from node.server import NodeServer
from proto import kv_pb2
from scripts.analyze_ordering import analyze_causal_pairs


async def _start_cluster(tmp_path: Path, base_port: int) -> dict[str, NodeServer]:
    ports = {f"node{i}": base_port + i for i in range(1, 6)}
    peers = {nid: f"127.0.0.1:{port}" for nid, port in ports.items()}
    nodes = {
        nid: NodeServer(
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
    }
    for n in nodes.values():
        await n.start()
    return nodes


async def _wait_for_leader(nodes: dict[str, NodeServer], timeout_s: float = 3.0) -> NodeServer:
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        leaders = [n for n in nodes.values() if n.raft.role == "leader"]
        if len(leaders) == 1:
            return leaders[0]
        await asyncio.sleep(0.05)
    raise AssertionError("No single leader elected in time")


async def test_partition_stale_read_and_heal(tmp_path: Path) -> None:
    nodes = await _start_cluster(tmp_path, 55500)
    peers = {nid: f"127.0.0.1:{n.config.listen_port}" for nid, n in nodes.items()}
    try:
        old_leader = await _wait_for_leader(nodes)
        old_id = old_leader.config.node_id
        other_ids = [nid for nid in sorted(nodes) if nid != old_id]
        minority = [old_id, other_ids[0]]
        majority = other_ids[1:]

        client = KVClient(nodes=peers, client_id="c-part", rpc_timeout_s=0.4, max_retries=15)
        assert (await client.put("color", "blue")).ok
        await asyncio.sleep(0.2)

        # Partition 3/2 with old leader in minority.
        for nid in minority:
            nodes[nid].faults.set(kv_pb2.FaultConfig(blocked_peers=majority))
        for nid in majority:
            nodes[nid].faults.set(kv_pb2.FaultConfig(blocked_peers=minority))

        # Old leader in minority CANNOT commit a new write.
        old_leader_client = KVClient(nodes={old_id: peers[old_id]}, client_id="c-min", rpc_timeout_s=0.3, max_retries=2)
        min_res = await old_leader_client.put("color", "red-should-fail")
        assert not min_res.ok

        # Majority elects a new leader and commits a new write.
        new_leader = None
        for _ in range(80):
            maj_leaders = [nodes[nid] for nid in majority if nodes[nid].raft.role == "leader"]
            if len(maj_leaders) == 1:
                new_leader = maj_leaders[0]
                break
            await asyncio.sleep(0.05)
        assert new_leader is not None

        maj_client = KVClient(nodes={nid: peers[nid] for nid in majority}, client_id="c-maj", rpc_timeout_s=0.5)
        assert (await maj_client.put("color", "green")).ok

        # Stale read on minority node still observes old value "blue".
        stale_res = await maj_client.get("color", stale=True)
        assert stale_res.ok
        min_stale = await KVClient(nodes={old_id: peers[old_id]}, client_id="c-stale").get("color", stale=True, node=old_id)
        assert min_stale.ok and min_stale.value == "blue"

        # Linearizable read on majority observes "green".
        lin_res = await maj_client.get("color")
        assert lin_res.ok and lin_res.value == "green"

        # Heal partition and verify all 5 nodes converge to "green".
        for n in nodes.values():
            n.faults.clear()

        for _ in range(80):
            vals = [n.store.read("color").value for n in nodes.values()]
            if all(v == "green" for v in vals):
                break
            await asyncio.sleep(0.05)

        assert all(n.store.read("color").value == "green" for n in nodes.values())
    finally:
        for n in nodes.values():
            await n.stop(0.1)


async def test_clock_skew_causes_wall_inversions_but_zero_lamport_violations(tmp_path: Path) -> None:
    nodes = await _start_cluster(tmp_path, 55520)
    peers = {nid: f"127.0.0.1:{n.config.listen_port}" for nid, n in nodes.items()}
    try:
        leader = await _wait_for_leader(nodes)
        # Skew leader's wall clock +5 s ahead of followers so leader->follower RPCs
        # appear to arrive "in the past" by wall time.
        leader.faults.set(kv_pb2.FaultConfig(clock_offset_s=5.0))
        old_term = leader.raft.current_term

        client = KVClient(nodes=peers, client_id="c-skew", rpc_timeout_s=0.5)
        for i in range(10):
            assert (await client.put(f"s{i}", f"v{i}")).ok
        await asyncio.sleep(0.25)

        # Monotonic timers kept the leader stable (no spurious election from clock skew).
        assert leader.raft.role == "leader"
        assert leader.raft.current_term == old_term

        all_events = []
        for n in nodes.values():
            lines, _ = n.events.since(0)
            all_events.extend(json.loads(line) for line in lines)

        report = analyze_causal_pairs(all_events)
        assert report["causal_pairs"] > 0
        assert report["wall_violations"] > 0
        assert report["lamport_violations"] == 0
        assert report["local_monotonic_violations"] == 0
    finally:
        for n in nodes.values():
            await n.stop(0.1)
