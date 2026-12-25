"""Day 7 edge-case tests: backward skew, packet drop/delay, leader crash idempotency."""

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
                election_min_ms=250,
                election_max_ms=500,
                rpc_timeout_ms=150,
            ),
            echo_stdout=False,
        )
        for nid, port in ports.items()
    }
    for n in nodes.values():
        await n.start()
    return nodes


async def _wait_for_leader(nodes: dict[str, NodeServer], exclude: set[str] | None = None) -> NodeServer:
    exclude = exclude or set()
    deadline = asyncio.get_running_loop().time() + 4.0
    while asyncio.get_running_loop().time() < deadline:
        leaders = [n for nid, n in nodes.items() if nid not in exclude and n.raft.role == "leader"]
        if len(leaders) == 1:
            return leaders[0]
        await asyncio.sleep(0.05)
    raise AssertionError("No single leader elected in time")


async def test_negative_follower_skew_breaks_wall_but_not_lamport(tmp_path: Path) -> None:
    nodes = await _start_cluster(tmp_path, 55710)
    peers = {nid: f"127.0.0.1:{n.config.listen_port}" for nid, n in nodes.items()}
    try:
        leader = await _wait_for_leader(nodes)
        follower = next(n for n in nodes.values() if n.config.node_id != leader.config.node_id)
        # Skew follower backwards by 10 s so leader->follower RPC arrives "in the past".
        follower.faults.set(kv_pb2.FaultConfig(clock_offset_s=-10.0))
        term_before = leader.raft.current_term

        client = KVClient(nodes=peers, client_id="c-negskew")
        for i in range(8):
            assert (await client.put(f"ns{i}", f"v{i}")).ok
        await asyncio.sleep(0.25)

        assert leader.raft.role == "leader"
        assert leader.raft.current_term == term_before

        events = []
        for n in nodes.values():
            lines, _ = n.events.since(0)
            events.extend(json.loads(line) for line in lines)

        report = analyze_causal_pairs(events)
        assert report["wall_violations"] > 0
        assert report["lamport_violations"] == 0
        assert report["local_monotonic_violations"] == 0
    finally:
        for n in nodes.values():
            await n.stop(0.1)


async def test_delay_and_drop_preserve_acknowledged_writes(tmp_path: Path) -> None:
    nodes = await _start_cluster(tmp_path, 55720)
    peers = {nid: f"127.0.0.1:{n.config.listen_port}" for nid, n in nodes.items()}
    try:
        leader = await _wait_for_leader(nodes)
        # Inject mild delay and 15% packet drop on two followers (cluster keeps majority).
        followers = [n for n in nodes.values() if n.config.node_id != leader.config.node_id]
        for f in followers[:2]:
            f.faults.set(kv_pb2.FaultConfig(delay_ms=25, drop_rate=0.15))

        client = KVClient(nodes=peers, client_id="c-drop", rpc_timeout_s=0.6, max_retries=25)
        written: dict[str, str] = {}
        for i in range(15):
            k, v = f"dd-{i}", f"val-{i}"
            assert (await client.put(k, v)).ok
            written[k] = v

        # Clear faults and confirm every node converges to every acknowledged write.
        for f in followers[:2]:
            f.faults.clear()
        await asyncio.sleep(0.5)

        for nid, n in nodes.items():
            for k, v in written.items():
                assert n.store.read(k).value == v, f"{nid} lost {k}"
    finally:
        for n in nodes.values():
            await n.stop(0.1)


async def test_leader_crash_during_writes_never_loses_acked_or_double_applies(tmp_path: Path) -> None:
    nodes = await _start_cluster(tmp_path, 55730)
    peers = {nid: f"127.0.0.1:{n.config.listen_port}" for nid, n in nodes.items()}
    try:
        leader = await _wait_for_leader(nodes)
        old_id = leader.config.node_id
        client = KVClient(nodes=peers, client_id="c-crash", rpc_timeout_s=0.4, max_retries=40, retry_backoff_s=0.05)

        acked: dict[str, str] = {}
        # Issue CAS-create writes so any double application would fail CAS_MISMATCH if not deduped.
        for i in range(10):
            if i == 4:
                await leader.stop(0.05)
            k = f"ck-{i}"
            cmd = kv_pb2.Command(op="CAS", key=k, expected="", value=f"v{i}", client_id="c-crash", seq=i + 1)
            res = await client.execute(cmd)
            assert res.ok, f"Expected ok for {k}, got {res}"
            acked[k] = f"v{i}"

        # Replay an earlier CAS command; dedup must return ok=True with original value.
        replay = await client.execute(
            kv_pb2.Command(op="CAS", key="ck-0", expected="", value="v0", client_id="c-crash", seq=1)
        )
        assert replay.ok and replay.value == "v0"

        new_leader = await _wait_for_leader(nodes, exclude={old_id})
        for k, v in acked.items():
            assert new_leader.store.read(k).value == v

        # Check at most one leader per term invariant across surviving nodes' logs.
        leaders_by_term: dict[int, set[str]] = {}
        for nid, n in nodes.items():
            lines, _ = n.events.since(0)
            for line in lines:
                ev = json.loads(line)
                if ev["kind"] == "became_leader":
                    leaders_by_term.setdefault(ev["term"], set()).add(ev["node_id"])
        for term, nids in leaders_by_term.items():
            assert len(nids) <= 1, f"Split brain in term {term}: {nids}"
    finally:
        for n in nodes.values():
            await n.stop(0.1)
