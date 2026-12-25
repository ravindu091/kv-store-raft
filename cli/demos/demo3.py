"""Demo 3 (M1): Skew one node's clock by +5 s and verify causal Lamport order."""

from __future__ import annotations

import asyncio
import json
from typing import Mapping

from cli.client import KVClient
from cli.demos.common import clear_all_faults, fetch_all_events, set_fault, wait_for_leader
from scripts.analyze_ordering import analyze_causal_pairs


async def run_demo3(
    nodes: Mapping[str, str],
    offset_s: float = 5.0,
    writes: int = 15,
) -> int:
    await clear_all_faults(nodes)
    leader = await wait_for_leader(nodes)
    skewed_node = leader["node_id"]
    term_before = leader["term"]
    print(f"[Demo 3] Skewing {skewed_node} wall clock by {offset_s:+.1f}s (term={term_before})")

    await set_fault(nodes[skewed_node], clock_offset_s=offset_s)
    client = KVClient(nodes=nodes, client_id="demo3-c1", rpc_timeout_s=0.5)
    for i in range(writes):
        res = await client.put(f"d3-k{i}", f"v{i}")
        assert res.ok, f"Write failed under clock skew: {res}"
    await asyncio.sleep(0.3)

    leader_after = await wait_for_leader(nodes)
    term_after = leader_after["term"]
    events = await fetch_all_events(nodes)
    report = analyze_causal_pairs(events)

    await clear_all_faults(nodes)

    passed = (
        report["lamport_violations"] == 0
        and report["local_monotonic_violations"] == 0
        and report["wall_violations"] > 0
        and leader_after["node_id"] == skewed_node
        and term_after == term_before
    )
    summary = {
        "demo": 3,
        "skewed_node": skewed_node,
        "clock_offset_s": offset_s,
        "term_before": term_before,
        "term_after": term_after,
        "leader_unchanged": leader_after["node_id"] == skewed_node,
        "causal_pairs": report["causal_pairs"],
        "wall_violations": report["wall_violations"],
        "wall_violation_pct": report["wall_violation_pct"],
        "lamport_violations": report["lamport_violations"],
        "local_monotonic_violations": report["local_monotonic_violations"],
        "sample_inversions": report["examples"],
        "passed": passed,
    }
    print(json.dumps(summary, indent=2))
    return 0 if passed else 1
