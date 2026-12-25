"""Demo 2 (M2): Partition 3/2 with old leader in minority, then heal."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Mapping

from cli.client import KVClient
from cli.demos.common import clear_all_faults, set_fault, wait_for_leader
from cli.main import fetch_all_statuses


async def run_demo2(nodes: Mapping[str, str]) -> int:
    await clear_all_faults(nodes)
    leader = await wait_for_leader(nodes)
    old_id = leader["node_id"]
    others = [nid for nid in sorted(nodes) if nid != old_id]
    minority = [old_id, others[0]]
    majority = others[1:]

    print(f"[Demo 2] Old leader: {old_id} | minority={minority} | majority={majority}")
    client = KVClient(nodes=nodes, client_id="demo2-base", rpc_timeout_s=0.5)
    assert (await client.put("p_key", "before")).ok
    await asyncio.sleep(0.25)

    # Create symmetric 3/2 network partition via transport faults.
    t_part = time.monotonic()
    await asyncio.gather(
        *[set_fault(nodes[nid], blocked_peers=majority) for nid in minority],
        *[set_fault(nodes[nid], blocked_peers=minority) for nid in majority],
    )

    # Minority old leader must NOT acknowledge writes.
    min_client = KVClient(nodes={old_id: nodes[old_id]}, client_id="demo2-min", rpc_timeout_s=0.35, max_retries=2)
    min_write = await min_client.put("p_key", "minority-write")

    # Majority elects a leader and commits a write.
    maj_nodes = {nid: nodes[nid] for nid in majority}
    new_leader = await wait_for_leader(maj_nodes, timeout_s=6.0)
    maj_client = KVClient(nodes=maj_nodes, client_id="demo2-maj", rpc_timeout_s=0.5)
    maj_write = await maj_client.put("p_key", "majority-write")
    failover_ms = round((time.monotonic() - t_part) * 1000.0, 2)

    # Minority stale read shows old value ("before").
    stale_res = await min_client.get("p_key", stale=True, node=old_id)
    lin_res = await maj_client.get("p_key")

    # Heal partition and measure convergence time.
    print("[Demo 2] Healing partition...")
    t_heal = time.monotonic()
    await clear_all_faults(nodes)

    converged = False
    target_val = "majority-write"
    while time.monotonic() - t_heal < 8.0:
        statuses = await fetch_all_statuses(nodes)
        up = [s for s in statuses if s["up"]]
        if len(up) == len(nodes):
            min_read_after = await min_client.get("p_key", stale=True, node=old_id)
            commits = {s["commit_index"] for s in up}
            applied = {s["last_applied"] for s in up}
            if min_read_after.ok and min_read_after.value == target_val and len(commits) == 1 and applied == commits:
                converged = True
                break
        await asyncio.sleep(0.08)
    heal_ms = round((time.monotonic() - t_heal) * 1000.0, 2)

    passed = (
        not min_write.ok
        and maj_write.ok
        and stale_res.ok
        and stale_res.value == "before"
        and lin_res.ok
        and lin_res.value == "majority-write"
        and converged
    )
    summary = {
        "demo": 2,
        "old_leader": old_id,
        "minority": minority,
        "majority": majority,
        "new_leader": new_leader["node_id"],
        "minority_write_ok": min_write.ok,
        "majority_write_ok": maj_write.ok,
        "minority_stale_value": stale_res.value,
        "majority_linearizable_value": lin_res.value,
        "failover_ms": failover_ms,
        "heal_to_converged_ms": heal_ms,
        "converged": converged,
        "passed": passed,
    }
    print(json.dumps(summary, indent=2))
    return 0 if passed else 1
