"""Demo 4 (M3): Stop a follower, write 500 keys, restart and verify catch-up."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Awaitable, Callable, Mapping

from cli.client import KVClient
from cli.demos.common import docker_compose_start, docker_compose_stop, wait_for_leader
from cli.main import fetch_status


async def run_demo4(
    nodes: Mapping[str, str],
    key_count: int = 500,
    stop_fn: Callable[[str], Awaitable[None] | None] | None = None,
    start_fn: Callable[[str], Awaitable[None] | None] | None = None,
) -> int:
    stop_impl = stop_fn or docker_compose_stop
    start_impl = start_fn or docker_compose_start

    leader = await wait_for_leader(nodes)
    leader_id = leader["node_id"]
    follower_id = next(nid for nid in sorted(nodes) if nid != leader_id)
    print(f"[Demo 4] Leader={leader_id}; stopping follower={follower_id}")

    res_stop = stop_impl(follower_id)
    if asyncio.iscoroutine(res_stop):
        await res_stop

    client = KVClient(nodes=nodes, client_id="demo4-writer", rpc_timeout_s=0.6)
    expected: dict[str, str] = {}
    t_write = time.monotonic()
    for i in range(key_count):
        k = f"d4-{i}"
        v = f"val-{i}"
        res = await client.put(k, v)
        if not res.ok:
            raise RuntimeError(f"Write failed for {k}: {res.error}")
        expected[k] = v
    write_s = round(time.monotonic() - t_write, 3)

    leader_after = await wait_for_leader(nodes, exclude={follower_id})
    target_commit = int(leader_after["commit_index"])
    print(f"[Demo 4] Wrote {key_count} keys in {write_s}s (commit_index={target_commit}); restarting {follower_id}...")

    t_restart = time.monotonic()
    res_start = start_impl(follower_id)
    if asyncio.iscoroutine(res_start):
        await res_start

    caught_up = False
    while time.monotonic() - t_restart < 15.0:
        st = await fetch_status(follower_id, nodes[follower_id])
        if st["up"] and int(st["last_applied"]) >= target_commit:
            caught_up = True
            break
        await asyncio.sleep(0.05)
    catchup_ms = round((time.monotonic() - t_restart) * 1000.0, 2)

    # Verify follower matches leader key-for-key using stale local reads.
    f_client = KVClient(nodes={follower_id: nodes[follower_id]}, client_id="demo4-verify")
    mismatches = 0
    for k, exp_v in expected.items():
        r = await f_client.get(k, stale=True, node=follower_id)
        if not r.ok or r.value != exp_v:
            mismatches += 1

    passed = caught_up and mismatches == 0
    summary = {
        "demo": 4,
        "leader": leader_after["node_id"],
        "follower": follower_id,
        "keys_written": key_count,
        "write_duration_s": write_s,
        "target_commit_index": target_commit,
        "caught_up": caught_up,
        "catchup_ms": catchup_ms,
        "mismatches": mismatches,
        "passed": passed,
    }
    print(json.dumps(summary, indent=2))
    return 0 if passed else 1
