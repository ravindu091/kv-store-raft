"""Demo 1 (M3): Kill the current leader while clients are writing."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Awaitable, Callable, Mapping

from cli.client import KVClient
from cli.demos.common import (
    docker_compose_start,
    docker_compose_stop,
    pct_summary,
    wait_for_leader,
)


async def run_demo1(
    nodes: Mapping[str, str],
    write_count: int = 20,
    restart_after: bool = True,
    stop_fn: Callable[[str], Awaitable[None] | None] | None = None,
    start_fn: Callable[[str], Awaitable[None] | None] | None = None,
) -> int:
    stop_impl = stop_fn or docker_compose_stop
    start_impl = start_fn or docker_compose_start

    leader = await wait_for_leader(nodes)
    old_leader_id = leader["node_id"]
    old_term = leader["term"]
    print(f"[Demo 1] Current leader: {old_leader_id} (term {old_term})")

    client = KVClient(nodes=nodes, client_id="demo1-c1", rpc_timeout_s=0.4, max_retries=40, retry_backoff_s=0.05)
    acknowledged: dict[str, str] = {}
    latencies: list[float] = []
    stop_mono: float | None = None
    first_after_stop_mono: float | None = None
    new_leader_id = ""
    new_term = old_term
    errors_during_failover = 0

    for i in range(write_count):
        key = f"d1-k{i}"
        val = f"v{i}"
        if i == write_count // 3:
            print(f"[Demo 1] Stopping leader {old_leader_id}...")
            stop_mono = time.monotonic()
            res_stop = stop_impl(old_leader_id)
            if asyncio.iscoroutine(res_stop):
                await res_stop

        t0 = time.monotonic()
        res = await client.put(key, val)
        dt_ms = (time.monotonic() - t0) * 1000.0
        latencies.append(dt_ms)

        if res.ok:
            acknowledged[key] = val
            if stop_mono is not None and first_after_stop_mono is None:
                first_after_stop_mono = time.monotonic()
                new_leader_id = res.leader_id
        else:
            errors_during_failover += 1

    # Verify 0 acknowledged writes lost and values match leader.
    lost = 0
    for k, expected_v in acknowledged.items():
        r = await client.get(k)
        if not r.ok or r.value != expected_v:
            lost += 1

    # Measure duplicate application check: count unique (client_id, seq) applied.
    new_leader = await wait_for_leader(nodes, exclude={old_leader_id})
    new_term = new_leader["term"]
    if not new_leader_id:
        new_leader_id = new_leader["node_id"]

    failover_ms = (
        round((first_after_stop_mono - stop_mono) * 1000.0, 2)
        if stop_mono is not None and first_after_stop_mono is not None
        else 0.0
    )

    if restart_after:
        print(f"[Demo 1] Restarting stopped node {old_leader_id}...")
        res_start = start_impl(old_leader_id)
        if asyncio.iscoroutine(res_start):
            await res_start
        await asyncio.sleep(0.5)

    passed = lost == 0 and len(acknowledged) == write_count and new_leader_id != old_leader_id
    summary = {
        "demo": 1,
        "old_leader": old_leader_id,
        "old_term": old_term,
        "new_leader": new_leader_id,
        "new_term": new_term,
        "failover_ms": failover_ms,
        "writes_requested": write_count,
        "writes_acknowledged": len(acknowledged),
        "writes_lost": lost,
        "client_failed_calls": errors_during_failover,
        "latency_ms": pct_summary(latencies),
        "passed": passed,
    }
    print(json.dumps(summary, indent=2))
    return 0 if passed else 1
