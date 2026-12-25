"""Demo 5 (M4): Two concurrent clients race CAS on the same key over 100 trials."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Mapping

from cli.client import KVClient
from cli.demos.common import pct_summary, wait_for_leader


async def run_demo5(nodes: Mapping[str, str], trials: int = 100) -> int:
    await wait_for_leader(nodes)
    c1 = KVClient(nodes=nodes, client_id="demo5-c1", rpc_timeout_s=0.6)
    c2 = KVClient(nodes=nodes, client_id="demo5-c2", rpc_timeout_s=0.6)

    exact_one_winner = 0
    both_won = 0
    neither_won = 0
    c1_wins = 0
    c2_wins = 0
    latencies: list[float] = []

    for i in range(trials):
        key = f"d5-seat-{i}"

        async def racer(client: KVClient, val: str):
            t0 = time.monotonic()
            res = await client.cas(key, "", val)
            return res, (time.monotonic() - t0) * 1000.0

        (r1, l1), (r2, l2) = await asyncio.gather(racer(c1, "c1"), racer(c2, "c2"))
        latencies.extend([l1, l2])

        winners = int(r1.ok) + int(r2.ok)
        if winners == 1:
            exact_one_winner += 1
            if r1.ok:
                c1_wins += 1
            else:
                c2_wins += 1
        elif winners == 2:
            both_won += 1
        else:
            neither_won += 1

    passed = exact_one_winner == trials and both_won == 0 and neither_won == 0
    summary = {
        "demo": 5,
        "trials": trials,
        "exact_one_winner": exact_one_winner,
        "both_won": both_won,
        "neither_won": neither_won,
        "c1_wins": c1_wins,
        "c2_wins": c2_wins,
        "latency_ms": pct_summary(latencies),
        "passed": passed,
    }
    print(json.dumps(summary, indent=2))
    return 0 if passed else 1
