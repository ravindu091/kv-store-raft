"""Live CLI view for M4: Replication log, commit/apply progress, lag, and client ops."""

from __future__ import annotations

import asyncio
import json
import os
from typing import Mapping

import grpc

from cli.main import fetch_all_statuses
from proto import kv_pb2, kv_pb2_grpc


async def _fetch_events(addr: str, after: int, timeout_s: float = 0.4) -> tuple[list[dict], int]:
    try:
        async with grpc.aio.insecure_channel(addr) as ch:
            stub = kv_pb2_grpc.AdminStub(ch)
            rep = await stub.GetEvents(kv_pb2.EventsRequest(after=after), timeout=timeout_s)
            return [json.loads(line) for line in rep.json_lines], int(rep.last)
    except Exception:
        return [], after


async def watch_replication(
    nodes: Mapping[str, str],
    interval_s: float = 0.5,
    max_ticks: int | None = None,
) -> None:
    cursors: dict[str, int] = {nid: 0 for nid in nodes}
    kv_events: list[dict] = []
    ticks = 0

    try:
        while True:
            statuses = await fetch_all_statuses(nodes)
            results = await asyncio.gather(
                *[_fetch_events(addr, cursors[nid]) for nid, addr in sorted(nodes.items())]
            )
            for (nid, _), (evs, last) in zip(sorted(nodes.items()), results):
                cursors[nid] = last
                for ev in evs:
                    if ev.get("kind") in ("kv_req", "kv_res", "kv_stale_read", "commit", "apply"):
                        kv_events.append(ev)
            kv_events = kv_events[-12:]

            up_statuses = [st for st in statuses if st["up"]]
            leader_commit = max((st["commit_index"] for st in up_statuses), default=0)

            if max_ticks is None:
                os.system("cls" if os.name == "nt" else "clear")
            print("=== REPLICATION & CONSISTENCY VIEW (Log, Commit, Applied & Lag) ===")
            print(f"{'NODE':<7} {'ROLE':<10} {'LOG':<6} {'COMMIT':<8} {'APPLIED':<8} {'LAG':<6}")
            print("-" * 52)
            for st in statuses:
                nid = st["node_id"]
                if not st["up"]:
                    print(f"{nid:<7} {'DOWN':<10}")
                    continue
                lag = max(0, leader_commit - int(st["last_applied"]))
                print(
                    f"{nid:<7} {st['role']:<10} {st['last_log_index']:<6} "
                    f"{st['commit_index']:<8} {st['last_applied']:<8} {lag:<6}"
                )

            print("\nRecent client / apply events:")
            for ev in kv_events:
                extra = {
                    k: v
                    for k, v in ev.items()
                    if k in ("op", "key", "value", "ok", "error", "client_id", "req_seq", "stale", "index")
                }
                print(f"  L={ev['lamport']:<5} {ev['node_id']:<6} {ev['kind']:<14} {extra}")

            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            await asyncio.sleep(interval_s)
    except KeyboardInterrupt:
        pass
