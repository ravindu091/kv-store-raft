"""Live CLI view for M1: Time and event ordering."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
from typing import Mapping

import grpc

from cli.main import fetch_all_statuses
from proto import kv_pb2, kv_pb2_grpc


def _fmt_wall(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts).strftime("%H:%M:%S.%f")[:-3]


async def _fetch_events(addr: str, after: int, timeout_s: float = 0.4) -> tuple[list[dict], int]:
    try:
        async with grpc.aio.insecure_channel(addr) as ch:
            stub = kv_pb2_grpc.AdminStub(ch)
            rep = await stub.GetEvents(kv_pb2.EventsRequest(after=after), timeout=timeout_s)
            events = [json.loads(line) for line in rep.json_lines]
            return events, int(rep.last)
    except Exception:
        return [], after


async def watch_time(
    nodes: Mapping[str, str],
    interval_s: float = 0.5,
    max_ticks: int | None = None,
) -> None:
    cursors: dict[str, int] = {nid: 0 for nid in nodes}
    recent: list[dict] = []
    ticks = 0

    try:
        while True:
            statuses = await fetch_all_statuses(nodes)
            results = await asyncio.gather(
                *[_fetch_events(addr, cursors[nid]) for nid, addr in sorted(nodes.items())]
            )
            for (nid, _), (evs, last) in zip(sorted(nodes.items()), results):
                cursors[nid] = last
                recent.extend(evs)

            # Sort cross-node events by total Lamport order (lamport, node_id, seq).
            recent.sort(key=lambda e: (int(e["lamport"]), str(e["node_id"]), int(e.get("seq", 0))))
            recent = recent[-15:]

            if max_ticks is None:
                os.system("cls" if os.name == "nt" else "clear")
            print("=== TIME & ORDERING VIEW (Lamport Total Order) ===")
            print(f"{'NODE':<7} {'STATE':<10} {'LAMPORT':<8}")
            for st in statuses:
                state = st["role"] if st["up"] else "DOWN"
                lamp = st["lamport"] if st["up"] else "-"
                print(f"{st['node_id']:<7} {state:<10} {lamp:<8}")

            print("\nRecent events sorted by (lamport, node_id):")
            print(f"{'LAMPORT':<8} {'NODE':<7} {'WALL_TIME':<13} {'OFFSET_S':<9} {'EVENT':<18} DETAILS")
            print("-" * 80)
            for ev in recent:
                details = {
                    k: v
                    for k, v in ev.items()
                    if k not in ("seq", "node_id", "kind", "lamport", "wall_time", "mono_time", "clock_offset_s")
                }
                offset_str = f"{ev.get('clock_offset_s', 0.0):+.2f}"
                print(
                    f"{ev['lamport']:<8} {ev['node_id']:<7} {_fmt_wall(ev['wall_time']):<13} "
                    f"{offset_str:<9} {ev['kind']:<18} {details}"
                )

            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            await asyncio.sleep(interval_s)
    except KeyboardInterrupt:
        pass
