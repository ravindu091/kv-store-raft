"""Live CLI view for M3: Fault detection, active faults, and recovery events."""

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


async def watch_fault(
    nodes: Mapping[str, str],
    interval_s: float = 0.5,
    max_ticks: int | None = None,
) -> None:
    cursors: dict[str, int] = {nid: 0 for nid in nodes}
    active_faults: dict[str, str] = {nid: "none" for nid in nodes}
    recovery_events: list[dict] = []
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
                    kind = ev.get("kind")
                    if kind == "fault_set":
                        parts = []
                        if ev.get("blocked_peers"):
                            parts.append(f"block={ev['blocked_peers']}")
                        if ev.get("delay_ms", 0):
                            parts.append(f"delay={ev['delay_ms']}ms")
                        if ev.get("drop_rate", 0.0):
                            parts.append(f"drop={ev['drop_rate']}")
                        if ev.get("clock_offset_s", 0.0):
                            parts.append(f"skew={ev['clock_offset_s']:+}s")
                        active_faults[nid] = ", ".join(parts) if parts else "none"
                    if kind in ("node_start", "node_stop", "storage_restored", "recovery_complete", "rpc_blocked", "rpc_dropped"):
                        recovery_events.append(ev)
            recovery_events = recovery_events[-12:]

            if max_ticks is None:
                os.system("cls" if os.name == "nt" else "clear")
            print("=== FAULT TOLERANCE VIEW (Health, Suspected Peers & Recovery) ===")
            print(f"{'NODE':<7} {'STATUS':<7} {'ROLE':<10} {'SUSPECTED':<22} ACTIVE_FAULTS")
            print("-" * 78)
            for st in statuses:
                nid = st["node_id"]
                if not st["up"]:
                    print(f"{nid:<7} {'DOWN':<7} {'-':<10} {'-':<22} -")
                    continue
                suspected = [p for p, state in sorted(st["peers"].items()) if state == "suspected"]
                susp_str = ",".join(suspected) if suspected else "none"
                print(
                    f"{nid:<7} {'UP':<7} {st['role']:<10} {susp_str:<22} {active_faults.get(nid, 'none')}"
                )

            print("\nRecent fault / recovery events:")
            for ev in recovery_events:
                extra = {
                    k: v
                    for k, v in ev.items()
                    if k not in ("seq", "node_id", "kind", "lamport", "wall_time", "mono_time", "clock_offset_s")
                }
                print(f"  L={ev['lamport']:<5} {ev['node_id']:<6} {ev['kind']:<18} {extra}")

            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            await asyncio.sleep(interval_s)
    except KeyboardInterrupt:
        pass
