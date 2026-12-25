"""Live CLI view for M2: Consensus, leader election, terms, and votes."""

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


async def watch_consensus(
    nodes: Mapping[str, str],
    interval_s: float = 0.5,
    max_ticks: int | None = None,
) -> None:
    cursors: dict[str, int] = {nid: 0 for nid in nodes}
    election_events: list[dict] = []
    votes_by_node: dict[str, str] = {nid: "-" for nid in nodes}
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
                    if kind == "vote_granted":
                        votes_by_node[nid] = f"t{ev.get('term')}->{ev.get('candidate')}"
                    if kind in ("election_start", "became_leader", "step_down", "vote_granted", "vote_denied"):
                        election_events.append(ev)
            election_events.sort(key=lambda e: (int(e["lamport"]), str(e["node_id"]), int(e.get("seq", 0))))
            election_events = election_events[-10:]

            leaders_by_term: dict[int, set[str]] = {}
            for st in statuses:
                if st["up"] and st["role"] == "leader":
                    leaders_by_term.setdefault(st["term"], set()).add(st["node_id"])

            if max_ticks is None:
                os.system("cls" if os.name == "nt" else "clear")
            print("=== CONSENSUS VIEW (Raft Terms, Leaders & Votes) ===")
            print(f"{'NODE':<7} {'ROLE':<10} {'TERM':<6} {'LEADER':<8} {'COMMIT':<8} {'LOG':<6} {'LAST_VOTE'}")
            print("-" * 70)
            for st in statuses:
                nid = st["node_id"]
                if not st["up"]:
                    print(f"{nid:<7} {'DOWN':<10}")
                    continue
                print(
                    f"{nid:<7} {st['role']:<10} {st['term']:<6} "
                    f"{(st['leader_id'] or '-'):<8} {st['commit_index']:<8} "
                    f"{st['last_log_index']:<6} {votes_by_node.get(nid, '-')}"
                )

            split = [t for t, ns in leaders_by_term.items() if len(ns) > 1]
            print(f"\nLeader-per-term invariant: {'VIOLATED ' + str(split) if split else 'OK'}")
            print("\nRecent consensus events:")
            for ev in election_events:
                print(f"  L={ev['lamport']:<5} {ev['node_id']:<6} {ev['kind']:<15} term={ev.get('term', '-')} { {k:v for k,v in ev.items() if k in ('candidate','leader_id','from_role','reason','votes','noop_index')} }")

            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                break
            await asyncio.sleep(interval_s)
    except KeyboardInterrupt:
        pass
