"""Analyze causal event ordering under wall clocks vs Lamport clocks (M1)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


def load_events_from_paths(paths: list[Path]) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for p in paths:
        if not p.exists():
            continue
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events


def analyze_causal_pairs(events: list[dict[str, Any]]) -> dict[str, Any]:
    """Match cross-node (rpc_send -> rpc_recv) causal pairs and check ordering.

    A causal pair (s, r) satisfies s -> r.
    - Wall-clock violation: r.wall_time <= s.wall_time
    - Lamport violation:    r.lamport   <= s.lamport
    """
    sends: dict[tuple[str, str, str, int, int], dict[str, Any]] = {}
    pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []

    for ev in events:
        kind = ev.get("kind")
        if kind == "rpc_send":
            key = (
                str(ev.get("node_id", "")),
                str(ev.get("to", "")),
                str(ev.get("rpc", "")),
                int(ev.get("term", -1)),
                int(ev.get("lamport", -1)),
            )
            sends[key] = ev

    for ev in events:
        if ev.get("kind") != "rpc_recv":
            continue
        key = (
            str(ev.get("from_node", "")),
            str(ev.get("node_id", "")),
            str(ev.get("rpc", "")),
            int(ev.get("term", -1)),
            int(ev.get("req_lamport", -1)),
        )
        send_ev = sends.get(key)
        if send_ev is not None:
            pairs.append((send_ev, ev))

    wall_violations = 0
    lamport_violations = 0
    examples: list[dict[str, Any]] = []

    for s, r in pairs:
        w_bad = float(r["wall_time"]) <= float(s["wall_time"])
        l_bad = int(r["lamport"]) <= int(s["lamport"])
        if w_bad:
            wall_violations += 1
            if len(examples) < 5:
                examples.append(
                    {
                        "rpc": s.get("rpc"),
                        "from": s.get("node_id"),
                        "to": r.get("node_id"),
                        "send_wall": s.get("wall_time"),
                        "recv_wall": r.get("wall_time"),
                        "send_offset_s": s.get("clock_offset_s", 0.0),
                        "recv_offset_s": r.get("clock_offset_s", 0.0),
                        "send_lamport": s.get("lamport"),
                        "recv_lamport": r.get("lamport"),
                        "wall_delta_s": round(float(r["wall_time"]) - float(s["wall_time"]), 4),
                    }
                )
        if l_bad:
            lamport_violations += 1

    # Also measure local monotonic Lamport progression per node.
    local_violations = 0
    by_node: dict[str, list[dict[str, Any]]] = {}
    for ev in events:
        by_node.setdefault(str(ev.get("node_id", "")), []).append(ev)
    for node_events in by_node.values():
        node_events.sort(key=lambda e: int(e.get("seq", 0)))
        prev = -1
        for ev in node_events:
            cur = int(ev.get("lamport", 0))
            if cur < prev:
                local_violations += 1
            prev = cur

    return {
        "total_events": len(events),
        "causal_pairs": len(pairs),
        "wall_violations": wall_violations,
        "lamport_violations": lamport_violations,
        "local_monotonic_violations": local_violations,
        "wall_violation_pct": round((wall_violations / len(pairs)) * 100.0, 2) if pairs else 0.0,
        "examples": examples,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Analyze Lamport vs wall-clock ordering")
    parser.add_argument("files", nargs="+", help="One or more events.jsonl files")
    parser.add_argument("--json", action="store_true", help="Output JSON summary")
    args = parser.parse_args(argv)

    events = load_events_from_paths([Path(f) for f in args.files])
    report = analyze_causal_pairs(events)
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(f"Total events:               {report['total_events']}")
        print(f"Matched causal pairs:       {report['causal_pairs']}")
        print(f"Wall-clock violations:      {report['wall_violations']} ({report['wall_violation_pct']}%)")
        print(f"Lamport clock violations:   {report['lamport_violations']}")
        print(f"Local monotonic violations: {report['local_monotonic_violations']}")
        if report["examples"]:
            print("\nSample wall-clock inversions (correctly ordered by Lamport):")
            for ex in report["examples"]:
                print(
                    f"  {ex['from']} -> {ex['to']} ({ex['rpc']}): "
                    f"wall_delta={ex['wall_delta_s']:+.4f}s "
                    f"lamport={ex['send_lamport']} -> {ex['recv_lamport']}"
                )
    return 0 if report["lamport_violations"] == 0 and report["local_monotonic_violations"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
