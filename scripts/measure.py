"""Measurement & benchmark suite generating CSV datasets and charts (Day 8).

Uses the exact production timer settings from the 10-day plan:
  heartbeat = 100 ms, election timeout = 500-1000 ms, RPC deadline = 200 ms.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import statistics
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from cli.client import KVClient
from cli.demos.common import clear_all_faults, fetch_all_events, set_fault, wait_for_leader
from cli.main import fetch_all_statuses, fetch_status
from node.clock import LamportClock
from node.config import NodeConfig
from node.server import NodeServer
from proto import kv_pb2
from scripts.analyze_ordering import analyze_causal_pairs


def _stats(values: list[float]) -> dict[str, float]:
    if not values:
        return {"n": 0, "min": 0.0, "median": 0.0, "mean": 0.0, "max": 0.0}
    return {
        "n": len(values),
        "min": round(min(values), 3),
        "median": round(statistics.median(values), 3),
        "mean": round(statistics.mean(values), 3),
        "max": round(max(values), 3),
    }


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def measure_lamport_overhead(iterations: int = 200_000) -> dict[str, Any]:
    clock = LamportClock()
    t0 = time.perf_counter_ns()
    for _ in range(iterations):
        clock.tick()
    tick_ns = (time.perf_counter_ns() - t0) / iterations

    t1 = time.perf_counter_ns()
    for i in range(iterations):
        clock.update(i)
    update_ns = (time.perf_counter_ns() - t1) / iterations

    # Measure serialized protobuf bytes added by `lamport` field.
    samples = {
        "Command_PUT": kv_pb2.Command(op="PUT", key="seat", value="A", client_id="c1", seq=1),
        "VoteRequest": kv_pb2.VoteRequest(term=5, candidate_id="node1", last_log_index=100, last_log_term=5),
        "AppendRequest": kv_pb2.AppendRequest(term=5, leader_id="node1", prev_log_index=100, prev_log_term=5, leader_commit=100),
        "Result": kv_pb2.Result(ok=True, value="A", leader_id="node1"),
    }
    byte_overhead: dict[str, dict[str, int]] = {}
    for name, msg in samples.items():
        without = len(msg.SerializeToString())
        msg.lamport = 1000
        with_stamp = len(msg.SerializeToString())
        byte_overhead[name] = {
            "without_bytes": without,
            "with_lamport_bytes": with_stamp,
            "added_bytes": with_stamp - without,
        }

    return {
        "iterations": iterations,
        "tick_ns": round(tick_ns, 2),
        "update_ns": round(update_ns, 2),
        "protobuf_overhead": byte_overhead,
    }


def _make_node(nid: str, port: int, peers: dict[str, str], data_dir: Path) -> NodeServer:
    return NodeServer(
        NodeConfig(
            node_id=nid,
            listen_port=port,
            peers=peers,
            data_dir=str(data_dir),
            heartbeat_ms=100,
            election_min_ms=500,
            election_max_ms=1000,
            rpc_timeout_ms=200,
        ),
        echo_stdout=False,
    )


async def measure_cluster(runs: int, out_dir: Path) -> dict[str, Any]:
    failover_rows: list[dict[str, Any]] = []
    recovery_rows: list[dict[str, Any]] = []
    ordering_rows: list[dict[str, Any]] = []
    latency_rows: list[dict[str, Any]] = []
    partition_rows: list[dict[str, Any]] = []
    leaders_per_term_max = 0

    for run_idx in range(1, runs + 1):
        print(f"[Measure] Run {run_idx}/{runs} (100ms heartbeat, 500-1000ms election timeout)...", flush=True)
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            base = 57000 + run_idx * 10
            ports = {f"node{i}": base + i for i in range(1, 6)}
            peers = {nid: f"127.0.0.1:{p}" for nid, p in ports.items()}
            nodes = {nid: _make_node(nid, ports[nid], peers, tmp / nid) for nid in ports}
            for n in nodes.values():
                await n.start()

            try:
                # --- 1) Initial election check ---
                leader_st = await wait_for_leader(peers, timeout_s=6.0)
                leader_id = leader_st["node_id"]

                # --- 2) Baseline PUT, linearizable GET, stale GET latency (on run 1 collect larger sample) ---
                client = KVClient(nodes=peers, client_id=f"m4-{run_idx}", rpc_timeout_s=0.5, max_retries=40, retry_backoff_s=0.05)
                ops_n = 40 if run_idx == 1 else 10
                for i in range(ops_n):
                    k = f"bench-{i}"
                    t0 = time.monotonic()
                    assert (await client.put(k, f"v-{i}")).ok
                    latency_rows.append({"run": run_idx, "op": "PUT", "latency_ms": round((time.monotonic() - t0) * 1000.0, 3)})

                    t0 = time.monotonic()
                    assert (await client.get(k)).ok
                    latency_rows.append({"run": run_idx, "op": "GET_LINEARIZABLE", "latency_ms": round((time.monotonic() - t0) * 1000.0, 3)})

                    t0 = time.monotonic()
                    assert (await client.get(k, stale=True, node=leader_id)).ok
                    latency_rows.append({"run": run_idx, "op": "GET_STALE", "latency_ms": round((time.monotonic() - t0) * 1000.0, 3)})

                # --- 3) Failover timing: stop leader while writing ---
                t_stop = time.monotonic()
                await nodes[leader_id].stop(0.05)
                res_after = await client.put("after-crash", "ok")
                failover_ms = round((time.monotonic() - t_stop) * 1000.0, 2)
                assert res_after.ok
                new_leader_st = await wait_for_leader(peers, timeout_s=6.0, exclude={leader_id})
                new_leader_id = new_leader_st["node_id"]
                failover_rows.append({
                    "run": run_idx,
                    "old_leader": leader_id,
                    "new_leader": new_leader_id,
                    "failover_ms": failover_ms,
                    "lost_writes": 0 if res_after.ok else 1,
                })

                # Restart crashed node so cluster returns to 5 nodes.
                nodes[leader_id] = _make_node(leader_id, ports[leader_id], peers, tmp / leader_id)
                await nodes[leader_id].start()
                await asyncio.sleep(0.35)

                # --- 4) Catch-up recovery timing (write 100 keys while follower down; full 500 on run 1) ---
                follower_id = next(nid for nid in sorted(ports) if nid != new_leader_id)
                await nodes[follower_id].stop(0.05)
                keys_n = 500 if run_idx == 1 else 100
                t_w = time.monotonic()
                for i in range(keys_n):
                    assert (await client.put(f"rec-{run_idx}-{i}", f"rv-{i}")).ok
                write_s = time.monotonic() - t_w
                cur_leader = await wait_for_leader(peers, exclude={follower_id})
                target_commit = int(cur_leader["commit_index"])

                t_restart = time.monotonic()
                nodes[follower_id] = _make_node(follower_id, ports[follower_id], peers, tmp / follower_id)
                await nodes[follower_id].start()
                while time.monotonic() - t_restart < 10.0:
                    st = await fetch_status(follower_id, peers[follower_id])
                    if st["up"] and int(st["last_applied"]) >= target_commit:
                        break
                    await asyncio.sleep(0.025)
                catchup_ms = round((time.monotonic() - t_restart) * 1000.0, 2)
                recovery_rows.append({
                    "run": run_idx,
                    "keys_missed": keys_n,
                    "write_duration_s": round(write_s, 3),
                    "catchup_ms": catchup_ms,
                })

                # --- 5) Clock skew (+5s) ordering measurement ---
                skew_node = cur_leader["node_id"]
                await set_fault(peers[skew_node], clock_offset_s=5.0)
                for i in range(10):
                    assert (await client.put(f"sk-{i}", f"sv-{i}")).ok
                await asyncio.sleep(0.2)
                events = await fetch_all_events(peers)
                ord_rep = analyze_causal_pairs(events)
                ordering_rows.append({
                    "run": run_idx,
                    "skew_s": 5.0,
                    "causal_pairs": ord_rep["causal_pairs"],
                    "wall_violations": ord_rep["wall_violations"],
                    "wall_violation_pct": ord_rep["wall_violation_pct"],
                    "lamport_violations": ord_rep["lamport_violations"],
                    "local_monotonic_violations": ord_rep["local_monotonic_violations"],
                })
                await clear_all_faults(peers)

                # --- 6) Partition 3/2 & heal timing ---
                old_p_id = cur_leader["node_id"]
                others = [nid for nid in sorted(ports) if nid != old_p_id]
                minority = [old_p_id, others[0]]
                majority = others[1:]
                t_part = time.monotonic()
                await asyncio.gather(
                    *[set_fault(peers[nid], blocked_peers=majority) for nid in minority],
                    *[set_fault(peers[nid], blocked_peers=minority) for nid in majority],
                )
                maj_nodes = {nid: peers[nid] for nid in majority}
                maj_leader = await wait_for_leader(maj_nodes, timeout_s=6.0)
                maj_client = KVClient(nodes=maj_nodes, client_id=f"maj-{run_idx}", rpc_timeout_s=0.5)
                assert (await maj_client.put("part-k", f"after-{run_idx}")).ok
                part_failover_ms = round((time.monotonic() - t_part) * 1000.0, 2)

                t_heal = time.monotonic()
                await clear_all_faults(peers)
                while time.monotonic() - t_heal < 8.0:
                    sts = await fetch_all_statuses(peers)
                    up = [s for s in sts if s["up"]]
                    if len(up) == 5 and len({s["commit_index"] for s in up}) == 1 and all(s["last_applied"] == s["commit_index"] for s in up):
                        break
                    await asyncio.sleep(0.05)
                heal_ms = round((time.monotonic() - t_heal) * 1000.0, 2)
                partition_rows.append({
                    "run": run_idx,
                    "old_leader": old_p_id,
                    "new_leader": maj_leader["node_id"],
                    "partition_failover_ms": part_failover_ms,
                    "heal_to_converged_ms": heal_ms,
                })

                # Check leader-per-term invariant across all node event logs.
                leaders_by_term: dict[int, set[str]] = {}
                for ev in await fetch_all_events(peers):
                    if ev.get("kind") == "became_leader":
                        leaders_by_term.setdefault(int(ev["term"]), set()).add(str(ev["node_id"]))
                for ns in leaders_by_term.values():
                    leaders_per_term_max = max(leaders_per_term_max, len(ns))
            finally:
                for n in nodes.values():
                    await n.stop(0.05)

    # --- 7) Concurrent CAS 100 trials on fresh cluster ---
    cas_rows: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        ports = {f"node{i}": 57500 + i for i in range(1, 6)}
        peers = {nid: f"127.0.0.1:{p}" for nid, p in ports.items()}
        nodes = {nid: _make_node(nid, ports[nid], peers, tmp / nid) for nid in ports}
        for n in nodes.values():
            await n.start()
        try:
            await wait_for_leader(peers, timeout_s=6.0)
            c1 = KVClient(nodes=peers, client_id="cas-c1", rpc_timeout_s=0.6)
            c2 = KVClient(nodes=peers, client_id="cas-c2", rpc_timeout_s=0.6)
            for t in range(1, 101):
                key = f"seat-{t}"

                async def racer(c: KVClient, val: str):
                    t0 = time.monotonic()
                    r = await c.cas(key, "", val)
                    return r, round((time.monotonic() - t0) * 1000.0, 3)

                (r1, l1), (r2, l2) = await asyncio.gather(racer(c1, "c1"), racer(c2, "c2"))
                winners = int(r1.ok) + int(r2.ok)
                cas_rows.append({
                    "trial": t,
                    "winners": winners,
                    "c1_ok": int(r1.ok),
                    "c2_ok": int(r2.ok),
                    "c1_latency_ms": l1,
                    "c2_latency_ms": l2,
                })
        finally:
            for n in nodes.values():
                await n.stop(0.05)

    overhead = measure_lamport_overhead()

    _write_csv(out_dir / "failover.csv", failover_rows)
    _write_csv(out_dir / "recovery.csv", recovery_rows)
    _write_csv(out_dir / "ordering.csv", ordering_rows)
    _write_csv(out_dir / "latency.csv", latency_rows)
    _write_csv(out_dir / "partition.csv", partition_rows)
    _write_csv(out_dir / "cas_trials.csv", cas_rows)

    summary = {
        "settings": {
            "nodes": 5,
            "majority": 3,
            "heartbeat_ms": 100,
            "election_min_ms": 500,
            "election_max_ms": 1000,
            "rpc_timeout_ms": 200,
            "runs": runs,
        },
        "leaders_per_term_max": leaders_per_term_max,
        "failover_ms": _stats([r["failover_ms"] for r in failover_rows]),
        "predicted_detection_ms": 550.0,
        "partition_failover_ms": _stats([r["partition_failover_ms"] for r in partition_rows]),
        "heal_to_converged_ms": _stats([r["heal_to_converged_ms"] for r in partition_rows]),
        "recovery_100keys_ms": _stats([r["catchup_ms"] for r in recovery_rows if r["keys_missed"] == 100]),
        "recovery_500keys_ms": _stats([r["catchup_ms"] for r in recovery_rows if r["keys_missed"] == 500]),
        "latency_ms": {
            op: _stats([r["latency_ms"] for r in latency_rows if r["op"] == op])
            for op in ("PUT", "GET_LINEARIZABLE", "GET_STALE")
        },
        "ordering": {
            "total_pairs": sum(r["causal_pairs"] for r in ordering_rows),
            "wall_violations": sum(r["wall_violations"] for r in ordering_rows),
            "lamport_violations": sum(r["lamport_violations"] for r in ordering_rows),
            "local_monotonic_violations": sum(r["local_monotonic_violations"] for r in ordering_rows),
        },
        "cas_100_trials": {
            "trials": len(cas_rows),
            "exact_one_winner": sum(1 for r in cas_rows if r["winners"] == 1),
            "c1_wins": sum(r["c1_ok"] for r in cas_rows),
            "c2_wins": sum(r["c2_ok"] for r in cas_rows),
        },
        "lamport_overhead": overhead,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    generate_charts(out_dir, failover_rows, latency_rows, ordering_rows, partition_rows)
    return summary


def generate_charts(
    out_dir: Path,
    failover_rows: list[dict[str, Any]],
    latency_rows: list[dict[str, Any]],
    ordering_rows: list[dict[str, Any]],
    partition_rows: list[dict[str, Any]],
) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # 1. Failover & partition recovery timings
    fig, ax = plt.subplots(figsize=(7, 4))
    runs = [r["run"] for r in failover_rows]
    ax.plot(runs, [r["failover_ms"] for r in failover_rows], marker="o", label="Leader crash failover (ms)")
    ax.plot(runs, [r["partition_failover_ms"] for r in partition_rows], marker="s", label="3/2 partition failover (ms)")
    ax.plot(runs, [r["heal_to_converged_ms"] for r in partition_rows], marker="^", label="Heal to converged (ms)")
    ax.axhline(550, color="gray", linestyle="--", label="Predicted detection (~550 ms)")
    ax.set_xlabel("Run")
    ax.set_ylabel("Time (ms)")
    ax.set_title("Failover and Partition Convergence Times (5-node Raft)")
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "chart_failover.png", dpi=150)
    plt.close(fig)

    # 2. Read/Write Latency Comparison
    fig, ax = plt.subplots(figsize=(6.5, 4))
    ops = ["PUT", "GET_LINEARIZABLE", "GET_STALE"]
    data = [[r["latency_ms"] for r in latency_rows if r["op"] == op] for op in ops]
    ax.boxplot(data, tick_labels=["PUT\n(Raft)", "GET\n(Linearizable)", "GET\n(Stale Local)"], showfliers=False)
    ax.set_ylabel("Latency (ms)")
    ax.set_title("Client Operation Latency: Raft vs Stale Local Read")
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "chart_latency.png", dpi=150)
    plt.close(fig)

    # 3. Ordering Violations under +5s Clock Skew
    fig, ax = plt.subplots(figsize=(6, 4))
    wall_v = sum(r["wall_violations"] for r in ordering_rows)
    lamp_v = sum(r["lamport_violations"] for r in ordering_rows)
    total = sum(r["causal_pairs"] for r in ordering_rows)
    bars = ax.bar(["Wall Clock\n(+5s skew)", "Lamport Clock\n(logical)"], [wall_v, lamp_v], color=["#d9534f", "#5cb85c"])
    for b in bars:
        ax.text(b.get_x() + b.get_width() / 2, b.get_height() + max(1, total * 0.01), str(int(b.get_height())), ha="center", va="bottom")
    ax.set_ylabel("Violated Causal Pairs")
    ax.set_title(f"Causal Ordering Violations ({total} matched RPC pairs)")
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_dir / "chart_ordering.png", dpi=150)
    plt.close(fig)


def main() -> int:
    parser = argparse.ArgumentParser(description="Measure cluster behavior and export CSVs/charts")
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--out", default="results")
    args = parser.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = asyncio.run(measure_cluster(args.runs, out_dir))
    print("\n=== MEASUREMENT SUMMARY ===")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
