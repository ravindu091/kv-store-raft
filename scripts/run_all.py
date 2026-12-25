"""Automated test runner executing pytest and repeated runs of demos 1-5 (M3)."""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from cli.demos.demo1 import run_demo1
from cli.demos.demo2 import run_demo2
from cli.demos.demo3 import run_demo3
from cli.demos.demo4 import run_demo4
from cli.demos.demo5 import run_demo5
from node.config import DEFAULT_CLIENT_NODES, NodeConfig
from node.server import NodeServer


async def run_embedded_suite(runs: int, demo4_keys: int, demo5_trials: int) -> dict[str, Any]:
    counts: dict[str, dict[str, int]] = {f"demo{i}": {"pass": 0, "fail": 0} for i in range(1, 6)}

    for r in range(1, runs + 1):
        print(f"\n========== Embedded Run {r}/{runs} ==========", flush=True)
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            base = 56000 + (r * 10)
            ports = {f"node{i}": base + i for i in range(1, 6)}
            peers = {nid: f"127.0.0.1:{p}" for nid, p in ports.items()}

            def make_node(nid: str) -> NodeServer:
                return NodeServer(
                    NodeConfig(
                        node_id=nid,
                        listen_port=ports[nid],
                        peers=peers,
                        data_dir=str(tmp / nid),
                        heartbeat_ms=50,
                        election_min_ms=250,
                        election_max_ms=500,
                        rpc_timeout_ms=150,
                    ),
                    echo_stdout=False,
                )

            nodes = {nid: make_node(nid) for nid in ports}
            for n in nodes.values():
                await n.start()

            async def stop_fn(nid: str) -> None:
                await nodes[nid].stop(0.08)

            async def start_fn(nid: str) -> None:
                nodes[nid] = make_node(nid)
                await nodes[nid].start()

            try:
                results = {
                    "demo1": await run_demo1(peers, write_count=15, stop_fn=stop_fn, start_fn=start_fn),
                    "demo2": await run_demo2(peers),
                    "demo3": await run_demo3(peers, writes=10),
                    "demo4": await run_demo4(peers, key_count=demo4_keys, stop_fn=stop_fn, start_fn=start_fn),
                    "demo5": await run_demo5(peers, trials=demo5_trials),
                }
                for name, rc in results.items():
                    counts[name]["pass" if rc == 0 else "fail"] += 1
            finally:
                for n in nodes.values():
                    await n.stop(0.08)

    return counts


async def run_docker_suite(runs: int, demo4_keys: int, demo5_trials: int) -> dict[str, Any]:
    counts: dict[str, dict[str, int]] = {f"demo{i}": {"pass": 0, "fail": 0} for i in range(1, 6)}
    nodes = dict(DEFAULT_CLIENT_NODES)

    for r in range(1, runs + 1):
        print(f"\n========== Docker Run {r}/{runs} ==========", flush=True)
        results = {
            "demo1": await run_demo1(nodes, write_count=20),
            "demo2": await run_demo2(nodes),
            "demo3": await run_demo3(nodes, writes=15),
            "demo4": await run_demo4(nodes, key_count=demo4_keys),
            "demo5": await run_demo5(nodes, trials=demo5_trials),
        }
        for name, rc in results.items():
            counts[name]["pass" if rc == 0 else "fail"] += 1

    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run pytest and repeated fault demos 1-5")
    parser.add_argument("--mode", choices=["embedded", "docker"], default="embedded")
    parser.add_argument("--runs", type=int, default=10, help="Repetitions per demo")
    parser.add_argument("--demo4-keys", type=int, default=100, help="Keys written in Demo 4 (use 500 for full live demo)")
    parser.add_argument("--demo5-trials", type=int, default=25, help="Trials in Demo 5 (use 100 for full live demo)")
    parser.add_argument("--skip-pytest", action="store_true")
    parser.add_argument("--out", default="", help="Optional JSON summary output path")
    args = parser.parse_args(argv)

    if not args.skip_pytest:
        print("=== Running pytest suite ===", flush=True)
        rc = subprocess.call([sys.executable, "-m", "pytest", "-v"], cwd=REPO_ROOT)
        if rc != 0:
            print("pytest failed; aborting demo runs.", file=sys.stderr)
            return rc

    if args.mode == "docker":
        counts = asyncio.run(run_docker_suite(args.runs, args.demo4_keys, args.demo5_trials))
    else:
        counts = asyncio.run(run_embedded_suite(args.runs, args.demo4_keys, args.demo5_trials))

    print("\n=== RUN_ALL SUMMARY ===")
    print(json.dumps({"mode": args.mode, "runs": args.runs, "results": counts}, indent=2))
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps({"mode": args.mode, "runs": args.runs, "results": counts}, indent=2), encoding="utf-8")

    all_passed = all(c["fail"] == 0 for c in counts.values())
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
