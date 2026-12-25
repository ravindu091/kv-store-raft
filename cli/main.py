"""Main CLI entrypoint for cluster interaction, watch views, and demos (M1)."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from typing import Mapping

import grpc

from cli.client import KVClient
from node.config import DEFAULT_CLIENT_NODES
from proto import kv_pb2, kv_pb2_grpc


def parse_nodes_arg(raw: str | None) -> dict[str, str]:
    if not raw:
        return dict(DEFAULT_CLIENT_NODES)
    nodes: dict[str, str] = {}
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        nid, addr = part.split("=", 1)
        nodes[nid.strip()] = addr.strip()
    return nodes


async def fetch_status(node_id: str, addr: str, timeout_s: float = 0.5) -> dict:
    try:
        async with grpc.aio.insecure_channel(addr) as ch:
            stub = kv_pb2_grpc.AdminStub(ch)
            st = await stub.GetStatus(kv_pb2.Empty(), timeout=timeout_s)
            return {
                "up": True,
                "node_id": st.node_id,
                "role": st.role,
                "term": st.term,
                "leader_id": st.leader_id,
                "lamport": st.lamport,
                "last_log_index": st.last_log_index,
                "commit_index": st.commit_index,
                "last_applied": st.last_applied,
                "peers": dict(st.peers),
            }
    except Exception:
        return {"up": False, "node_id": node_id, "role": "DOWN"}


async def fetch_all_statuses(nodes: Mapping[str, str], timeout_s: float = 0.5) -> list[dict]:
    tasks = [fetch_status(nid, addr, timeout_s) for nid, addr in sorted(nodes.items())]
    return list(await asyncio.gather(*tasks))


async def cmd_status(args: argparse.Namespace) -> int:
    nodes = parse_nodes_arg(args.nodes)
    statuses = await fetch_all_statuses(nodes)
    print(f"{'NODE':<7} {'ROLE':<10} {'TERM':<5} {'LEADER':<7} {'LAMPORT':<8} {'LOG':<5} {'COMMIT':<7} {'APPLIED':<7}")
    print("-" * 64)
    for st in statuses:
        if not st["up"]:
            print(f"{st['node_id']:<7} {'DOWN':<10}")
            continue
        print(
            f"{st['node_id']:<7} {st['role']:<10} {st['term']:<5} "
            f"{(st['leader_id'] or '-'):<7} {st['lamport']:<8} "
            f"{st['last_log_index']:<5} {st['commit_index']:<7} {st['last_applied']:<7}"
        )
    return 0


async def cmd_kv(args: argparse.Namespace) -> int:
    nodes = parse_nodes_arg(args.nodes)
    client = KVClient(nodes=nodes, client_id=args.client)
    if args.command == "put":
        cmd = kv_pb2.Command(op="PUT", key=args.key, value=args.value)
    elif args.command == "get":
        cmd = kv_pb2.Command(op="GET", key=args.key, stale=bool(args.stale))
    elif args.command == "cas":
        cmd = kv_pb2.Command(op="CAS", key=args.key, expected=args.expected, value=args.value)
    else:
        raise ValueError(f"Unknown command: {args.command}")

    target = getattr(args, "node", None)
    t0 = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())
    res = await client.execute(cmd, target_node=target)
    obs = client.observations[-1]
    print(
        json.dumps(
            {
                "ts": t0,
                "client_id": obs.client_id,
                "seq": obs.seq,
                "op": obs.op,
                "key": obs.key,
                "node": obs.node_id,
                "ok": res.ok,
                "value": res.value,
                "error": res.error,
                "leader_id": res.leader_id,
                "lamport": res.lamport,
                "latency_ms": obs.latency_ms,
                "stale": bool(getattr(args, "stale", False)),
            }
        )
    )
    return 0 if res.ok else 1


async def cmd_fault(args: argparse.Namespace) -> int:
    nodes = parse_nodes_arg(args.nodes)
    addr = nodes[args.node]
    blocked = [p.strip() for p in args.block.split(",") if p.strip()] if args.block else []
    cfg = kv_pb2.FaultConfig(
        blocked_peers=blocked,
        delay_ms=args.delay_ms,
        drop_rate=args.drop_rate,
        clock_offset_s=args.clock_offset,
    )
    async with grpc.aio.insecure_channel(addr) as ch:
        stub = kv_pb2_grpc.AdminStub(ch)
        await stub.SetFault(cfg, timeout=1.0)
    print(f"Applied fault config on {args.node}: blocked={blocked} delay_ms={args.delay_ms} drop_rate={args.drop_rate} clock_offset_s={args.clock_offset}")
    return 0


async def cmd_concurrent(args: argparse.Namespace) -> int:
    nodes = parse_nodes_arg(args.nodes)

    async def worker(cid: str) -> list[dict]:
        client = KVClient(nodes=nodes, client_id=cid)
        out: list[dict] = []
        for i in range(args.ops):
            key = f"{args.prefix}-{cid}-{i}"
            val = f"{cid}-{i}"
            res = await client.put(key, val)
            obs = client.observations[-1]
            row = {
                "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime()),
                "client_id": obs.client_id,
                "seq": obs.seq,
                "op": obs.op,
                "key": obs.key,
                "node": obs.node_id,
                "ok": res.ok,
                "value": res.value,
                "error": res.error,
                "leader_id": res.leader_id,
                "lamport": res.lamport,
                "latency_ms": obs.latency_ms,
            }
            print(json.dumps(row), flush=True)
            out.append(row)
        return out

    results = await asyncio.gather(*[worker(f"c{i + 1}") for i in range(args.clients)])
    all_rows = [r for batch in results for r in batch]
    ok_count = sum(1 for r in all_rows if r["ok"])
    print(f"# Concurrent summary: {ok_count}/{len(all_rows)} succeeded across {args.clients} clients", file=sys.stderr)
    return 0 if ok_count == len(all_rows) else 1


async def cmd_dashboard(args: argparse.Namespace) -> int:
    from cli.views.dashboard_view import watch_dashboard

    nodes = parse_nodes_arg(args.nodes)
    await watch_dashboard(
        nodes,
        interval_s=args.interval,
        no_color=bool(args.no_color),
        max_ticks=1 if args.once else None,
    )
    return 0


async def cmd_watch(args: argparse.Namespace) -> int:
    nodes = parse_nodes_arg(args.nodes)
    view = args.view
    if view == "all":
        from cli.views.dashboard_view import watch_dashboard

        await watch_dashboard(nodes, interval_s=args.interval)
    elif view == "time":
        from cli.views.time_view import watch_time

        await watch_time(nodes, interval_s=args.interval)
    elif view == "consensus":
        from cli.views.consensus_view import watch_consensus

        await watch_consensus(nodes, interval_s=args.interval)
    elif view == "fault":
        from cli.views.fault_view import watch_fault

        await watch_fault(nodes, interval_s=args.interval)
    elif view == "replication":
        from cli.views.replication_view import watch_replication

        await watch_replication(nodes, interval_s=args.interval)
    else:
        print(f"Unknown view: {view}", file=sys.stderr)
        return 1
    return 0


async def cmd_demo(args: argparse.Namespace) -> int:
    nodes = parse_nodes_arg(args.nodes)
    num = args.number
    if num == 1:
        from cli.demos.demo1 import run_demo1

        return await run_demo1(nodes)
    if num == 2:
        from cli.demos.demo2 import run_demo2

        return await run_demo2(nodes)
    if num == 3:
        from cli.demos.demo3 import run_demo3

        return await run_demo3(nodes)
    if num == 4:
        from cli.demos.demo4 import run_demo4

        return await run_demo4(nodes)
    if num == 5:
        from cli.demos.demo5 import run_demo5

        return await run_demo5(nodes)
    print(f"Invalid demo number: {num} (expected 1-5)", file=sys.stderr)
    return 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m cli.main",
        description="CLI for the SCS2314 Fault-Tolerant Distributed KV Store",
    )
    parser.add_argument(
        "--nodes",
        default=None,
        help="Comma-separated node map, e.g. node1=localhost:5001,node2=localhost:5002",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("status", help="Show status of all cluster nodes")

    p_put = sub.add_parser("put", help="Write a key-value pair")
    p_put.add_argument("key")
    p_put.add_argument("value")
    p_put.add_argument("--client", default="c1")
    p_put.add_argument("--node", default=None)

    p_get = sub.add_parser("get", help="Read a key (linearizable by default)")
    p_get.add_argument("key")
    p_get.add_argument("--stale", action="store_true", help="Read local store without Raft")
    p_get.add_argument("--node", default=None)
    p_get.add_argument("--client", default="c1")

    p_cas = sub.add_parser("cas", help="Compare-and-set a key")
    p_cas.add_argument("key")
    p_cas.add_argument("expected")
    p_cas.add_argument("value")
    p_cas.add_argument("--client", default="c1")
    p_cas.add_argument("--node", default=None)

    p_fault = sub.add_parser("fault", help="Inject faults on a node via Admin.SetFault")
    p_fault.add_argument("node")
    p_fault.add_argument("--block", default="", help="Comma-separated peer IDs to block")
    p_fault.add_argument("--delay-ms", type=int, default=0)
    p_fault.add_argument("--drop-rate", type=float, default=0.0)
    p_fault.add_argument("--clock-offset", type=float, default=0.0)

    p_conc = sub.add_parser("concurrent", help="Run multiple concurrent clients with timestamped logs")
    p_conc.add_argument("--clients", type=int, default=3)
    p_conc.add_argument("--ops", type=int, default=5)
    p_conc.add_argument("--prefix", default="conc")

    p_dash = sub.add_parser("dashboard", help="Live all-nodes status dashboard in CMD")
    p_dash.add_argument("--interval", type=float, default=0.4, help="Refresh interval in seconds")
    p_dash.add_argument("--no-color", action="store_true", help="Disable ANSI colors")
    p_dash.add_argument("--once", action="store_true", help="Render one frame and exit")

    p_watch = sub.add_parser("watch", help="Watch a live CLI view")
    p_watch.add_argument("--view", required=True, choices=["all", "time", "consensus", "fault", "replication"])
    p_watch.add_argument("--interval", type=float, default=0.5)

    p_demo = sub.add_parser("demo", help="Run fault-injection demo 1-5")
    p_demo.add_argument("number", type=int, choices=[1, 2, 3, 4, 5])

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "status":
        return asyncio.run(cmd_status(args))
    if args.command in ("put", "get", "cas"):
        return asyncio.run(cmd_kv(args))
    if args.command == "fault":
        return asyncio.run(cmd_fault(args))
    if args.command == "concurrent":
        return asyncio.run(cmd_concurrent(args))
    if args.command == "dashboard":
        return asyncio.run(cmd_dashboard(args))
    if args.command == "watch":
        return asyncio.run(cmd_watch(args))
    if args.command == "demo":
        return asyncio.run(cmd_demo(args))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
