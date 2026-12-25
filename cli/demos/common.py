"""Shared async helpers for fault-injection demos 1-5."""

from __future__ import annotations

import asyncio
import json
import statistics
import subprocess
from typing import Any, Mapping

import grpc

from cli.main import fetch_all_statuses
from proto import kv_pb2, kv_pb2_grpc


def pct_summary(values: list[float]) -> dict[str, float]:
    if not values:
        return {"count": 0, "median": 0.0, "max": 0.0, "min": 0.0}
    return {
        "count": len(values),
        "median": round(statistics.median(values), 3),
        "max": round(max(values), 3),
        "min": round(min(values), 3),
    }


async def wait_for_leader(
    nodes: Mapping[str, str],
    timeout_s: float = 6.0,
    exclude: set[str] | None = None,
) -> dict[str, Any]:
    exclude = exclude or set()
    deadline = asyncio.get_running_loop().time() + timeout_s
    while asyncio.get_running_loop().time() < deadline:
        statuses = await fetch_all_statuses(nodes)
        leaders = [
            st for st in statuses
            if st["up"] and st["role"] == "leader" and st["node_id"] not in exclude
        ]
        if len(leaders) == 1:
            return leaders[0]
        await asyncio.sleep(0.08)
    raise RuntimeError(f"No single leader elected within {timeout_s}s")


async def set_fault(
    addr: str,
    blocked_peers: list[str] | None = None,
    delay_ms: int = 0,
    drop_rate: float = 0.0,
    clock_offset_s: float = 0.0,
    timeout_s: float = 1.0,
) -> None:
    cfg = kv_pb2.FaultConfig(
        blocked_peers=blocked_peers or [],
        delay_ms=delay_ms,
        drop_rate=drop_rate,
        clock_offset_s=clock_offset_s,
    )
    async with grpc.aio.insecure_channel(addr) as ch:
        stub = kv_pb2_grpc.AdminStub(ch)
        await stub.SetFault(cfg, timeout=timeout_s)


async def clear_all_faults(nodes: Mapping[str, str]) -> None:
    await asyncio.gather(
        *[set_fault(addr) for addr in nodes.values()],
        return_exceptions=True,
    )


async def fetch_node_events(addr: str, after: int = 0, timeout_s: float = 1.5) -> list[dict[str, Any]]:
    try:
        async with grpc.aio.insecure_channel(addr) as ch:
            stub = kv_pb2_grpc.AdminStub(ch)
            rep = await stub.GetEvents(kv_pb2.EventsRequest(after=after), timeout=timeout_s)
            return [json.loads(line) for line in rep.json_lines]
    except Exception:
        return []


async def fetch_all_events(nodes: Mapping[str, str]) -> list[dict[str, Any]]:
    batches = await asyncio.gather(*[fetch_node_events(addr) for addr in nodes.values()])
    return [ev for batch in batches for ev in batch]


def docker_compose_stop(node_id: str) -> None:
    subprocess.run(["docker", "compose", "stop", node_id], check=True)


def docker_compose_start(node_id: str) -> None:
    subprocess.run(["docker", "compose", "start", node_id], check=True)
