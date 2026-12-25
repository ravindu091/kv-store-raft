"""One console for keys, node controls, live events, and assignment demos."""
import asyncio
import json
import subprocess
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import grpc

from cli.client import KVClient
from cli.main import cmd_demo, fetch_all_statuses
from cli.demos.common import clear_all_faults, set_fault
from node.config import DEFAULT_CLIENT_NODES
from proto import kv_pb2, kv_pb2_grpc

ROOT = Path(__file__).resolve().parent.parent
NODES = dict(DEFAULT_CLIENT_NODES)
IMPORTANT = {"node_start", "node_stop", "storage_restored", "recovery_complete",
             "election_start", "became_leader", "step_down", "fault_set"}


def stamp():
    return time.strftime("%H:%M:%S")


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True)


def choose_node():
    node = input("Node (node1 to node5): ").strip().lower()
    if node not in NODES:
        raise ValueError("Unknown node")
    return node


def client():
    # A fresh ID prevents sequence numbers from colliding with earlier sessions.
    return KVClient(nodes=NODES, client_id="console-" + uuid.uuid4().hex)


def print_result(res):
    print(json.dumps({"time": stamp(), "ok": res.ok, "value": res.value,
                      "error": res.error, "leader": res.leader_id,
                      "lamport": res.lamport}, indent=2))


async def overview():
    print("\nNODE    STATE ROLE       TERM  LEADER  LOG  COMMIT  APPLIED")
    for s in await fetch_all_statuses(NODES):
        if not s["up"]:
            print(f"{s['node_id']:<8}DOWN")
        else:
            print(f"{s['node_id']:<8}UP    {s['role']:<10} {s['term']:<5} "
                  f"{(s['leader_id'] or '-'):<7} {s['last_log_index']:<4} "
                  f"{s['commit_index']:<7} {s['last_applied']}")


async def events_once(cursors, quiet=False):
    for nid, addr in NODES.items():
        try:
            async with grpc.aio.insecure_channel(addr) as ch:
                stub = kv_pb2_grpc.AdminStub(ch)
                reply = await stub.GetEvents(
                    kv_pb2.EventsRequest(after=cursors.get(nid, 0)), timeout=0.4)
            if int(reply.last) < cursors.get(nid, 0):
                # A restarted node begins a new event sequence.
                async with grpc.aio.insecure_channel(addr) as ch:
                    reply = await kv_pb2_grpc.AdminStub(ch).GetEvents(
                        kv_pb2.EventsRequest(after=0), timeout=0.4)
            for line in reply.json_lines:
                event = json.loads(line)
                kind = event.get("kind")
                if kind in IMPORTANT or (not quiet and kind in ("kv_res", "commit", "apply")):
                    details = {k: event[k] for k in ("term", "key", "op", "ok", "error",
                               "leader_id", "commit_index", "index", "blocked_peers",
                               "clock_offset_s") if k in event}
                    print(f"[{stamp()}] {nid} L={event.get('lamport')} {kind} {details}", flush=True)
            cursors[nid] = int(reply.last)
        except (grpc.aio.AioRpcError, ValueError):
            pass


async def monitor(stop, quiet=False):
    cursors = {}
    previous = {}
    # Begin at the current cursor so a live view shows new events.
    for nid, addr in NODES.items():
        try:
            async with grpc.aio.insecure_channel(addr) as ch:
                reply = await kv_pb2_grpc.AdminStub(ch).GetEvents(
                    kv_pb2.EventsRequest(), timeout=0.4)
                cursors[nid] = int(reply.last)
        except grpc.aio.AioRpcError:
            cursors[nid] = 0
    while not stop.is_set():
        for status in await fetch_all_statuses(NODES):
            nid = status["node_id"]
            state = (status["role"], status.get("term"), status.get("leader_id"))
            if previous.get(nid) != state:
                print(f"[{stamp()}] {nid} state={state[0]} term={state[1]} "
                      f"leader={state[2] or '-'}", flush=True)
                previous[nid] = state
        await events_once(cursors, quiet)
        try:
            await asyncio.wait_for(stop.wait(), timeout=0.6)
        except asyncio.TimeoutError:
            pass


async def with_monitor(action):
    stop = asyncio.Event()
    task = asyncio.create_task(monitor(stop, quiet=True))
    try:
        # Give the monitor time to establish its initial cursors.
        await asyncio.sleep(0.5)
        await action()
    finally:
        stop.set()
        await task


async def key_action(choice):
    c = client()
    if choice == "4":
        res = await c.execute(kv_pb2.Command(op="LIST"))
        if not res.ok:
            print_result(res)
            return
        values = json.loads(res.value)
        print(f"\nStored keys: {len(values)}")
        for key, value in sorted(values.items()):
            print(f"{key} = {value}")
        return
    key = input("Key: ").strip()
    if not key:
        raise ValueError("Key cannot be empty")
    if choice == "2":
        value = input("Value: ")
        print_result(await c.put(key, value))
    elif choice == "3":
        print_result(await c.get(key))
    else:
        expected = input("Expected value (empty creates if absent): ")
        value = input("New value: ")
        print_result(await c.cas(key, expected, value))


async def traffic():
    count = int(input("Clients [3]: ").strip() or "3")
    ops = int(input("Writes per client [5]: ").strip() or "5")
    if count < 1 or ops < 1:
        raise ValueError("Counts must be positive")
    run_id = uuid.uuid4().hex[:6]
    async def worker(i):
        c = client()
        for j in range(ops):
            key = f"{run_id}-c{i}-{j}"
            for op in ("PUT", "GET"):
                t = time.monotonic()
                res = await (c.put(key, f"value-{i}-{j}") if op == "PUT" else c.get(key))
                print(json.dumps({"time": stamp(), "client": i, "op": op, "key": key,
                                  "ok": res.ok, "value": res.value, "error": res.error,
                                  "latency_ms": round((time.monotonic()-t)*1000, 2)}), flush=True)
    await asyncio.gather(*(worker(i + 1) for i in range(count)))


async def run_demo(number):
    async def action():
        rc = await cmd_demo(SimpleNamespace(nodes=None, number=number))
        print("Demo", "PASS" if rc == 0 else "FAIL")
    await with_monitor(action)


async def partition():
    # The demo uses the fixed five-node cluster.
    minority = input("Two minority nodes (e.g. node1,node2): ").strip().split(",")
    minority = [n.strip() for n in minority]
    if len(set(minority)) != 2 or any(n not in NODES for n in minority):
        raise ValueError("Enter two distinct node IDs")
    majority = [n for n in NODES if n not in minority]
    try:
        await asyncio.gather(
            *(set_fault(NODES[n], blocked_peers=majority) for n in minority),
            *(set_fault(NODES[n], blocked_peers=minority) for n in majority))
    except Exception:
        await clear_all_faults(NODES)
        raise
    print("Partition active. Use Heal to restore communication.")


async def live():
    stop = asyncio.Event()
    task = asyncio.create_task(monitor(stop))
    try:
        while True:
            await overview()
            try:
                await asyncio.wait_for(stop.wait(), timeout=2)
            except asyncio.TimeoutError:
                pass
    finally:
        stop.set()
        await task


def main():
    while True:
        print("\n=== KV Store Manager ===")
        print("1 Node status      2 Store key      3 Read key")
        print("4 View all keys    5 Compare-and-set")
        print("6 Stop node        7 Power up node")
        print("8 Live events      9 Run demo")
        print("10 Concurrent clients  11 Partition  12 Heal")
        print("0 Exit")
        try:
            choice = input("> ").strip()
            if choice == "0":
                return
            if choice == "1":
                asyncio.run(overview())
            elif choice in ("2", "3", "4", "5"):
                asyncio.run(key_action(choice))
            elif choice in ("6", "7"):
                nid = choose_node()
                compose(*(("stop", nid) if choice == "6" else ("up", "-d", nid)))
                asyncio.run(overview())
            elif choice == "8":
                print("Live view. Press Ctrl+C to return.")
                try:
                    asyncio.run(live())
                except KeyboardInterrupt:
                    print("\nReturning to menu.")
            elif choice == "9":
                print("1 Leader failure  2 Partition  3 Clock skew  4 Recovery  5 Conflicts")
                number = int(input("Demo: "))
                if number not in range(1, 6):
                    raise ValueError("Choose a demo from 1 to 5")
                asyncio.run(run_demo(number))
            elif choice == "10":
                asyncio.run(traffic())
            elif choice == "11":
                asyncio.run(partition())
            elif choice == "12":
                asyncio.run(clear_all_faults(NODES))
                print("Fault settings cleared on reachable nodes.")
            else:
                print("Choose an option from the menu.")
        except (ValueError, OSError, RuntimeError, subprocess.CalledProcessError,
                grpc.aio.AioRpcError) as exc:
            print("Error:", exc)
        except EOFError:
            return


if __name__ == "__main__":
    main()

