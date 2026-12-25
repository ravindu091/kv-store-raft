# SCS2314 Fault-Tolerant Distributed Key-Value Store

A 5-node fault-tolerant, linearizable key-value store implemented from scratch in Python 3.12 (`grpc.aio` + Protocol Buffers + Docker Compose) for **SCS2314 Middleware Architecture**.

- **Architecture:** Client-server replicated cluster of 5 nodes (majority = 3, tolerates up to 2 failures).
- **Consistency model:** Linearizability (`PUT`, `CAS`, and default `GET` go through the Raft log). Optional `GET --stale` reads any node's local store directly so the freshness vs latency trade-off can be measured.
- **No consensus frameworks used:** Lamport clocks, Raft consensus, failure detection, atomic durable storage, fault injection, and the idempotent KV state machine are all implemented directly in `node/`.

---

## Quick Start (Fresh Clone)

### 1. Start the 5-node cluster (Docker Compose)

```bash
docker compose up --build -d
docker compose ps
```

Host ports `5001`–`5005` map to `node1`–`node5` (port `5000` inside the Docker `kvnet` network). Persistent volumes (`node1_data`–`node5_data`) preserve Raft term, vote, log, and event logs across container stops and restarts.

### 2. Install the host CLI dependencies

```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\python -m pip install -r requirements-dev.txt
# Linux/macOS:
# .venv/bin/pip install -r requirements-dev.txt
```

*(Proto stubs are already committed in `proto/`. To regenerate them after changing `proto/kv.proto`, run `python scripts/generate_proto.py`.)*

### 3. Interact with the cluster

```bash
# Check status of all 5 nodes
python -m cli.main status

# Write, linearizable read, stale local read, compare-and-set
python -m cli.main put seat A --client c1
python -m cli.main get seat
python -m cli.main get seat --stale --node node3
python -m cli.main cas seat A B --client c2

# Run concurrent clients with timestamped JSONL observations
python -m cli.main concurrent --clients 4 --ops 5

# Live all-nodes CMD status dashboard (flicker-free ANSI, Ctrl+C to exit)
python -m cli.main dashboard
# Options: --interval 0.4  --no-color  --once

# Individual live watch views (all, time, consensus, fault, replication)
python -m cli.main watch --view all
python -m cli.main watch --view time
python -m cli.main watch --view consensus
python -m cli.main watch --view fault
python -m cli.main watch --view replication
```

---

## Fault Injection & Demos

### Manual fault injection

```bash
# Stop / restart a node container (crash fault)
docker compose stop node1
docker compose start node1

# Partition, delay, drop, or skew a node's wall clock via Admin.SetFault
python -m cli.main fault node1 --block node3,node4,node5
python -m cli.main fault node2 --delay-ms 100 --drop-rate 0.2
python -m cli.main fault node1 --clock-offset 5.0
# Clear faults on a node:
python -m cli.main fault node1
```

Network faults are enforced inside `node/transport.py` so the host CLI can still reach minority-partition nodes and inspect their state. Wall-clock skew only affects `Faults.now()`; all Raft timers (`heartbeat = 100 ms`, `election timeout = 500–1000 ms`, `RPC deadline = 200 ms`) strictly use `time.monotonic()`.

### Five required demos

```bash
python -m cli.main demo 1   # Kill leader during writes (docker compose stop/start)
python -m cli.main demo 2   # Partition 3/2 (old leader in minority), then heal
python -m cli.main demo 3   # Skew one node's clock by +5 s and analyze ordering
python -m cli.main demo 4   # Stop follower, write 500 keys, restart & catch up
python -m cli.main demo 5   # Two concurrent clients CAS same key (100 trials)
```

---

## Tests, Automated Runner & Measurements

```bash
# Unit + integration tests (runs in-process over real grpc.aio sockets)
python -m pytest -v

# Repeated stress test across all 5 demos (embedded or docker mode)
python scripts/run_all.py --mode embedded --runs 10
python scripts/run_all.py --mode docker --runs 10 --demo4-keys 500 --demo5-trials 100

# Offline ordering analysis on event logs
python scripts/analyze_ordering.py data/node1/events.jsonl data/node2/events.jsonl

# Reproduce benchmarks, CSVs, and charts under results/
python scripts/measure.py --runs 10 --out results
```

### Measured Highlights (`results/summary.json`)

| Metric | Measured Result |
|---|---|
| Max leaders per term across all runs | `1` (0 split brains) |
| Leader crash failover (`100 ms` hb, `500–1000 ms` timeout, N=10) | median `1214.1 ms`, min `615.4 ms`, max `1313.7 ms` |
| 3/2 partition failover (N=10) | median `828.3 ms`, min `588.5 ms`, max `1535.1 ms` |
| Partition heal to converged (N=10) | median `108.4 ms`, max `200.6 ms` |
| Follower catch-up after 100 missed keys (N=9) | median `157.1 ms`, max `165.9 ms` |
| Follower catch-up after 500 missed keys (N=1) | `344.0 ms` |
| `PUT` latency (Raft majority, N=130) | median `35.7 ms`, max `111.5 ms` |
| `GET` linearizable latency (Raft, N=130) | median `36.6 ms`, max `55.5 ms` |
| `GET --stale` local latency (N=130) | median `4.1 ms`, max `15.8 ms` (~8.9× faster) |
| Causal ordering under +5 s skew (5,385 pairs) | `490` wall-clock violations, **`0`** Lamport violations |
| Lamport clock overhead (200k ops) | `122.9 ns/tick`, `167.5 ns/update`, `+3 bytes/msg` (at `lamport=1000`) |
| Concurrent CAS (100 trials) | `100/100` exact one winner (`c1=61`, `c2=39`) |

---

## Architecture & Role Ownership

| Role | Mechanism | Files |
|---|---|---|
| **M1** | Time & Event Ordering (Lamport clock, JSON event log, ordering analyzer, Demo 3) | `node/clock.py`, `node/events.py`, `cli/main.py`, `cli/views/time_view.py`, `cli/demos/demo3.py`, `scripts/analyze_ordering.py`, `tests/test_clock.py` |
| **M2** | Consensus (Raft election, terms, log matching, commit, NOOP, Demo 2) | `proto/kv.proto`, `node/raft.py`, `cli/views/consensus_view.py`, `cli/demos/demo2.py`, `tests/test_raft.py` |
| **M3** | Fault Tolerance & Recovery (monotonic timers, atomic `fsync` storage, faults, transport, Docker, Demos 1 & 4) | `node/server.py`, `node/config.py`, `node/detector.py`, `node/storage.py`, `node/faults.py`, `node/transport.py`, `Dockerfile`, `docker-compose.yml`, `requirements.txt`, `cli/views/fault_view.py`, `cli/demos/demo1.py`, `cli/demos/demo4.py`, `tests/test_storage.py`, `scripts/run_all.py` |
| **M4** | Replication & Consistency (linearizable KV state machine, idempotency `(client_id, seq)`, CAS, retries, stale reads, Demo 5) | `node/kvstore.py`, `node/kv_service.py`, `cli/client.py`, `cli/views/replication_view.py`, `cli/demos/demo5.py`, `tests/test_kvstore.py`, `README.md` |

## Limitations

- No log compaction / snapshotting (logs grow unbounded in memory and on disk).
- No dynamic cluster membership changes (fixed 5-node cluster configuration).
- No Raft PreVote extension (healing a partition or restarting an isolated node can trigger one extra election because isolated nodes raise their term).
- Linearizable reads go through the Raft log rather than using a ReadIndex/lease optimization.
- Followers track peer liveness only from RPCs received from the leader, so other followers appear as `suspected` in the fault view during steady state.
- `KVStore` retains client dedup entries in memory per `(client_id, seq)` and replays them from the persisted Raft log on restart.

## Unified CLI manager

From the repository root, run `python -m cli.manager`.
Start the cluster first with `docker compose up --build -d`. Rebuild after
updating the node code so the View all keys command is available.

The menu supports storing, reading and listing keys, compare-and-set, stopping
and starting individual nodes, live events, concurrent clients, partition and
heal controls, and all five assignment demos. Use Ctrl+C to leave the live
view. Node controls and demos use Docker Compose.
