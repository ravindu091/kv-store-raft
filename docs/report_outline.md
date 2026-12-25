# SCS2314 Final Report Draft Outline

> Replace placeholders (`<...>`) with your group's details before exporting the final PDF.

## Group Information
- **Member 1 (Time & Ordering):** `<Name>`, `<Index>`, `<Email>`
- **Member 2 (Consensus):** `<Name>`, `<Index>`, `<Email>`
- **Member 3 (Fault Tolerance):** `<Name>`, `<Index>`, `<Email>`
- **Member 4 (Replication & Consistency):** `<Name>`, `<Index>`, `<Email>`
- **Git Repository:** `<URL>`
- **YouTube Demo Video (≤15 min):** `<URL>`

---

## Part A: Group Section

### 1. Architecture & Justification
- **Domain:** Replicated Key-Value Store (with `PUT`, `GET`, `CAS`, `NOOP`, and optional `--stale` `GET`).
- **Chosen architecture:** Client-server replicated cluster of 5 nodes (`node1`–`node5`) over gRPC (`grpc.aio`), with majority quorum = 3 (tolerates up to 2 node failures).
- **Why Raft + client-server:** Clear separation of consensus, failure detection, and replication; linearizability is enforced cleanly via a single leader and totally ordered log.
- **Alternatives rejected:**
  - *Peer-to-peer (consistent hashing + gossip):* Better for extreme horizontal scale, but adds conflict resolution complexity (e.g., CRDTs/LWW) where strong `CAS` semantics are difficult.
  - *Hybrid (metadata cluster + storage peers):* Unnecessary operational split for a small-state KV store.
  - *ZooKeeper/etcd/Consul frameworks:* Rejected because building core Raft, Lamport clocks, and replication directly gives full control and satisfies the "implement the core yourselves" rule.

### 2. Shared Interfaces & Integration
- Exact gRPC contract defined in `proto/kv.proto`:
  - `Raft`: `RequestVote`, `AppendEntries`
  - `KV`: `Execute`
  - `Admin`: `GetStatus`, `GetEvents`, `SetFault`
- Intra-node flow:
  - Client `Execute(cmd)` → `KVService` (M4) updates Lamport clock (M1) → `Raft.propose(cmd)` (M2) → atomic persist via `Storage.save()` (M3) → `Transport.call()` (M3) replicates to peers → majority commit → `KVStore.apply()` (M4) → reply stamped with Lamport time (M1).
- Fault injection: crashes via `docker compose stop/start`; network partition, delay, drop, and wall-clock skew via `Admin.SetFault` inside `node/transport.py` and `node/faults.py` so the host CLI can still observe minority nodes.

### 3. Fault-Test Results Summary (from `results/summary.json`)
- Include generated charts:
  - `results/chart_failover.png`
  - `results/chart_latency.png`
  - `results/chart_ordering.png`
- Raw data CSVs: `failover.csv`, `partition.csv`, `recovery.csv`, `latency.csv`, `ordering.csv`, `cas_trials.csv`.
- Automated stress suite (`results/day7_run_all.json`): `10/10` passes for Demos 1–5 (`24/24` pytest tests passing).

| Demo | Test | Measured Result | Pass Criteria |
|---|---|---|---|
| Demo 1 | Kill leader during writes | Failover median `1214.1 ms` (min `615.4 ms`, max `1313.7 ms`); `0` lost writes | Writes resume; 0 lost; 0 duplicated |
| Demo 2 | Partition 3/2, heal | Partition failover median `828.3 ms`; heal median `108.4 ms`; minority write rejected; stale read returned old value | Only majority commits; logs converge |
| Demo 3 | Skew clock +5.0 s | `490` wall violations vs `0` Lamport violations across `5,385` pairs; leader unchanged | 0 Lamport violations; election unaffected |
| Demo 4 | Stop follower, write keys, restart | 100 keys catch-up median `157.1 ms`; 500 keys `344.0 ms`; `0` mismatches | Matches leader key-for-key |
| Demo 5 | Concurrent conflicting CAS (100 trials) | `100/100` exact one winner (`c1=61`, `c2=39`) | Exactly one winner every trial |

### 4. Known Limitations
- No snapshots / log compaction.
- No dynamic membership changes.
- No PreVote extension (healing a partition or restarting an isolated node can trigger one extra election).
- Normal linearizable reads go through the Raft log instead of ReadIndex/leases.

---

## Part B: Individual Sections (Outline + Evidence)

### Member 1: Time and Event Ordering
- **Design:** `LamportClock` (`tick()`, `update(n) = max(L, n) + 1`, total order tie-breaker `(lamport, node_id)`), structured `EventLog` recording both skewed `wall_time` and `lamport` + `mono_time` with monotonic event `seq` (and `req_seq` kept separate to prevent sequence collisions).
- **Trade-offs & Limits:** `L(a) < L(b)` does not imply `a → b`; cannot detect concurrency without upgrading to vector clocks (which grow `O(N)` per message).
- **Measured Evidence:** Under +5 s clock skew, `490` / `5,385` causal RPC pairs inverted by wall time vs **`0`** by Lamport time (`0` local monotonic violations). Overhead: `122.9 ns/tick`, `167.5 ns/update`, `+3 bytes` per message (at `lamport=1000`).
- **Viva link:** Stamps M2/M4 RPCs; M3 carries stamps and injects skew.

### Member 2: Consensus (Raft)
- **Design:** Follower/candidate/leader states, 1-based log indexing, single vote per term, log up-to-date check `(last_log_term, last_log_index)`, higher-term step-down, current-term-only majority commit rule, leader `NOOP` on election, `AppendEntries` conflict truncation without truncating committed entries, efficient `next_index` backtracking.
- **Trade-offs & Limits:** No PreVote extension (explain extra election on partition heal); no leadership transfer.
- **Measured Evidence:** Max `1` leader per term across all runs; Demo 2 minority write rejected while majority elected new leader in median `828.3 ms` and converged in median `108.4 ms` after heal.
- **Viva link:** Relies on M3 timers/storage/transport, calls M4 `apply()`, stamps RPCs via M1.

### Member 3: Fault Tolerance & Recovery
- **Design:** Monotonic `ElectionTimer` (`500–1000 ms`) & `HeartbeatLoop` (`100 ms`), `PeerDetector`, atomic `Storage.save()` (temp file + `flush()` + `os.fsync()` + `os.replace()` + directory fsync), `Transport` with `200 ms` deadline + fast gRPC channel reconnect (`100–500 ms` backoff + channel reset on `UNAVAILABLE`/`DEADLINE_EXCEEDED`), `Faults` injection, Docker Compose with per-node volumes.
- **Analytical Prediction vs Measured:** Earliest of 4 uniform `[500, 1000] ms` timeouts averages `500 + 500/5 = 600 ms`; crash ~50 ms after heartbeat → predicted detection `~550 ms` plus election RPC time. Measured min failover `615.4 ms`, median `1214.1 ms` (includes occasional client retry timeout cycle).
- **Measured Evidence:** 100-key follower catch-up median `157.1 ms` (max `165.9 ms`); 500-key catch-up `344.0 ms`; `0` lost acknowledged writes.
- **Viva link:** Triggers M2 elections/heartbeats, persists M2 state, feeds M4 replay, logs via M1.

### Member 4: Replication & Consistency
- **Design:** Linearizable `KVStore` supporting `PUT`, `GET`, `CAS`, `NOOP`; duplicate suppression keyed by `(client_id, seq)`; `KVService` routing normal ops through Raft and `GET --stale` directly to local store; `KVClient` leader redirect + retry loop reusing identical `(client_id, seq)`.
- **Trade-offs:** Linearizability guarantees fresh reads and atomic `CAS` (never selling a seat twice), while `GET --stale` sacrifices freshness for speed.
- **Measured Evidence:** `PUT` median `35.7 ms`, linearizable `GET` median `36.6 ms`, stale local `GET` median `4.1 ms` (**~8.9× faster**). Concurrent `CAS` over 100 trials yielded **`100/100`** exact one winner (`c1=61`, `c2=39`).
- **Viva link:** Proposes through M2, relies on M3 for recovery/replay, stamps client RPCs via M1.
