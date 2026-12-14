# ChronosKV — Distributed Fault-Tolerant Key-Value Storage, Indexing & Predictive Query Engine

ChronosKV is a distributed, fault-tolerant key-value storage and query system combining a **Java 21 / Spring Boot 3 Coordinator** (Consistent Hashing, Quorum Replication, Vector-Clock Read-Repair, Heartbeat Health Monitor, API-Key Auth & Token Bucket Rate Limiter) with **Python 3.11 / FastAPI Storage Nodes** (Append-Only CRC32 Write-Ahead Log, LSM-inspired MemTable + Sorted Index + Inverted Tag Index, and a Scikit-learn + EMA Predictive Hot-Key Optimizer).

---

## Architecture

```mermaid
flowchart TB
    Client["Clients / Benchmark (Zipfian Load)"]
    UI["Live Cluster Dashboard (/)"]

    subgraph Coord["Coordinator Service (Java 21 + Spring Boot 3 :8080)"]
        Auth["X-API-Key Filter + Token Bucket Rate Limiter"]
        Ring["Consistent Hash Ring (TreeMap, V=100)"]
        Quorum["Quorum Orchestrator (N=3, W=2, R=2) + Read-Repair"]
        HB["Heartbeat Monitor (2s interval)"]
        Auth --> Ring --> Quorum
        HB --> Quorum
    end

    subgraph Cluster["Storage & Predictive Engine Cluster (Python 3.11 + FastAPI)"]
        N1["node-1 (:8001)<br/>MemTable + Sorted/Tag Index<br/>LRU Cache + EMA/LinearReg Predictor<br/>WAL (/app/data/wal.log)"]
        N2["node-2 (:8002)<br/>MemTable + Sorted/Tag Index<br/>LRU Cache + EMA/LinearReg Predictor<br/>WAL (/app/data/wal.log)"]
        N3["node-3 (:8003)<br/>MemTable + Sorted/Tag Index<br/>LRU Cache + EMA/LinearReg Predictor<br/>WAL (/app/data/wal.log)"]
    end

    Client -->|REST + X-API-Key| Auth
    UI -->|Polls /api/v1/cluster/status| Auth
    Quorum -->|Parallel Async HTTP| N1
    Quorum -->|Parallel Async HTTP| N2
    Quorum -->|Parallel Async HTTP| N3
    HB -->|"/internal/health + /internal/metrics"| N1
    HB -->|"/internal/health + /internal/metrics"| N2
    HB -->|"/internal/health + /internal/metrics"| N3
```

---

## Time & Space Complexity Analysis

| Operation / Component | Data Structure / Algorithm | Time Complexity | Notes |
|---|---|---|---|
| **Partition Routing** | `TreeMap<Long, String>` Consistent Hash Ring (`V=100` vnodes/node) | `O(log(P · V))` | `P` physical nodes, `V=100` virtual nodes; `ceilingEntry` + clockwise wrap |
| **Quorum Write / Read** | Parallel Virtual-Thread fan-out (`N=3`, `W=2`, `R=2`) | `O(1)` network rounds | Succeeds as soon as `W` or `R` fastest healthy replicas respond |
| **Point Lookup (`GET`)** | Hash Map (`dict`) MemTable + `OrderedDict` LRU Hot-Cache | `O(1)` average | Hot keys served directly from bounded LRU fast-cache |
| **Range Query** | Sorted key array (`bisect` binary search) | `O(log N + K)` | `N` stored keys, `K` keys returned in `[start_key, end_key]` |
| **Tag Secondary Query** | Inverted Tag Index (`dict[tag, set[key]]`) + Scatter-Gather | `O(P + K log K)` | Parallel scatter-gather across `P` healthy nodes, deduplicated by Vector Clock |
| **WAL Append & Recovery** | Append-only JSON-lines + CRC32 checksum | `O(1)` append / `O(M)` replay | `M` WAL records replayed sequentially on startup; corrupted tail lines skipped |
| **Hot-Key Forecasting** | Sliding-window bucket counts + EMA + `LinearRegression` | `O(B)` per active key | `B = 10` time-series buckets; triggers LRU promotion & replication hints |
| **Rate Limiting** | Per-client Token Bucket | `O(1)` | Thread-safe refill on demand using `System.nanoTime()` |

---

## Project Structure

```text
.
├── docker-compose.yml                 # 1 Coordinator + 3 Storage Nodes + persistent volumes
├── coordinator/                       # Java 21 + Spring Boot 3 Coordinator
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/chronoskv/coordinator/
│       │   ├── hash/ConsistentHashRing.java
│       │   ├── model/{VectorClock,StorageNode,KvModels,ClusterStatusResponse}.java
│       │   ├── security/{ApiKeyAuthFilter,TokenBucketRateLimiter}.java
│       │   ├── service/{ClusterRegistryService,HeartbeatMonitor,NodeClient,QuorumCoordinatorService,LatencyTracker}.java
│       │   └── controller/{KvController,ClusterController,GlobalExceptionHandler}.java
│       └── test/java/com/chronoskv/coordinator/
│           ├── hash/ConsistentHashRingTest.java
│           ├── model/VectorClockTest.java
│           └── security/TokenBucketRateLimiterTest.java
├── storage-node/                      # Python 3.11 + FastAPI Storage & Predictive Engine
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app/
│   │   ├── wal.py                     # CRC32 Append-Only WAL + Atomic Compaction
│   │   ├── index.py                   # MemTable + Sorted Index + Tag Index + LRU Cache
│   │   ├── predictor.py               # EMA + Scikit-learn LinearRegression Forecaster
│   │   ├── models.py
│   │   └── main.py
│   └── tests/
│       ├── test_wal_recovery.py
│       └── test_storage_and_predictor.py
├── dashboard/
│   └── index.html                     # Dark-mode live observability UI served at /
└── benchmark/
    ├── requirements.txt
    └── load_test.py                   # 5,000-op Zipfian benchmark + mid-test chaos verification
```

---

## Quick Start (Docker Compose)

1. **Build and start the cluster:**
   ```bash
   docker compose up --build -d
   ```

2. **Open the Live Cluster Dashboard:**
   Navigate to [http://localhost:8080/](http://localhost:8080/) in your browser.
   - Default API Key: `chronos-dev-key-2026`

3. **Test the REST API:**
   ```bash
   # Write a key with secondary index tags (quorum W=2 of N=3)
   curl -X PUT http://localhost:8080/api/v1/kv/product:42 \
     -H "Content-Type: application/json" \
     -H "X-API-Key: chronos-dev-key-2026" \
     -d '{"value": "{\"price\": 199.99}", "tags": ["electronics", "promo"]}'

   # Read a key (quorum R=2 with Vector-Clock Read-Repair)
   curl http://localhost:8080/api/v1/kv/product:42 \
     -H "X-API-Key: chronos-dev-key-2026"

   # Distributed scatter-gather secondary index query
   curl "http://localhost:8080/api/v1/query?tag=promo" \
     -H "X-API-Key: chronos-dev-key-2026"

   # Cluster topology, health, latency percentiles & predicted hot keys
   curl http://localhost:8080/api/v1/cluster/status \
     -H "X-API-Key: chronos-dev-key-2026"

   # Delete a key (tombstone quorum write)
   curl -X DELETE http://localhost:8080/api/v1/kv/product:42 \
     -H "X-API-Key: chronos-dev-key-2026"
   ```

---

## Running Unit Tests

### Storage Engine & WAL Recovery Tests (Python)
```bash
cd storage-node
pip install -r requirements.txt
pytest -v
```

### Coordinator, Consistent Hashing & Rate Limiter Tests (Java / Maven)
```bash
cd coordinator
mvn test
```

---

## Running the 5,000-Op Zipfian Benchmark & Chaos Test

With the cluster running via Docker Compose:
```bash
pip install -r benchmark/requirements.txt
python benchmark/load_test.py --ops 5000 --concurrency 64
```

To physically stop/start the `chronos-node-2` Docker container mid-test instead of using the simulated HTTP chaos endpoint:
```bash
python benchmark/load_test.py --ops 5000 --concurrency 64 --docker-kill
```

The benchmark:
- Generates a Zipfian hot-key workload across reads (`60%`), writes (`30%`), and secondary tag queries (`10%`).
- Kills `node-2` at 50% progress while traffic is in flight.
- Verifies **zero data loss** across all acknowledged writes while `node-2` is down, then recovers `node-2` and prints throughput (`ops/sec`), `p50`/`p95`/`p99` latency, and predicted hot keys.
