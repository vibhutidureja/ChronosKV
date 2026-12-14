#!/usr/bin/env python3
"""
ChronosKV Benchmark & Chaos Verification Suite
Runs 5,000 concurrent Zipfian read/write/tag-query operations against the Coordinator,
simulates a storage-node failure mid-test, measures throughput & p99 latency,
and verifies zero data loss for all acknowledged writes.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import subprocess
import time
from typing import Dict, List, Tuple

import httpx
import numpy as np


TAGS_POOL = ["electronics", "promo", "us-east", "vip", "flash-sale", "cloud"]


def percentile(sorted_vals: List[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(np.ceil(p * len(sorted_vals))) - 1))
    return sorted_vals[idx]


def build_zipf_cdf(num_keys: int, alpha: float = 1.25) -> np.ndarray:
    ranks = np.arange(1, num_keys + 1, dtype=np.float64)
    weights = 1.0 / np.power(ranks, alpha)
    weights /= weights.sum()
    return np.cumsum(weights)


async def kill_node(client: httpx.AsyncClient, base_url: str, headers: dict, node_id: str, docker_kill: bool) -> None:
    if docker_kill:
        print(f"\n[CHAOS] Stopping Docker container chronos-{node_id} mid-test...")
        subprocess.run(["docker", "stop", f"chronos-{node_id}"], check=True)
        # Wait slightly longer than heartbeat interval (2s) so coordinator marks node DEAD
        await asyncio.sleep(2.5)
    else:
        print(f"\n[CHAOS] Triggering simulated crash on {node_id} mid-test...")
        resp = await client.post(f"{base_url}/api/v1/cluster/nodes/{node_id}/simulate-failure", headers=headers)
        resp.raise_for_status()


async def recover_node(client: httpx.AsyncClient, base_url: str, headers: dict, node_id: str, docker_kill: bool) -> None:
    if docker_kill:
        print(f"[CHAOS] Restarting Docker container chronos-{node_id}...")
        subprocess.run(["docker", "start", f"chronos-{node_id}"], check=True)
        await asyncio.sleep(3.0)
    else:
        print(f"[CHAOS] Recovering {node_id}...")
        resp = await client.post(f"{base_url}/api/v1/cluster/nodes/{node_id}/recover", headers=headers)
        resp.raise_for_status()


async def run_benchmark(
    base_url: str,
    api_key: str,
    total_ops: int,
    concurrency: int,
    keyspace: int,
    chaos_node: str,
    docker_kill: bool,
) -> None:
    headers = {"X-API-Key": api_key, "Content-Type": "application/json"}
    cdf = build_zipf_cdf(keyspace)
    rng = random.Random(42)

    latencies_ms: List[float] = []
    errors = 0
    op_counts = {"put": 0, "get": 0, "query": 0}
    ground_truth: Dict[str, str] = {}
    key_locks: Dict[str, asyncio.Lock] = {f"bench:key:{i}": asyncio.Lock() for i in range(keyspace)}

    limits = httpx.Limits(max_connections=concurrency * 2, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(timeout=5.0, limits=limits) as client:
        # Warmup / seed 100 initial keys so reads and tag queries immediately hit real data
        print(f"[SEED] Seeding 100 initial keys into {base_url}...")
        for i in range(100):
            key = f"bench:key:{i}"
            val = f"seed-value-{i}"
            tag = TAGS_POOL[i % len(TAGS_POOL)]
            r = await client.put(
                f"{base_url}/api/v1/kv/{key}",
                headers=headers,
                json={"value": val, "tags": [tag, "benchmark"]},
            )
            r.raise_for_status()
            ground_truth[key] = val

        sem = asyncio.Semaphore(concurrency)
        chaos_triggered = False
        chaos_lock = asyncio.Lock()
        completed = 0

        async def execute_one(op_idx: int) -> None:
            nonlocal errors, chaos_triggered, completed
            # Mid-test chaos injection at 50% progress
            if op_idx >= total_ops // 2 and not chaos_triggered:
                async with chaos_lock:
                    if not chaos_triggered:
                        chaos_triggered = True
                        await kill_node(client, base_url, headers, chaos_node, docker_kill)

            async with sem:
                roll = rng.random()
                idx = int(np.searchsorted(cdf, rng.random()))
                idx = min(idx, keyspace - 1)
                key = f"bench:key:{idx}"
                t0 = time.perf_counter()
                try:
                    if roll < 0.30:
                        # PUT operation (serialized per-key locally to avoid client-side ordering ambiguity in verification)
                        async with key_locks[key]:
                            new_val = f"val-{op_idx}-{idx}"
                            tag = TAGS_POOL[idx % len(TAGS_POOL)]
                            resp = await client.put(
                                f"{base_url}/api/v1/kv/{key}",
                                headers=headers,
                                json={"value": new_val, "tags": [tag, "benchmark"]},
                            )
                            if resp.status_code == 200:
                                ground_truth[key] = new_val
                                op_counts["put"] += 1
                            else:
                                errors += 1
                    elif roll < 0.90:
                        # GET operation
                        resp = await client.get(f"{base_url}/api/v1/kv/{key}", headers=headers)
                        if resp.status_code in (200, 404):
                            op_counts["get"] += 1
                        else:
                            errors += 1
                    else:
                        # Secondary index tag query
                        tag = TAGS_POOL[op_idx % len(TAGS_POOL)]
                        resp = await client.get(f"{base_url}/api/v1/query?tag={tag}", headers=headers)
                        if resp.status_code == 200:
                            op_counts["query"] += 1
                        else:
                            errors += 1
                except Exception:
                    errors += 1
                finally:
                    latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                    completed += 1

        print(f"[BENCH] Starting {total_ops} concurrent Zipfian operations (concurrency={concurrency})...")
        start_wall = time.perf_counter()
        await asyncio.gather(*(execute_one(i) for i in range(total_ops)))
        elapsed = time.perf_counter() - start_wall

        # Data-loss verification while chaos_node is still DOWN
        print(f"\n[VERIFY] Verifying {len(ground_truth)} acknowledged keys while {chaos_node} is DOWN...")
        missing_or_stale: List[Tuple[str, str, str]] = []

        async def verify_key(k: str, expected: str) -> None:
            async with sem:
                resp = await client.get(f"{base_url}/api/v1/kv/{k}", headers=headers)
                if resp.status_code != 200:
                    missing_or_stale.append((k, expected, f"HTTP {resp.status_code}"))
                else:
                    actual = resp.json().get("value")
                    if actual != expected:
                        missing_or_stale.append((k, expected, str(actual)))

        await asyncio.gather(*(verify_key(k, v) for k, v in ground_truth.items()))

        # Recover node after verification
        await recover_node(client, base_url, headers, chaos_node, docker_kill)

        # Fetch final cluster telemetry
        status_resp = await client.get(f"{base_url}/api/v1/cluster/status", headers=headers)
        cluster_status = status_resp.json() if status_resp.status_code == 200 else {}

    sorted_lat = sorted(latencies_ms)
    ops_per_sec = total_ops / elapsed if elapsed > 0 else 0.0

    print("\n================ ChronosKV Benchmark Summary ================")
    print(f"Total Operations : {total_ops} (PUT={op_counts['put']}, GET={op_counts['get']}, QUERY={op_counts['query']})")
    print(f"Elapsed Time     : {elapsed:.2f} s")
    print(f"Throughput       : {ops_per_sec:.2f} ops/sec")
    print(f"Errors           : {errors}")
    print(f"Latency p50      : {percentile(sorted_lat, 0.50):.2f} ms")
    print(f"Latency p95      : {percentile(sorted_lat, 0.95):.2f} ms")
    print(f"Latency p99      : {percentile(sorted_lat, 0.99):.2f} ms")
    print(f"Data Loss Check  : {len(ground_truth) - len(missing_or_stale)}/{len(ground_truth)} keys matched (failures={len(missing_or_stale)})")
    if cluster_status:
        hot_keys = cluster_status.get("hotKeys", [])[:5]
        print(f"Predicted HotKeys: {json.dumps([{'key': h['key'], 'forecast': h['predictedNextHits'], 'hint': h['replicationHint']} for h in hot_keys])}")
    print("=============================================================")

    if missing_or_stale:
        raise AssertionError(f"Data loss detected on {len(missing_or_stale)} keys: {missing_or_stale[:5]}")


def main() -> None:
    parser = argparse.ArgumentParser(description="ChronosKV Zipfian Load & Chaos Benchmark")
    parser.add_argument("--url", default="http://localhost:8080", help="Coordinator base URL")
    parser.add_argument("--api-key", default="chronos-dev-key-2026", help="X-API-Key header")
    parser.add_argument("--ops", type=int, default=5000, help="Total concurrent operations")
    parser.add_argument("--concurrency", type=int, default=64, help="Max concurrent requests")
    parser.add_argument("--keyspace", type=int, default=500, help="Number of distinct keys")
    parser.add_argument("--chaos-node", default="node-2", help="Node to fail mid-test")
    parser.add_argument("--docker-kill", action="store_true", help="Use 'docker stop/start' instead of HTTP chaos endpoint")
    args = parser.parse_args()

    asyncio.run(
        run_benchmark(
            base_url=args.url.rstrip("/"),
            api_key=args.api_key,
            total_ops=args.ops,
            concurrency=args.concurrency,
            keyspace=args.keyspace,
            chaos_node=args.chaos_node,
            docker_kill=args.docker_kill,
        )
    )


if __name__ == "__main__":
    main()
