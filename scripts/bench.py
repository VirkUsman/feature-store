"""Latency benchmark against a running service.

Seeds N entities, materializes, then fires batch-get and historical requests
from a thread pool and prints p50/p95/p99 per endpoint.

  python scripts/bench.py --url http://127.0.0.1:8000 --entities 5000 --batch 50 --requests 2000
"""

import argparse
import json
import random
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import httpx


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p / 100))]


def run(client, path, payloads, workers):
    def one(p):
        t = time.perf_counter()
        r = client.post(path, json=p)
        r.raise_for_status()
        return (time.perf_counter() - t) * 1000

    t0 = time.perf_counter()
    with ThreadPoolExecutor(workers) as ex:
        lat = list(ex.map(one, payloads))
    wall = time.perf_counter() - t0
    return {
        "endpoint": path,
        "requests": len(lat),
        "rps": round(len(lat) / wall, 1),
        "p50_ms": round(pct(lat, 50), 2),
        "p95_ms": round(pct(lat, 95), 2),
        "p99_ms": round(pct(lat, 99), 2),
        "mean_ms": round(statistics.mean(lat), 2),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:8000")
    ap.add_argument("--entities", type=int, default=5000)
    ap.add_argument("--batch", type=int, default=50)
    ap.add_argument("--requests", type=int, default=2000)
    ap.add_argument("--workers", type=int, default=8)
    a = ap.parse_args()
    rng = random.Random(1)
    feats = ["clicks_1h", "spend_7d", "sessions_30d", "avg_basket"]
    now = datetime.now(UTC)
    with httpx.Client(base_url=a.url, timeout=30, limits=httpx.Limits(max_connections=64)) as c:
        c.put(
            "/features", json=[{"name": f, "ttl_seconds": 86400 * 30} for f in feats]
        ).raise_for_status()
        t = time.perf_counter()
        total = 0
        ents = [f"ent{i}" for i in range(a.entities)]
        for i in range(0, len(ents), 500):
            vals = []
            for e in ents[i : i + 500]:
                for f in feats:
                    for k in range(3):
                        vals.append(
                            {
                                "entity_id": e,
                                "feature": f,
                                "value": rng.random(),
                                "event_ts": (now - timedelta(hours=k + 1)).isoformat(),
                            }
                        )
            c.post("/ingest", json={"values": vals}).raise_for_status()
            total += len(vals)
        print(f"ingested {total} values in {time.perf_counter() - t:.1f}s")
        t = time.perf_counter()
        m = c.post("/materialize", json={}).json()
        print(f"materialized {m} in {time.perf_counter() - t:.1f}s")
        online = [
            {"entity_ids": rng.sample(ents, a.batch), "features": feats} for _ in range(a.requests)
        ]
        hist = [
            {
                "spine": [
                    {
                        "entity_id": e,
                        "as_of": (now - timedelta(minutes=rng.randint(30, 200))).isoformat(),
                    }
                    for e in rng.sample(ents, a.batch)
                ],
                "features": feats,
            }
            for _ in range(a.requests // 4)
        ]
        run(c, "/features/online", online[:100], a.workers)  # warm up
        results = [
            run(c, "/features/online", online, a.workers),
            run(c, "/features/historical", hist, a.workers),
        ]
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
