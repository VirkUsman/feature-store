"""Offline (Postgres) and online (Redis) feature stores."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import redis


class OfflineStore:
    def __init__(self, pool):
        self.pool = pool

    def define(self, name: str, ttl_seconds: int) -> None:
        with self.pool.connection() as c:
            c.execute(
                "INSERT INTO feature_defs (name, ttl_seconds) VALUES (%s, %s) "
                "ON CONFLICT (name) DO UPDATE SET ttl_seconds = EXCLUDED.ttl_seconds",
                (name, ttl_seconds),
            )

    def ttls(self, names: list[str]) -> dict[str, int]:
        with self.pool.connection() as c:
            rows = c.execute(
                "SELECT name, ttl_seconds FROM feature_defs WHERE name = ANY(%s)",
                (names,),
            ).fetchall()
        return {r["name"]: r["ttl_seconds"] for r in rows}

    def ingest(self, rows: list[tuple[str, str, float, datetime]]) -> int:
        """rows: (entity_id, feature, value, event_ts). Same key + event_ts overwrites."""
        with self.pool.connection() as c, c.cursor() as cur:
            cur.executemany(
                "INSERT INTO feature_values (entity_id, feature, value, event_ts) "
                "VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (entity_id, feature, event_ts) "
                "DO UPDATE SET value = EXCLUDED.value, created_ts = now()",
                rows,
            )
        return len(rows)

    def point_in_time(
        self,
        spine: list[tuple[str, datetime]],
        features: list[str],
    ) -> list[dict]:
        """For each (entity, as_of) and feature, the latest value with
        event_ts <= as_of. Values newer than as_of are never visible. A value
        older than the feature's ttl at as_of is returned as null (stale)."""
        if not spine:
            return []
        ents = [s[0] for s in spine]
        tss = [s[1] for s in spine]
        sql = """
        WITH spine AS (
            SELECT * FROM unnest(%s::text[], %s::timestamptz[], %s::int[])
                AS s(entity_id, as_of, idx)
        )
        SELECT s.idx, s.entity_id, s.as_of, f.name AS feature, v.value, v.event_ts
        FROM spine s
        CROSS JOIN feature_defs f
        LEFT JOIN LATERAL (
            SELECT fv.value, fv.event_ts
            FROM feature_values fv
            WHERE fv.entity_id = s.entity_id
              AND fv.feature = f.name
              AND fv.event_ts <= s.as_of
              AND fv.event_ts > s.as_of - make_interval(secs => f.ttl_seconds)
            ORDER BY fv.event_ts DESC
            LIMIT 1
        ) v ON true
        WHERE f.name = ANY(%s)
        ORDER BY s.idx, f.name
        """
        with self.pool.connection() as c:
            rows = c.execute(sql, (ents, tss, list(range(len(spine))), features)).fetchall()
        out: dict[int, dict] = {}
        for r in rows:
            item = out.setdefault(
                r["idx"],
                {"entity_id": r["entity_id"], "as_of": r["as_of"], "features": {}},
            )
            item["features"][r["feature"]] = (
                None if r["value"] is None else {"value": r["value"], "event_ts": r["event_ts"]}
            )
        return [out[i] for i in sorted(out)]

    def latest_as_of(self, as_of: datetime, entity_ids: list[str] | None = None):
        """Latest non-expired value per (entity, feature) at as_of."""
        sql = """
        SELECT DISTINCT ON (fv.entity_id, fv.feature)
               fv.entity_id, fv.feature, fv.value, fv.event_ts, f.ttl_seconds
        FROM feature_values fv
        JOIN feature_defs f ON f.name = fv.feature
        WHERE fv.event_ts <= %s
          AND fv.event_ts > %s - make_interval(secs => f.ttl_seconds)
          AND (%s::text[] IS NULL OR fv.entity_id = ANY(%s))
        ORDER BY fv.entity_id, fv.feature, fv.event_ts DESC
        """
        with self.pool.connection() as c:
            return c.execute(sql, (as_of, as_of, entity_ids, entity_ids)).fetchall()


class OnlineStore:
    """One Redis hash per entity. Each field is a feature holding {v, ts}.
    Fields cannot carry their own TTL on the Redis versions we target, so the
    expiry is stored in the payload and checked on read, and the whole key gets
    an EXPIRE equal to the longest feature TTL written to it."""

    def __init__(self, client: redis.Redis, prefix: str = "fs"):
        self.r = client
        self.prefix = prefix

    def _key(self, entity_id: str) -> str:
        return f"{self.prefix}:ent:{entity_id}"

    def write(self, rows, now: datetime | None = None) -> int:
        """rows: (entity_id, feature, value, event_ts, ttl_seconds)."""
        now = now or datetime.now(UTC)
        pipe = self.r.pipeline(transaction=False)
        longest: dict[str, int] = {}
        for ent, feat, val, ev_ts, ttl in rows:
            expires = ev_ts.timestamp() + ttl
            remaining = int(expires - now.timestamp())
            if remaining <= 0:
                continue
            payload = json.dumps({"v": val, "ts": ev_ts.timestamp(), "exp": expires})
            pipe.hset(self._key(ent), feat, payload)
            longest[ent] = max(longest.get(ent, 0), remaining)
        for ent, secs in longest.items():
            pipe.expire(self._key(ent), secs)
        pipe.execute()
        return len(longest)

    def get_many(self, entity_ids: list[str], features: list[str], now: float | None = None):
        now = now if now is not None else datetime.now(UTC).timestamp()
        pipe = self.r.pipeline(transaction=False)
        for e in entity_ids:
            pipe.hmget(self._key(e), features)
        raw = pipe.execute()
        result = {}
        for e, vals in zip(entity_ids, raw, strict=False):
            feats = {}
            for f, blob in zip(features, vals, strict=False):
                if blob is None:
                    feats[f] = None
                    continue
                d = json.loads(blob)
                feats[f] = None if d["exp"] <= now else {"value": d["v"], "event_ts": d["ts"]}
            result[e] = feats
        return result

    def flush_prefix(self) -> None:
        for k in self.r.scan_iter(f"{self.prefix}:*"):
            self.r.delete(k)
