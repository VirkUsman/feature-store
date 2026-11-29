from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime

import redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import config
from .db import init_schema, make_pool
from .store import OfflineStore, OnlineStore


class FeatureDef(BaseModel):
    name: str
    ttl_seconds: int = Field(gt=0)


class Value(BaseModel):
    entity_id: str
    feature: str
    value: float
    event_ts: datetime


class IngestRequest(BaseModel):
    values: list[Value] = Field(max_length=10000)


class OnlineRequest(BaseModel):
    entity_ids: list[str] = Field(min_length=1, max_length=1000)
    features: list[str] = Field(min_length=1, max_length=100)


class SpineRow(BaseModel):
    entity_id: str
    as_of: datetime


class HistoricalRequest(BaseModel):
    spine: list[SpineRow] = Field(min_length=1, max_length=5000)
    features: list[str] = Field(min_length=1, max_length=100)


class MaterializeRequest(BaseModel):
    as_of: datetime | None = None
    entity_ids: list[str] | None = None


def _aware(dt: datetime) -> datetime:
    return dt if dt.tzinfo else dt.replace(tzinfo=UTC)


def create_app(database_url: str | None = None, redis_url: str | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        db_url = database_url or config.DATABASE_URL
        init_schema(db_url)
        pool = make_pool(db_url)
        client = redis.Redis.from_url(redis_url or config.REDIS_URL, decode_responses=True)
        app.state.offline = OfflineStore(pool)
        app.state.online = OnlineStore(client, config.KEY_PREFIX)
        yield
        pool.close()
        client.close()

    app = FastAPI(title="feature-store", lifespan=lifespan)

    @app.get("/health")
    def health():
        app.state.online.r.ping()
        return {"ok": True}

    @app.put("/features")
    def define(defs: list[FeatureDef]):
        for d in defs:
            app.state.offline.define(d.name, d.ttl_seconds)
        return {"defined": len(defs)}

    @app.post("/ingest")
    def ingest(req: IngestRequest):
        names = list({v.feature for v in req.values})
        known = app.state.offline.ttls(names)
        missing = [n for n in names if n not in known]
        if missing:
            raise HTTPException(422, f"undefined features: {sorted(missing)}")
        rows = [(v.entity_id, v.feature, v.value, _aware(v.event_ts)) for v in req.values]
        return {"ingested": app.state.offline.ingest(rows)}

    @app.post("/features/historical")
    def historical(req: HistoricalRequest):
        spine = [(s.entity_id, _aware(s.as_of)) for s in req.spine]
        return {"rows": app.state.offline.point_in_time(spine, req.features)}

    @app.post("/features/online")
    def online(req: OnlineRequest):
        got = app.state.online.get_many(req.entity_ids, req.features)
        hits = sum(1 for e in got.values() for v in e.values() if v is not None)
        total = len(req.entity_ids) * len(req.features)
        return {"entities": got, "hits": hits, "misses": total - hits}

    @app.post("/materialize")
    def materialize(req: MaterializeRequest):
        as_of = _aware(req.as_of) if req.as_of else datetime.now(UTC)
        rows = app.state.offline.latest_as_of(as_of, req.entity_ids)
        written = app.state.online.write(
            [
                (r["entity_id"], r["feature"], r["value"], r["event_ts"], r["ttl_seconds"])
                for r in rows
            ],
            now=as_of,
        )
        return {"values": len(rows), "entities_written": written}

    return app


app = create_app()
