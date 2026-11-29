# feature-store

A small online/offline feature store: FastAPI in front, Postgres as the offline store, Redis as the online store.

The part worth reading is the point-in-time join. Training sets built with it can only see feature values that existed at the row's timestamp, so no future data leaks into training.

## Architecture

```
ingest ──> Postgres feature_values (entity, feature, value, event_ts)
                │
                ├── /features/historical   point-in-time join (LATERAL, latest event_ts <= as_of)
                │
                └── /materialize ──> Redis hash per entity ──> /features/online (batch get)
```

- `feature_defs` holds each feature name and its TTL.
- `feature_values` is keyed on `(entity_id, feature, event_ts)`. `event_ts` is when the value became true. `created_ts` is when we learned it. Re-sending the same key overwrites.
- Historical join: for every `(entity_id, as_of)` row in the request and every requested feature, take the newest value with `event_ts <= as_of` and `event_ts > as_of - ttl`. A value past its TTL comes back as `null`, the same as it would have online at that moment. Values after `as_of` are never visible, down to one microsecond.
- Materialization: `POST /materialize` copies the latest non-expired value per entity and feature as of `now` (or an `as_of` you pass) into Redis. Each entity is one hash. The payload carries its own expiry, and the key gets an `EXPIRE` equal to the longest TTL in it, so stale entities disappear without a sweeper.
- Online read: one pipelined `HMGET` per entity, so a batch of 50 entities is one round trip. Expired fields are filtered on read.

## Trade-offs

- Online reads do not fall back to Postgres on a miss. A miss means "not materialized or expired", and the caller decides what to do. A read-through fallback would hide staleness and add load on the offline store.
- Redis hash fields have no per-field TTL on the versions targeted here, so per-feature expiry is checked in the app and the key-level `EXPIRE` is the longest one.
- Materialization is a full scan of the latest values. Fine for the volumes here, an incremental job keyed on `created_ts` is the next step.
- Values are `double precision` only.

## Run

```
docker compose up -d --build        # API on 127.0.0.1:8000, override with API_PORT
curl -X PUT localhost:8000/features -H 'content-type: application/json' \
  -d '[{"name":"spend_7d","ttl_seconds":604800}]'
```

Endpoints: `PUT /features`, `POST /ingest`, `POST /features/historical`, `POST /materialize`, `POST /features/online`, `GET /health`.

## Tests

22 tests against real Postgres 16 and Redis 7. Locally the fixtures start both in Docker on random host ports and remove them afterwards. In CI the workflow's service containers are used.

```
python3.11 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/ruff check . && .venv/bin/pytest -q
```

Result on this machine: `22 passed`, ruff clean.

Leakage tests: a value 1 microsecond after `as_of` is invisible, a value exactly at `as_of` is visible, a spine with only future values returns null, late-arriving rows with old event times show up only for later `as_of`, offsets like `+05:30` normalise to UTC, spine order is preserved with repeated entities, and a seeded randomised run of 300 spine rows is compared to a plain Python oracle.

## Benchmark

Run against the running service from `docker compose`, 4 uvicorn workers, 8 client threads, batch of 50 entities times 4 features per request. Data: 5,000 entities, 60,000 values, 20,000 materialized.

```
docker compose up -d --build
python scripts/bench.py --url http://127.0.0.1:8000
```

Apple Silicon Mac, 10 cores, containers in Colima (Docker in a VM, so the numbers include VM networking):

| Endpoint | Requests | Req/s | p50 | p95 | p99 |
|---|---|---|---|---|---|
| `POST /features/online` (50 entities) | 2000 | 824.6 | 9.11 ms | 16.61 ms | 21.57 ms |
| `POST /features/historical` (50 spine rows) | 500 | 557.9 | 12.87 ms | 24.61 ms | 31.80 ms |

Seeding 60,000 values took 1.8 s and materializing 5,000 entities took 0.3 s. One run, not averaged, and the load generator shares the machine with the service.

## License

MIT
