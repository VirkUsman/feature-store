import time
from datetime import UTC, datetime, timedelta


def now():
    return datetime.now(UTC)


def setup(client, ttl=3600):
    client.put(
        "/features",
        json=[{"name": "clicks", "ttl_seconds": ttl}, {"name": "spend", "ttl_seconds": ttl}],
    )


def ingest(client, rows):
    client.post(
        "/ingest",
        json={
            "values": [
                {"entity_id": e, "feature": f, "value": v, "event_ts": t.isoformat()}
                for e, f, v, t in rows
            ]
        },
    )


def online(client, ents, feats):
    r = client.post("/features/online", json={"entity_ids": ents, "features": feats})
    assert r.status_code == 200, r.text
    return r.json()


def test_online_empty_before_materialize(client):
    setup(client)
    ingest(client, [("u1", "clicks", 3, now() - timedelta(minutes=1))])
    out = online(client, ["u1"], ["clicks"])
    assert out["hits"] == 0 and out["misses"] == 1


def test_materialize_then_batch_get(client):
    setup(client)
    t = now() - timedelta(minutes=5)
    ingest(
        client,
        [
            ("u1", "clicks", 1, t - timedelta(minutes=1)),
            ("u1", "clicks", 2, t),
            ("u2", "clicks", 9, t),
            ("u2", "spend", 4.5, t),
        ],
    )
    m = client.post("/materialize", json={}).json()
    assert m["values"] == 3 and m["entities_written"] == 2
    out = online(client, ["u1", "u2", "ghost"], ["clicks", "spend"])
    assert out["entities"]["u1"]["clicks"]["value"] == 2
    assert out["entities"]["u1"]["spend"] is None
    assert out["entities"]["u2"]["spend"]["value"] == 4.5
    assert out["entities"]["ghost"] == {"clicks": None, "spend": None}
    assert out["hits"] == 3 and out["misses"] == 3


def test_materialize_never_loads_future_values(client):
    setup(client)
    ingest(
        client,
        [
            ("u1", "clicks", 1, now() - timedelta(minutes=1)),
            ("u1", "clicks", 99, now() + timedelta(hours=1)),
        ],
    )
    client.post("/materialize", json={})
    assert online(client, ["u1"], ["clicks"])["entities"]["u1"]["clicks"]["value"] == 1


def test_materialize_as_of_in_the_past(client):
    setup(client, ttl=86400)
    base = now() - timedelta(hours=10)
    ingest(client, [("u1", "clicks", 1, base), ("u1", "clicks", 2, base + timedelta(hours=5))])
    client.post("/materialize", json={"as_of": (base + timedelta(hours=1)).isoformat()})
    assert online(client, ["u1"], ["clicks"])["entities"]["u1"]["clicks"]["value"] == 1


def test_expired_values_are_not_materialized(client):
    setup(client, ttl=60)
    ingest(client, [("u1", "clicks", 1, now() - timedelta(minutes=10))])
    m = client.post("/materialize", json={}).json()
    assert m["values"] == 0
    assert online(client, ["u1"], ["clicks"])["hits"] == 0


def test_redis_key_ttl_is_set_and_value_expires(client):
    setup(client, ttl=2)
    ingest(client, [("u1", "clicks", 1, now())])
    client.post("/materialize", json={})
    key = f"{client.app.state.online.prefix}:ent:u1"
    ttl = client.app.state.online.r.ttl(key)
    assert 0 < ttl <= 2
    assert online(client, ["u1"], ["clicks"])["hits"] == 1
    time.sleep(2.5)
    assert online(client, ["u1"], ["clicks"])["hits"] == 0
    assert client.app.state.online.r.exists(key) == 0


def test_rematerialize_picks_up_newer_value(client):
    setup(client)
    ingest(client, [("u1", "clicks", 1, now() - timedelta(minutes=10))])
    client.post("/materialize", json={})
    ingest(client, [("u1", "clicks", 5, now() - timedelta(minutes=1))])
    client.post("/materialize", json={})
    assert online(client, ["u1"], ["clicks"])["entities"]["u1"]["clicks"]["value"] == 5


def test_online_matches_offline_for_same_instant(client):
    setup(client, ttl=86400)
    base = now() - timedelta(hours=3)
    ingest(client, [("u1", "clicks", i, base + timedelta(minutes=10 * i)) for i in range(12)])
    at = now()
    client.post("/materialize", json={"as_of": at.isoformat()})
    on = online(client, ["u1"], ["clicks"])["entities"]["u1"]["clicks"]["value"]
    off = client.post(
        "/features/historical",
        json={"spine": [{"entity_id": "u1", "as_of": at.isoformat()}], "features": ["clicks"]},
    )
    assert off.json()["rows"][0]["features"]["clicks"]["value"] == on


def test_health(client):
    assert client.get("/health").json() == {"ok": True}
