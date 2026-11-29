from datetime import UTC, datetime, timedelta

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def iso(dt):
    return dt.isoformat()


def define(client, **ttls):
    r = client.put("/features", json=[{"name": n, "ttl_seconds": t} for n, t in ttls.items()])
    assert r.status_code == 200


def ingest(client, rows):
    r = client.post(
        "/ingest",
        json={
            "values": [
                {"entity_id": e, "feature": f, "value": v, "event_ts": iso(ts)}
                for e, f, v, ts in rows
            ]
        },
    )
    assert r.status_code == 200, r.text
    return r.json()


def hist(client, spine, features):
    r = client.post(
        "/features/historical",
        json={"spine": [{"entity_id": e, "as_of": iso(t)} for e, t in spine], "features": features},
    )
    assert r.status_code == 200, r.text
    return r.json()["rows"]


def val(row, feature):
    f = row["features"][feature]
    return None if f is None else f["value"]


def test_returns_latest_value_not_after_as_of(client):
    define(client, spend=86400 * 365)
    ingest(
        client,
        [
            ("u1", "spend", 10, T0),
            ("u1", "spend", 20, T0 + timedelta(days=1)),
            ("u1", "spend", 30, T0 + timedelta(days=2)),
        ],
    )
    rows = hist(client, [("u1", T0 + timedelta(days=1, hours=5))], ["spend"])
    assert val(rows[0], "spend") == 20


def test_future_value_one_microsecond_after_as_of_is_invisible(client):
    define(client, spend=86400)
    as_of = T0 + timedelta(hours=1)
    ingest(
        client, [("u1", "spend", 1, T0), ("u1", "spend", 999, as_of + timedelta(microseconds=1))]
    )
    rows = hist(client, [("u1", as_of)], ["spend"])
    assert val(rows[0], "spend") == 1


def test_value_exactly_at_as_of_is_visible(client):
    define(client, spend=86400)
    as_of = T0 + timedelta(hours=1)
    ingest(client, [("u1", "spend", 7, as_of)])
    assert val(hist(client, [("u1", as_of)], ["spend"])[0], "spend") == 7


def test_only_future_values_gives_null_not_the_future(client):
    define(client, spend=86400)
    ingest(client, [("u1", "spend", 5, T0 + timedelta(hours=2))])
    assert val(hist(client, [("u1", T0)], ["spend"])[0], "spend") is None


def test_late_arriving_ingest_does_not_change_past_answers_for_earlier_as_of(client):
    # a value with an old event_ts that is ingested late is visible to as_of >= its event_ts
    define(client, spend=86400 * 30)
    ingest(client, [("u1", "spend", 1, T0 + timedelta(days=5))])
    ingest(client, [("u1", "spend", 2, T0 + timedelta(days=3))])  # arrives late
    rows = hist(client, [("u1", T0 + timedelta(days=4)), ("u1", T0 + timedelta(days=6))], ["spend"])
    assert val(rows[0], "spend") == 2
    assert val(rows[1], "spend") == 1


def test_ttl_expires_old_values_at_as_of(client):
    define(client, session=3600)
    ingest(client, [("u1", "session", 4, T0)])
    rows = hist(
        client,
        [
            ("u1", T0 + timedelta(minutes=59)),
            ("u1", T0 + timedelta(hours=1)),
            ("u1", T0 + timedelta(hours=2)),
        ],
        ["session"],
    )
    assert [val(r, "session") for r in rows] == [4, None, None]


def test_entities_do_not_leak_into_each_other(client):
    define(client, spend=86400)
    ingest(client, [("u1", "spend", 1, T0), ("u2", "spend", 2, T0)])
    rows = hist(client, [("u1", T0), ("u2", T0), ("u3", T0)], ["spend"])
    assert [val(r, "spend") for r in rows] == [1, 2, None]


def test_same_entity_many_as_of_rows_preserve_spine_order(client):
    define(client, spend=86400 * 30)
    ingest(client, [("u1", "spend", i, T0 + timedelta(days=i)) for i in range(5)])
    spine = [("u1", T0 + timedelta(days=d, hours=1)) for d in (4, 0, 2, 2, 3)]
    rows = hist(client, spine, ["spend"])
    assert [val(r, "spend") for r in rows] == [4, 0, 2, 2, 3]


def test_multiple_features_each_resolved_independently(client):
    define(client, a=86400, b=86400)
    ingest(
        client,
        [
            ("u1", "a", 1, T0),
            ("u1", "a", 2, T0 + timedelta(hours=3)),
            ("u1", "b", 10, T0 + timedelta(hours=2)),
        ],
    )
    row = hist(client, [("u1", T0 + timedelta(hours=1))], ["a", "b"])[0]
    assert val(row, "a") == 1
    assert val(row, "b") is None


def test_timezone_offsets_are_normalised(client):
    define(client, spend=86400)
    ingest(client, [("u1", "spend", 3, datetime(2026, 1, 1, 12, 0, tzinfo=UTC))])
    r = client.post(
        "/features/historical",
        json={
            "spine": [{"entity_id": "u1", "as_of": "2026-01-01T17:30:00+05:30"}],
            "features": ["spend"],
        },
    )
    # 17:30+05:30 is 12:00 UTC, the exact event time, so visible
    assert r.json()["rows"][0]["features"]["spend"]["value"] == 3
    r = client.post(
        "/features/historical",
        json={
            "spine": [{"entity_id": "u1", "as_of": "2026-01-01T17:29:59+05:30"}],
            "features": ["spend"],
        },
    )
    assert r.json()["rows"][0]["features"]["spend"] is None


def test_overwrite_same_event_ts_keeps_one_row(client):
    define(client, spend=86400)
    ingest(client, [("u1", "spend", 1, T0)])
    ingest(client, [("u1", "spend", 2, T0)])
    assert val(hist(client, [("u1", T0)], ["spend"])[0], "spend") == 2


def test_undefined_feature_is_rejected(client):
    r = client.post(
        "/ingest",
        json={"values": [{"entity_id": "u1", "feature": "nope", "value": 1, "event_ts": iso(T0)}]},
    )
    assert r.status_code == 422


def test_randomised_against_python_oracle(client):
    import random

    rng = random.Random(7)
    ttl = 7200
    define(client, f=ttl)
    events = {}
    rows = []
    for e in range(6):
        for _ in range(25):
            ts = T0 + timedelta(seconds=rng.randint(0, 20000))
            v = rng.random()
            events.setdefault(f"e{e}", {})[ts] = v
            rows.append((f"e{e}", "f", v, ts))
    ingest(client, rows)
    spine = [
        (f"e{rng.randrange(6)}", T0 + timedelta(seconds=rng.randint(-100, 25000)))
        for _ in range(300)
    ]
    got = hist(client, spine, ["f"])
    for (ent, as_of), row in zip(spine, got, strict=False):
        eligible = [
            (ts, v)
            for ts, v in events[ent].items()
            if ts <= as_of and ts > as_of - timedelta(seconds=ttl)
        ]
        want = max(eligible)[1] if eligible else None
        assert val(row, "f") == want
