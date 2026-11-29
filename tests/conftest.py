"""Real Postgres and Redis. Locally they run in Docker on random host ports.
In CI the service containers are used instead (TEST_DATABASE_URL / TEST_REDIS_URL)."""

import os
import subprocess
import time
import uuid

import psycopg
import pytest
import redis
from fastapi.testclient import TestClient


def _docker(*args: str) -> str:
    return subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def _port(name: str, internal: str) -> int:
    out = _docker("port", name, internal)
    return int(out.splitlines()[0].rsplit(":", 1)[1])


@pytest.fixture(scope="session")
def urls():
    if os.environ.get("TEST_DATABASE_URL") and os.environ.get("TEST_REDIS_URL"):
        yield os.environ["TEST_DATABASE_URL"], os.environ["TEST_REDIS_URL"]
        return
    tag = uuid.uuid4().hex[:8]
    pg, rd = f"fs-test-pg-{tag}", f"fs-test-redis-{tag}"
    try:
        _docker(
            "run",
            "-d",
            "--name",
            pg,
            "-e",
            "POSTGRES_PASSWORD=fs",
            "-e",
            "POSTGRES_USER=fs",
            "-e",
            "POSTGRES_DB=fs",
            "-p",
            "127.0.0.1::5432",
            "postgres:16",
        )
        _docker("run", "-d", "--name", rd, "-p", "127.0.0.1::6379", "redis:7")
        db = f"postgresql://fs:fs@127.0.0.1:{_port(pg, '5432')}/fs"
        rurl = f"redis://127.0.0.1:{_port(rd, '6379')}/0"
        for _ in range(60):
            try:
                psycopg.connect(db, connect_timeout=2).close()
                redis.Redis.from_url(rurl).ping()
                break
            except Exception:
                time.sleep(0.5)
        else:
            raise RuntimeError("containers did not become ready")
        yield db, rurl
    finally:
        subprocess.run(["docker", "rm", "-f", pg, rd], capture_output=True)


@pytest.fixture()
def client(urls):
    db, rurl = urls
    from app.main import create_app

    with psycopg.connect(db, autocommit=True) as c:
        c.execute("DROP TABLE IF EXISTS feature_values, feature_defs CASCADE")
    redis.Redis.from_url(rurl).flushdb()
    with TestClient(create_app(db, rurl)) as tc:
        yield tc
