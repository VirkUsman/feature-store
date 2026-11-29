from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


def make_pool(url: str, size: int = 8) -> ConnectionPool:
    pool = ConnectionPool(
        url, min_size=1, max_size=size, kwargs={"row_factory": dict_row}, open=True
    )
    pool.wait()
    return pool


def init_schema(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(SCHEMA)
