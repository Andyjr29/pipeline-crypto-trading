"""Intégration : exige DATABASE_URL. Tout est annulé par rollback."""

import os
from datetime import UTC, datetime, timedelta

import pytest

psycopg = pytest.importorskip("psycopg")
pl = pytest.importorskip("polars")

from storage.parquet_store import klines_to_frame  # noqa: E402
from storage.postgres import apply_schema, upsert  # noqa: E402

pytestmark = pytest.mark.skipif(not os.environ.get("DATABASE_URL"), reason="DATABASE_URL absente")


@pytest.fixture
def conn():
    connection = psycopg.connect(os.environ["DATABASE_URL"])
    connection.execute("CREATE SCHEMA test_pipeline")
    connection.execute("SET LOCAL search_path TO test_pipeline")
    apply_schema(connection)
    yield connection
    connection.rollback()
    connection.close()


def klines(close: str):
    row = [0, "1", "2", "0.5", close, "10", 1, "15", 3]
    frame = klines_to_frame("BTCUSDT", [row], now_ms=10)
    return frame.with_columns(interval=pl.lit("1h"))


def test_klines_upsert_is_idempotent(conn):
    assert upsert(conn, "klines", klines("1.5")) == 1
    assert upsert(conn, "klines", klines("1.5")) == 0
    assert upsert(conn, "klines", klines("9")) == 1
    assert conn.execute("SELECT count(*), max(close) FROM klines").fetchone() == (1, 9.0)


def test_old_snapshot_does_not_overwrite(conn):
    def snapshot(price: float, at: datetime) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "symbol": ["BTCUSDT"],
                "coin_id": ["bitcoin"],
                "name": ["Bitcoin"],
                "current_price": [price],
                "fetched_at": [at],
            }
        )

    now = datetime.now(UTC)
    upsert(conn, "coin_markets", snapshot(2.0, now))
    assert upsert(conn, "coin_markets", snapshot(1.0, now - timedelta(hours=1))) == 0
