import os
from datetime import UTC, datetime, timedelta

import pytest

psycopg = pytest.importorskip("psycopg")
pytest.importorskip("fastapi")

from fastapi.testclient import TestClient  # noqa: E402

from api.main import create_app  # noqa: E402
from storage.postgres import apply_schema  # noqa: E402

DSN = os.environ.get("DATABASE_URL")


def test_database_down_gives_503():
    with TestClient(create_app("postgresql://x:x@127.0.0.1:1/x")) as client:
        assert client.get("/health").status_code == 503


@pytest.fixture
def client():
    if not DSN:
        pytest.skip("DATABASE_URL absente")
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS test_api CASCADE")
        conn.execute("CREATE SCHEMA test_api")
        conn.execute("SET search_path TO test_api")
        with conn.transaction():
            apply_schema(conn)
        for i in range(5):
            conn.execute(
                "INSERT INTO klines VALUES ('BTCUSDT','1m',%s,1,2,0.5,%s,10,15,3)",
                (now - timedelta(minutes=5 - i), 100 + i),
            )
        separator = "&" if "?" in DSN else "?"
        with TestClient(create_app(f"{DSN}{separator}options=-csearch_path%3Dtest_api")) as api:
            yield api
        conn.execute("DROP SCHEMA test_api CASCADE")


def test_ohlcv(client):
    rows = client.get(
        "/ohlcv",
        params={"symbol": "btcusdt", "interval": "1m", "limit": 2, "indicators": True, "window": 2},
    ).json()
    assert [r["close"] for r in rows] == [103, 104]
    assert rows[-1]["vwap"] == 1.5
    assert client.get("/ohlcv", params={"symbol": "ZZZUSDT"}).status_code == 404
    assert client.get("/ohlcv", params={"symbol": "a;drop"}).status_code == 422


def test_health_and_prices(client):
    body = client.get("/health").json()
    assert body["klines"]["1m"]["fresh"] is True
    assert body["status"] == "degraded"  # aucune bougie 1h
    assert client.get("/prices").json() == []
