"""API FastAPI en lecture seule : /prices, /ohlcv, /health."""

import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

import polars as pl
import psycopg
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from src.binance_rest import INTERVAL_MS
from src.logging_utils import get_logger
from src.transforms import add_indicators

log = get_logger(__name__)

# Âge maximal (secondes depuis la clôture) avant de déclarer les données périmées.
MAX_AGE_S = {"1m": 180, "1h": 2 * 3600}
OHLCV_COLUMNS = ["timestamp", "open", "high", "low", "close", "volume", "quote_volume", "trades"]


def create_app(dsn: str | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        url = dsn or os.environ["DATABASE_URL"]
        async with AsyncConnectionPool(
            url,
            min_size=1,
            max_size=10,
            timeout=2,
            open=False,
            kwargs={"autocommit": True, "row_factory": dict_row, "connect_timeout": 2},
        ) as pool:
            app.state.pool = pool
            yield

    app = FastAPI(title="Pipeline Crypto Trading", lifespan=lifespan)

    async def fetch(request: Request, query: str, params: tuple = ()) -> list[dict]:
        async with request.app.state.pool.connection() as conn:
            cursor = await conn.execute(query, params)
            return await cursor.fetchall()

    @app.exception_handler(psycopg.OperationalError)
    async def database_down(request: Request, exc: psycopg.OperationalError) -> JSONResponse:
        log.error("database_unavailable", extra={"ctx": {"error": type(exc).__name__}})
        return JSONResponse({"detail": "Base de données indisponible"}, status_code=503)

    @app.get("/prices")
    async def prices(
        request: Request,
        symbol: Annotated[list[str] | None, Query()] = None,
    ) -> list[dict]:
        """Dernier prix (milieu bid/ask), spread et capitalisation."""
        wanted = [s.upper() for s in symbol] if symbol else None
        return await fetch(
            request,
            """
            SELECT b.symbol, m.name, (b.bid + b.ask) / 2 AS price, b.bid, b.ask,
                   b.spread_bps, m.market_cap, b.updated_at
            FROM book_ticker b LEFT JOIN coin_markets m USING (symbol)
            WHERE %s::text[] IS NULL OR b.symbol = ANY(%s::text[])
            ORDER BY m.market_cap DESC NULLS LAST, b.symbol
            """,
            (wanted, wanted),
        )

    @app.get("/ohlcv")
    async def ohlcv(
        request: Request,
        symbol: Annotated[str, Query(pattern=r"^[A-Za-z0-9]{5,20}$")],
        interval: Literal["1m", "1h"] = "1h",
        limit: Annotated[int, Query(ge=1, le=1000)] = 200,
        start: datetime | None = None,
        end: datetime | None = None,
        indicators: bool = False,
        window: Annotated[int, Query(ge=2, le=500)] = 24,
    ) -> list[dict]:
        """Les `limit` dernières bougies de la plage, en ordre chronologique."""
        step = INTERVAL_MS[interval]
        start, end = (d.replace(tzinfo=d.tzinfo or UTC) if d else None for d in (start, end))
        # Quelques bougies de plus pour amorcer les indicateurs.
        warmup = window if indicators else 0
        lower = start - timedelta(milliseconds=step * warmup) if start else None
        rows = await fetch(
            request,
            """
            SELECT "timestamp", open, high, low, close, volume, quote_volume, trades
            FROM klines
            WHERE symbol = %s AND "interval" = %s
              AND "timestamp" >= COALESCE(%s, '-infinity'::timestamptz)
              AND "timestamp" <= COALESCE(%s, 'infinity'::timestamptz)
            ORDER BY "timestamp" DESC LIMIT %s
            """,
            (symbol.upper(), interval, lower, end, limit + warmup),
        )
        if indicators and rows:
            frame = pl.DataFrame(rows, infer_schema_length=None).select(OHLCV_COLUMNS)
            rows = add_indicators(frame, step, window).to_dicts()
        else:
            rows.reverse()
        if start:
            rows = [r for r in rows if r["timestamp"] >= start]
        if not rows:
            raise HTTPException(404, "Aucune bougie pour cette paire et cette plage")
        return rows[-limit:]

    @app.get("/health")
    async def health(request: Request) -> JSONResponse:
        """503 si la base est injoignable ; 'degraded' si des données sont périmées."""
        rows = await fetch(
            request,
            """
            SELECT i.name, (SELECT max("timestamp") FROM klines WHERE "interval" = i.name) AS last
            FROM unnest(ARRAY['1m', '1h']) AS i(name)
            """,
        )
        now = datetime.now(UTC)
        freshness = {}
        for row in rows:
            age = None
            if row["last"]:
                closed_at = row["last"] + timedelta(milliseconds=INTERVAL_MS[row["name"]])
                age = round((now - closed_at).total_seconds())
            freshness[row["name"]] = {
                "age_s": age,
                "fresh": age is not None and age <= MAX_AGE_S[row["name"]],
            }
        status = "ok" if all(f["fresh"] for f in freshness.values()) else "degraded"
        return JSONResponse({"status": status, "database": "up", "klines": freshness})

    return app


app = create_app()
