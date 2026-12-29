"""Batch CoinGecko (plan Demo) : market caps horaires, catégories hebdomadaires."""

import argparse
import asyncio
import json
import os
import random
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import httpx

from src.backfill import ROOT, SYMBOLS_FILE
from src.binance_rest import BASE_URL as BINANCE_URL
from src.binance_rest import BinanceClient
from src.logging_utils import get_logger
from storage.metadata_store import write_snapshot

BASE_URL = "https://api.coingecko.com/api/v3"
METADATA_DIR = ROOT / "data/metadata"
SYMBOLS_PER_CALL = 50
PAGE_SIZE = 250
MAX_PAGES = 4
EXTRA_STABLES = {"U", "RWUSD"}
MARKET_FIELDS = ("current_price", "market_cap", "total_volume", "circulating_supply")

log = get_logger(__name__)


class CoinGeckoError(RuntimeError):
    pass


def base_asset(symbol: str) -> str:
    return symbol.removesuffix("USDT").lower()


class CoinGeckoClient:
    def __init__(
        self,
        http: httpx.AsyncClient,
        max_retries: int = 4,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._http = http
        self._max_retries = max_retries
        self._sleep = sleep

    async def get(self, path: str, params: dict[str, Any]) -> Any:
        for attempt in range(self._max_retries + 1):
            retry_after = 0.0
            try:
                response = await self._http.get(path, params=params)
            except httpx.TransportError as exc:
                error = type(exc).__name__
            else:
                if response.status_code == 200:
                    return response.json()
                error = f"HTTP {response.status_code}"
                if response.status_code == 429:
                    retry_after = float(response.headers.get("Retry-After", 60))
                elif response.status_code < 500:
                    raise CoinGeckoError(f"{error} sur {path}: {response.text[:200]}")
            if attempt < self._max_retries:
                delay = max(min(2**attempt, 60) + random.uniform(0, 1), retry_after)
                log.warning("retry", extra={"ctx": {"path": path, "error": error}})
                await self._sleep(delay)
        raise CoinGeckoError(f"Echec après retries : {error} sur {path}")

    async def markets(self, symbols: list[str]) -> dict[str, dict[str, Any]]:
        """Indexé par symbole Binance. Lots de 50 (limite de l'API), 1 crédit par page."""
        bases = [base_asset(s) for s in symbols]
        rows: list[dict[str, Any]] = []
        for start in range(0, len(bases), SYMBOLS_PER_CALL):
            batch = ",".join(bases[start : start + SYMBOLS_PER_CALL])
            for page in range(1, MAX_PAGES + 1):
                result = await self.get(
                    "/coins/markets",
                    {
                        "vs_currency": "usd",
                        "symbols": batch,
                        "include_tokens": "top",
                        "per_page": PAGE_SIZE,
                        "page": page,
                    },
                )
                rows.extend(result)
                if len(result) < PAGE_SIZE:
                    break
        # Ticker ambigu : la plus grosse capitalisation gagne, quoi que renvoie l'API.
        by_base: dict[str, dict[str, Any]] = {}
        for row in sorted(rows, key=lambda r: r.get("market_cap") or 0, reverse=True):
            by_base.setdefault(row["symbol"].lower(), row)
        return {s: by_base[base_asset(s)] for s in symbols if base_asset(s) in by_base}


def market_records(
    markets: dict[str, dict[str, Any]], fetched_at: datetime
) -> list[dict[str, Any]]:
    return [
        {
            "symbol": symbol,
            "coin_id": row["id"],
            "name": row["name"],
            **{f: None if row.get(f) is None else float(row[f]) for f in MARKET_FIELDS},
            "fetched_at": fetched_at,
        }
        for symbol, row in markets.items()
    ]


def select_universe(
    candidates: list[str], markets: dict[str, dict[str, Any]], top: int
) -> list[str]:
    """Garde les paires connues de CoinGecko, hors actions tokenisées (bStocks) et stables."""
    return [
        s
        for s in candidates
        if s in markets
        and "bstock" not in markets[s]["name"].lower()
        and base_asset(s).upper() not in EXTRA_STABLES
    ][:top]


def _http() -> httpx.AsyncClient:
    key = os.environ.get("COINGECKO_API_KEY")
    if not key:
        raise CoinGeckoError("Variable d'environnement COINGECKO_API_KEY absente")
    return httpx.AsyncClient(base_url=BASE_URL, headers={"x-cg-demo-api-key": key}, timeout=20)


async def run_markets() -> int:
    symbols = json.loads(SYMBOLS_FILE.read_text())
    async with _http() as http:
        markets = await CoinGeckoClient(http).markets(symbols)
    if unmapped := sorted(set(symbols) - set(markets)):
        log.warning("unmapped", extra={"ctx": {"symbols": unmapped}})
    now = datetime.now(UTC)
    path = METADATA_DIR / f"markets/date={now:%Y-%m-%d}/hour={now:%H}/part.parquet"
    count = write_snapshot(market_records(markets, now), path)
    log.info("markets_done", extra={"ctx": {"rows": count}})
    return count


async def run_categories() -> int:
    """1 crédit par coin, espacés pour rester sous la limite par minute."""
    symbols = json.loads(SYMBOLS_FILE.read_text())
    async with _http() as http:
        client = CoinGeckoClient(http)
        records = []
        for symbol, row in (await client.markets(symbols)).items():
            detail = await client.get(
                f"/coins/{row['id']}",
                {
                    k: "false"
                    for k in (
                        "localization",
                        "tickers",
                        "market_data",
                        "community_data",
                        "developer_data",
                    )
                },
            )
            categories = [c for c in detail.get("categories", []) if c]
            records.append({"symbol": symbol, "coin_id": row["id"], "categories": categories})
            await asyncio.sleep(1)
    path = METADATA_DIR / f"categories/date={datetime.now(UTC):%Y-%m-%d}/part.parquet"
    count = write_snapshot(records, path)
    log.info("categories_done", extra={"ctx": {"rows": count}})
    return count


async def refresh_universe(top: int = 55) -> list[str]:
    async with httpx.AsyncClient(base_url=BINANCE_URL, timeout=15) as http:
        candidates = await BinanceClient(http).top_usdt_symbols(200)
    async with _http() as http:
        markets = await CoinGeckoClient(http).markets(candidates)
    symbols = select_universe(candidates, markets, top)
    if len(symbols) < 50:
        raise CoinGeckoError(f"Seulement {len(symbols)} paires retenues, fichier conservé")
    SYMBOLS_FILE.write_text(json.dumps(symbols, indent=2))
    skipped = [s for s in candidates[: candidates.index(symbols[-1])] if s not in symbols]
    log.info("universe_done", extra={"ctx": {"kept": len(symbols), "skipped": skipped}})
    return symbols


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=["markets", "categories", "universe"])
    job = parser.parse_args().job
    jobs = {"markets": run_markets, "categories": run_categories, "universe": refresh_universe}
    asyncio.run(jobs[job]())


if __name__ == "__main__":
    main()
