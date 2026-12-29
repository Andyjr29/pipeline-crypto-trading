import asyncio
from datetime import UTC, datetime

import httpx
import polars as pl

from src.coingecko import CoinGeckoClient, market_records, select_universe
from storage.metadata_store import write_snapshot


def coin(symbol: str, name: str, cap: int | None = 10) -> dict:
    return {"id": name.lower(), "symbol": symbol, "name": name, "market_cap": cap}


def test_markets_retries_429_and_maps_symbols():
    calls, waits = [], []

    def handler(request):
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "7"})
        return httpx.Response(200, json=[coin("btc", "Bitcoin")])

    async def sleep(delay):
        waits.append(delay)

    async def main():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport, base_url="https://test") as http:
            return await CoinGeckoClient(http, sleep=sleep).markets(["BTCUSDT", "ZZZUSDT"])

    assert list(asyncio.run(main())) == ["BTCUSDT"]
    assert waits[0] >= 7
    assert calls[-1].url.params["symbols"] == "btc,zzz"


def test_universe_excludes_stocks_stables_and_unknown():
    markets = {
        "BTCUSDT": coin("btc", "Bitcoin"),
        "NVDABUSDT": coin("nvdab", "NVIDIA Tokenized bStocks"),
        "UUSDT": coin("u", "United Stables"),
    }
    candidates = ["NVDABUSDT", "UUSDT", "ZZZUSDT", "BTCUSDT"]
    assert select_universe(candidates, markets, 55) == ["BTCUSDT"]


def test_snapshot_is_idempotent(tmp_path):
    path = tmp_path / "part.parquet"
    records = market_records(
        {"BTCUSDT": coin("btc", "Bitcoin", None)}, datetime(2026, 12, 29, tzinfo=UTC)
    )
    write_snapshot(records, path)
    write_snapshot(records, path)
    assert pl.read_parquet(path).height == 1


def test_markets_batches_by_50_and_keeps_largest_cap():
    sizes = []

    def handler(request):
        batch = request.url.params["symbols"].split(",")
        sizes.append(len(batch))
        if len(batch) > 50:
            return httpx.Response(400)
        rows = [coin(b, b) for b in batch] + [coin(batch[0], "clone", 1)]
        return httpx.Response(200, json=rows)

    async def main():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport, base_url="https://test") as http:
            return await CoinGeckoClient(http).markets([f"C{i}USDT" for i in range(120)])

    result = asyncio.run(main())
    assert sizes == [50, 50, 20]
    assert len(result) == 120
    assert result["C0USDT"]["name"] == "c0"
