"""Collector contre un serveur WebSocket local et une API REST simulée."""

import asyncio
import json

import httpx
from websockets.asyncio.server import serve

from src.binance_rest import BinanceClient
from src.binance_ws import STEP, Collector
from storage.parquet_store import read_symbol

NOW = 100 * STEP


def rest_row(opened: int) -> list:
    return [opened, "1", "2", "0.5", "1.5", "10", opened + STEP - 1, "15", 3]


def rest_handler(request):
    start, end = (int(request.url.params[k]) for k in ("startTime", "endTime"))
    return httpx.Response(200, json=[rest_row(t) for t in range(start, end + 1, STEP)])


def kline(opened: int, closed: bool = True) -> str:
    row = dict(zip("tohlcvTqn", rest_row(opened), strict=True))
    return json.dumps({"data": {"e": "kline", "k": row | {"s": "BTCUSDT", "x": closed}}})


def collect(tmp_path, messages: list[list[str]], seconds: float = 0.5) -> Collector:
    """Chaque sous-liste est envoyée sur une connexion, ensuite fermée."""

    async def main():
        queue = list(messages)

        async def server(ws):
            for message in queue.pop(0) if queue else []:
                await ws.send(message)
            await asyncio.sleep(0.05 if queue else 10)

        async with serve(server, "127.0.0.1", 0) as srv:
            port = srv.sockets[0].getsockname()[1]
            transport = httpx.MockTransport(rest_handler)
            async with httpx.AsyncClient(transport=transport, base_url="https://t") as http:
                collector = Collector(
                    ["BTCUSDT"],
                    BinanceClient(http),
                    root=tmp_path,
                    ws_url=f"ws://127.0.0.1:{port}/stream?streams=",
                    flush_every=0.1,
                    clock=lambda: NOW / 1000,
                )
                await collector.run(seconds)
                return collector

    return asyncio.run(main())


def test_reconnects_and_fills_gap_without_duplicates(tmp_path):
    first = [kline(95 * STEP), kline(99 * STEP, closed=False)]
    collector = collect(tmp_path, [first, [kline(99 * STEP)]])

    stored = read_symbol(tmp_path, "1m", "BTCUSDT")["timestamp"].dt.epoch("ms").to_list()
    assert collector.stats["reconnects"] >= 1
    assert stored == list(range(40 * STEP, 100 * STEP, STEP))


def test_restart_resumes_from_parquet(tmp_path):
    collect(tmp_path, [[]])
    collector = collect(tmp_path, [[]])
    assert collector.stats["recovered"] == 0
    assert read_symbol(tmp_path, "1m", "BTCUSDT").height == 60


def test_book_ticker_computes_spread():
    collector = Collector(["BTCUSDT"], rest=None)
    collector.handle(json.dumps({"data": {"s": "BTCUSDT", "b": "99", "a": "101"}}))
    assert collector._quotes["BTCUSDT"]["spread_bps"] == 200
