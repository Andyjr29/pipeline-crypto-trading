import asyncio

import httpx
import pytest

from src.binance_rest import BinanceClient, BinanceError


async def no_sleep(_: float) -> None:
    return None


def run_klines(handler, end_ms: int = 0):
    async def main():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport, base_url="https://test") as http:
            client = BinanceClient(http, max_retries=2, sleep=no_sleep)
            return await client.klines("BTCUSDT", "1m", 0, end_ms)

    return asyncio.run(main())


def test_retry_after_429():
    calls = []

    def handler(request):
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "1"})
        return httpx.Response(200, json=[[0]])

    assert run_klines(handler) == [[0]]
    assert len(calls) == 2


def test_pagination():
    def handler(request):
        start = int(request.url.params["startTime"])
        end = int(request.url.params["endTime"])
        opens = range(start, end + 1, 60_000)
        return httpx.Response(200, json=[[t] for t in opens][:1000])

    rows = run_klines(handler, end_ms=1499 * 60_000)
    assert [r[0] for r in rows] == [i * 60_000 for i in range(1500)]


@pytest.mark.parametrize("status", [400, 418, 503])
def test_errors_raise(status):
    with pytest.raises(BinanceError):
        run_klines(lambda request: httpx.Response(status))
