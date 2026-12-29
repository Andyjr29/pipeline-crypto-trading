"""Client REST asynchrone pour les données de marché publiques Binance (sans clé)."""

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from src.logging_utils import get_logger

# Hôte "market data only" : évite api.binance.com, souvent bloqué (451) depuis Colab.
BASE_URL = "https://data-api.binance.vision"
MAX_LIMIT = 1000
INTERVAL_MS = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}
# Stablecoins et devises fiat : sans intérêt pour l'analyse de prix.
EXCLUDED_BASES = {
    "USDC", "FDUSD", "TUSD", "USDP", "DAI", "USD1", "USDE", "BFUSD", "XUSD", "RLUSD",
    "EUR", "EURI", "AEUR", "GBP",
}  # fmt: skip

log = get_logger(__name__)


class BinanceError(RuntimeError):
    """Erreur définitive de l'API (après retries ou non réessayable)."""


class BinanceClient:
    def __init__(
        self,
        http: httpx.AsyncClient,
        max_retries: int = 5,
        concurrency: int = 5,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._http = http
        self._max_retries = max_retries
        self._semaphore = asyncio.Semaphore(concurrency)
        self._sleep = sleep
        self._blocked_until = 0.0  # pause partagée entre tâches après un 429
        self._banned = False

    async def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        loop = asyncio.get_running_loop()
        for attempt in range(self._max_retries + 1):
            async with self._semaphore:
                if self._banned:
                    raise BinanceError("IP bannie par Binance (418) : arrêt des requêtes")
                if (pause := self._blocked_until - loop.time()) > 0:
                    await self._sleep(pause)
                try:
                    response = await self._http.get(path, params=params)
                except httpx.TransportError as exc:
                    response, error = None, type(exc).__name__
                else:
                    error = f"HTTP {response.status_code}"

            if response is not None:
                if response.status_code == 200:
                    return response.json()
                if response.status_code == 418:
                    self._banned = True
                    raise BinanceError(
                        f"IP bannie (418), Retry-After={response.headers.get('Retry-After')}s"
                    )
                if response.status_code != 429 and response.status_code < 500:
                    raise BinanceError(f"{error} sur {path}: {response.text[:200]}")

            if attempt == self._max_retries:
                break
            delay = min(2**attempt, 60) + random.uniform(0, 1)
            if response is not None and response.status_code == 429:
                delay = max(delay, float(response.headers.get("Retry-After", 0)))
                self._blocked_until = max(self._blocked_until, loop.time() + delay)
            log.warning(
                "retry",
                extra={"ctx": {"path": path, "error": error, "delay_s": round(delay, 1)}},
            )
            await self._sleep(delay)
        raise BinanceError(f"Echec après {self._max_retries} retries: {error} sur {path}")

    async def klines(
        self, symbol: str, interval: str, start_ms: int, end_ms: int
    ) -> list[list[Any]]:
        """Toutes les bougies dont l'ouverture est dans [start_ms, end_ms], paginées."""
        step = INTERVAL_MS[interval]
        rows: list[list[Any]] = []
        cursor = start_ms
        while cursor <= end_ms:
            batch = await self.get(
                "/api/v3/klines",
                {
                    "symbol": symbol,
                    "interval": interval,
                    "startTime": cursor,
                    "endTime": end_ms,
                    "limit": MAX_LIMIT,
                },
            )
            rows.extend(batch)
            if len(batch) < MAX_LIMIT:
                break
            cursor = batch[-1][0] + step
        return rows

    async def top_usdt_symbols(self, n: int) -> list[str]:
        """Les n paires USDT actives au plus fort volume 24h (hors stablecoins)."""
        info = await self.get("/api/v3/exchangeInfo")
        tradable = {
            s["symbol"]
            for s in info["symbols"]
            if s["status"] == "TRADING"
            and s["quoteAsset"] == "USDT"
            and s["baseAsset"] not in EXCLUDED_BASES
            and s["symbol"].isascii()
        }
        tickers = await self.get("/api/v3/ticker/24hr")
        ranked = sorted(
            (t for t in tickers if t["symbol"] in tradable),
            key=lambda t: float(t["quoteVolume"]),
            reverse=True,
        )
        return [t["symbol"] for t in ranked[:n]]
