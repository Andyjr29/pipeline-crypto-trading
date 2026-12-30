"""Collector temps réel : bougies 1m clôturées et meilleurs bid/ask (spread)."""

import argparse
import asyncio
import json
import os
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import polars as pl
import psycopg
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

from src.backfill import DATA_DIR, SYMBOLS_FILE
from src.binance_rest import BASE_URL, BinanceClient, BinanceError
from src.logging_utils import get_logger
from storage.parquet_store import klines_to_frame, upsert
from storage.postgres import apply_schema
from storage.postgres import upsert as pg_upsert

WS_URL = "wss://data-stream.binance.vision/stream?streams="
INTERVAL = "1m"
STEP = 60_000
MAX_CATCHUP_MS = 24 * 3_600_000  # au-delà : relancer le backfill

log = get_logger(__name__)


class Collector:
    def __init__(
        self,
        symbols: list[str],
        rest: BinanceClient,
        root: Path = DATA_DIR,
        dsn: str | None = None,
        ws_url: str = WS_URL,
        flush_every: float = 5.0,
        silence_timeout: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.symbols = symbols
        self._rest = rest
        self._root = root
        self._dsn = dsn
        streams = [f"{s.lower()}@{k}" for s in symbols for k in (f"kline_{INTERVAL}", "bookTicker")]
        self._url = ws_url + "/".join(streams)
        self._flush_every = flush_every
        self._silence_timeout = silence_timeout
        self._clock = clock
        self._candles: dict[tuple[str, int], list[Any]] = {}
        self._quotes: dict[str, dict[str, Any]] = {}
        self._last: dict[str, int] = {}  # dernière ouverture reçue, par symbole
        self._tasks: set[asyncio.Task] = set()
        self._stop = asyncio.Event()
        self.stats = {"messages": 0, "candles": 0, "recovered": 0, "reconnects": 0}

    # --- Réception ---
    def handle(self, raw: str) -> bool:
        """Traite un message ; False si le serveur annonce sa fermeture."""
        message = json.loads(raw)
        data = message.get("data", message)
        self.stats["messages"] += 1
        if data.get("e") == "serverShutdown":
            return False
        if data.get("e") == "kline":
            k = data["k"]
            if k["x"]:  # bougie clôturée uniquement
                symbol, opened = k["s"], k["t"]
                previous = self._last.get(symbol)
                if previous is not None and opened > previous + STEP:
                    self._spawn(self.recover(symbol, previous + STEP, opened - STEP))
                self._candles[symbol, opened] = [k[f] for f in "tohlcvTqn"]
                self._last[symbol] = max(opened, previous or 0)
        elif "b" in data and "a" in data:  # bookTicker (sans champ "e" en spot)
            bid, ask = float(data["b"]), float(data["a"])
            self._quotes[data["s"]] = {
                "symbol": data["s"],
                "bid": bid,
                "ask": ask,
                "spread": ask - bid,
                "spread_bps": (ask - bid) / ((ask + bid) / 2) * 10_000,
                "updated_at": datetime.fromtimestamp(self._clock(), UTC),
            }
        return True

    # --- Rattrapage des trous par REST ---
    def _spawn(self, coroutine) -> None:
        task = asyncio.create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def recover(self, symbol: str, start: int, end: int | None = None) -> None:
        now = int(self._clock() * 1000)
        end = end if end is not None else now // STEP * STEP - STEP
        if start < now - MAX_CATCHUP_MS:
            log.warning("gap_too_old", extra={"ctx": {"symbol": symbol}})
            start = (now - MAX_CATCHUP_MS) // STEP * STEP
        if start > end:
            return
        try:
            rows = await self._rest.klines(symbol, INTERVAL, start, end)
        except BinanceError as exc:
            log.error("recover_failed", extra={"ctx": {"symbol": symbol, "error": str(exc)}})
            return
        for row in rows:
            if row[6] < now:
                self._candles[symbol, row[0]] = row[:9]
                self._last[symbol] = max(row[0], self._last.get(symbol, 0))
                self.stats["recovered"] += 1

    def load_checkpoints(self) -> None:
        """Reprise après redémarrage : dernière bougie présente dans le Parquet."""
        for symbol in self.symbols:
            folder = self._root / f"interval={INTERVAL}/symbol={symbol}"
            partitions = sorted(folder.glob("date=*"))
            if partitions:
                frame = pl.read_parquet(partitions[-1] / "part.parquet", hive_partitioning=False)
                self._last[symbol] = frame["timestamp"].dt.epoch("ms").max()

    def _catch_up(self) -> None:
        recent = int(self._clock() * 1000) // STEP * STEP - 60 * STEP
        for symbol in self.symbols:
            start = self._last[symbol] + STEP if symbol in self._last else recent
            self._spawn(self.recover(symbol, start))

    # --- Écriture ---
    def _write(self, candles: dict, quotes: list[dict]) -> int:
        frames = []
        for symbol in {s for s, _ in candles}:
            rows = [row for (s, _), row in candles.items() if s == symbol]
            frames.append(klines_to_frame(symbol, rows, now_ms=2**62))
        frame = pl.concat(frames) if frames else None
        if frame is not None:
            upsert(frame, self._root, INTERVAL)
        if self._dsn and (frame is not None or quotes):
            with psycopg.connect(self._dsn, connect_timeout=5) as conn:
                if frame is not None:
                    pg_upsert(conn, "klines", frame.with_columns(interval=pl.lit(INTERVAL)))
                if quotes:
                    pg_upsert(conn, "book_ticker", pl.DataFrame(quotes))
        return len(candles)

    async def flush(self) -> None:
        candles, self._candles = self._candles, {}
        quotes, self._quotes = self._quotes, {}
        try:
            self.stats["candles"] += await asyncio.to_thread(
                self._write, candles, list(quotes.values())
            )
        except (OSError, psycopg.Error) as exc:
            # Rien n'est perdu : on réessaie au prochain cycle (upsert idempotent).
            self._candles = candles | self._candles
            self._quotes = quotes | self._quotes
            log.error("flush_failed", extra={"ctx": {"error": str(exc)}})

    # --- Boucles ---
    async def listen(self) -> None:
        attempt = 0
        while True:
            try:
                async with connect(self._url, open_timeout=10) as ws:
                    log.info("connected", extra={"ctx": {"symbols": len(self.symbols)}})
                    self._catch_up()  # après l'abonnement : aucun intervalle non couvert
                    while True:
                        raw = await asyncio.wait_for(ws.recv(), self._silence_timeout)
                        attempt = 0
                        if not self.handle(raw):
                            break
                delay = 0.0
            except (OSError, TimeoutError, WebSocketException) as exc:
                delay = min(2**attempt, 60) + random.uniform(0, 1)
                attempt += 1
                log.warning(
                    "disconnected",
                    extra={"ctx": {"error": type(exc).__name__, "retry_s": round(delay, 1)}},
                )
            self.stats["reconnects"] += 1
            await asyncio.sleep(delay)

    async def _flush_loop(self) -> None:
        """Seul écrivain ; arrêté par événement pour ne jamais couper une écriture."""
        ticks = 0
        while True:
            stopping = self._stop.is_set()
            if not stopping:
                try:
                    await asyncio.wait_for(self._stop.wait(), self._flush_every)
                except TimeoutError:
                    pass
            await self.flush()
            if stopping:
                return
            ticks += 1
            if ticks % 12 == 0:
                oldest = min(self._last.values(), default=None)
                age = None if oldest is None else round(self._clock() - (oldest + STEP) / 1000)
                log.info("freshness", extra={"ctx": {**self.stats, "oldest_candle_age_s": age}})

    async def run(self, duration: float | None = None) -> None:
        if self._dsn:
            with psycopg.connect(self._dsn) as conn:
                apply_schema(conn)
        self.load_checkpoints()
        listener = asyncio.create_task(self.listen())
        writer = asyncio.create_task(self._flush_loop())
        try:
            done, _ = await asyncio.wait(
                [listener, writer], timeout=duration, return_when="FIRST_COMPLETED"
            )
            for job in done:
                job.result()  # propage une erreur inattendue
        finally:
            listener.cancel()
            await asyncio.gather(listener, *self._tasks, return_exceptions=True)
            self._stop.set()  # dernier flush, après la fin des rattrapages
            await writer
            log.info("stopped", extra={"ctx": self.stats})


async def amain(duration: float | None) -> None:
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=15) as http:
        collector = Collector(
            json.loads(SYMBOLS_FILE.read_text()),
            BinanceClient(http),
            dsn=os.environ.get("DATABASE_URL"),
        )
        await collector.run(duration)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, help="secondes ; illimité par défaut")
    asyncio.run(amain(parser.parse_args().duration))


if __name__ == "__main__":
    main()
