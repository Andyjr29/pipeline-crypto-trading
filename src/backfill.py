"""Backfill des klines vers Parquet. Réutilisable depuis un DAG Airflow."""

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path

import httpx

from src.binance_rest import BASE_URL, INTERVAL_MS, BinanceClient
from src.logging_utils import get_logger
from storage.parquet_store import find_gaps, klines_to_frame, read_symbol, upsert

# Chemins absolus : Airflow n'exécute pas les tâches depuis la racine du repo.
ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data/klines"
SYMBOLS_FILE = ROOT / "storage/symbols.json"

log = get_logger(__name__)


async def backfill_symbol(
    client: BinanceClient, symbol: str, interval: str, start_ms: int, now_ms: int, root: Path
) -> int:
    step = INTERVAL_MS[interval]
    end_ms = now_ms // step * step - step  # dernière bougie clôturée

    async def load(start: int, end: int) -> int:
        rows = await client.klines(symbol, interval, start, end)
        frame = klines_to_frame(symbol, rows, now_ms)
        return await asyncio.to_thread(upsert, frame, root, interval)

    def gaps() -> list[tuple[int, int]]:
        stored = read_symbol(root, interval, symbol)["timestamp"].dt.epoch("ms").to_list()
        return find_gaps(stored, start_ms, end_ms, step)

    rows = await load(start_ms, end_ms)
    for gap_start, gap_end in gaps():  # une tentative de réparation
        rows += await load(gap_start, gap_end)
    remaining = gaps()
    if remaining:
        missing = sum((end - start) // step + 1 for start, end in remaining)
        log.warning(
            "gaps", extra={"ctx": {"symbol": symbol, "ranges": len(remaining), "missing": missing}}
        )
    log.info("symbol_done", extra={"ctx": {"symbol": symbol, "rows": rows}})
    return rows


async def run_backfill(
    interval: str = "1h", days: int = 30, top: int = 55, refresh_symbols: bool = False
) -> list[str]:
    """Retourne la liste des symboles en échec."""
    now_ms = int(time.time() * 1000)
    step = INTERVAL_MS[interval]
    start_ms = (now_ms - days * 86_400_000) // step * step

    async with httpx.AsyncClient(base_url=BASE_URL, timeout=15) as http:
        client = BinanceClient(http)
        # Liste figée et versionnée : deux relances traitent le même univers.
        if refresh_symbols or not SYMBOLS_FILE.exists():
            symbols = await client.top_usdt_symbols(top)
            SYMBOLS_FILE.write_text(json.dumps(symbols, indent=2))
        else:
            symbols = json.loads(SYMBOLS_FILE.read_text())

        results = await asyncio.gather(
            *(backfill_symbol(client, s, interval, start_ms, now_ms, DATA_DIR) for s in symbols),
            return_exceptions=True,
        )

    failed = []
    for symbol, result in zip(symbols, results, strict=True):
        if isinstance(result, BaseException):
            failed.append(symbol)
            log.error("symbol_failed", extra={"ctx": {"symbol": symbol, "error": repr(result)}})
    log.info(
        "backfill_done",
        extra={"ctx": {"symbols": len(symbols), "failed": len(failed), "interval": interval}},
    )
    return failed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", default="1h", choices=INTERVAL_MS)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--top", type=int, default=55)
    parser.add_argument("--refresh-symbols", action="store_true")
    args = parser.parse_args()
    failed = asyncio.run(run_backfill(args.interval, args.days, args.top, args.refresh_symbols))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
