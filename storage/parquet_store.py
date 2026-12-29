"""Stockage Parquet partitionné : interval=/symbol=/date=, upsert sur (symbol, timestamp)."""

import os
from pathlib import Path
from typing import Any

import polars as pl

SCHEMA = {
    "symbol": pl.String,
    "timestamp": pl.Datetime("ms", "UTC"),
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "quote_volume": pl.Float64,
    "trades": pl.Int64,
}


def klines_to_frame(symbol: str, rows: list[list[Any]], now_ms: int) -> pl.DataFrame:
    """Convertit la réponse Binance ; écarte la bougie encore ouverte."""
    records = [
        (symbol, r[0], *(float(r[i]) for i in (1, 2, 3, 4, 5, 7)), int(r[8]))
        for r in rows
        if r[6] < now_ms
    ]
    raw_schema = {**SCHEMA, "timestamp": pl.Int64}
    frame = pl.DataFrame(records, schema=raw_schema, orient="row")
    return frame.with_columns(pl.col("timestamp").cast(SCHEMA["timestamp"]))


def upsert(frame: pl.DataFrame, root: Path, interval: str) -> int:
    """Fusionne dans les partitions existantes ; la version la plus récente gagne."""
    if frame.is_empty():
        return 0
    dated = frame.with_columns(pl.col("timestamp").dt.date().alias("_date"))
    for (symbol, day), part in dated.group_by("symbol", "_date"):
        path = root / f"interval={interval}" / f"symbol={symbol}" / f"date={day}" / "part.parquet"
        part = part.drop("_date")
        if path.exists():
            part = pl.concat([pl.read_parquet(path, hive_partitioning=False), part])
        part = part.unique(["symbol", "timestamp"], keep="last", maintain_order=True)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name("part.parquet.tmp")
        part.sort("timestamp").write_parquet(tmp)
        os.replace(tmp, path)  # écriture atomique
    return frame.height


def read_symbol(root: Path, interval: str, symbol: str) -> pl.DataFrame:
    files = sorted((root / f"interval={interval}" / f"symbol={symbol}").glob("date=*/*.parquet"))
    if not files:
        return pl.DataFrame(schema=SCHEMA)
    return pl.read_parquet(files, hive_partitioning=False).sort("timestamp")


def find_gaps(
    timestamps_ms: list[int], start_ms: int, end_ms: int, step_ms: int
) -> list[tuple[int, int]]:
    """Plages manquantes (première et dernière ouverture absentes) dans [start_ms, end_ms]."""
    gaps: list[tuple[int, int]] = []
    expected = start_ms
    for ts in sorted(t for t in timestamps_ms if start_ms <= t <= end_ms):
        if ts > expected:
            gaps.append((expected, ts - step_ms))
        expected = ts + step_ms
    if expected <= end_ms:
        gaps.append((expected, end_ms))
    return gaps
