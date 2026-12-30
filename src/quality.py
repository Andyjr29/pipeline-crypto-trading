"""Contrôle qualité du Parquet : doublons et trous par paire et par intervalle."""

import sys
from pathlib import Path

import polars as pl

from src.binance_rest import INTERVAL_MS
from src.logging_utils import get_logger

DATA_DIR = Path(__file__).resolve().parents[1] / "data"

log = get_logger(__name__)


def check(data_dir: Path = DATA_DIR) -> pl.DataFrame:
    """Les trous sont comptés entre la première et la dernière bougie de chaque paire."""
    reports = []
    for interval, step in INTERVAL_MS.items():
        files = list(data_dir.glob(f"klines/interval={interval}/*/*/part.parquet"))
        if not files:
            continue
        ms = pl.col("timestamp").dt.epoch("ms")
        reports.append(
            pl.read_parquet(files, hive_partitioning=False)
            .group_by("symbol")
            .agg(
                rows=pl.len(),
                duplicates=pl.len() - ms.n_unique(),
                missing=(ms.max() - ms.min()) // step + 1 - ms.n_unique(),
            )
            .with_columns(interval=pl.lit(interval))
        )
    if not reports:
        raise FileNotFoundError("Aucune donnée à contrôler")
    return pl.concat(reports).sort("interval", "symbol")


def main() -> None:
    report = check()
    summary = report.group_by("interval").agg(
        pl.len().alias("symbols"), pl.sum("rows", "duplicates", "missing")
    )
    for row in summary.iter_rows(named=True):
        log.info("quality", extra={"ctx": row})
    # Code 1 si un doublon ou un trou existe : exploitable comme alerte.
    sys.exit(1 if report["duplicates"].sum() or report["missing"].sum() else 0)


if __name__ == "__main__":
    main()
