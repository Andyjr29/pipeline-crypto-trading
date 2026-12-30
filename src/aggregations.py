"""Agrégats journaliers calculés avec DuckDB sur l'historique Parquet 1h."""

import os
from pathlib import Path

import duckdb

from src.logging_utils import get_logger

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"

log = get_logger(__name__)

QUERY = """
WITH candles AS (
    SELECT *,
        lag(close) OVER w AS prev_close,
        lag("timestamp") OVER w AS prev_ts
    FROM read_parquet($files, hive_partitioning = false)
    WINDOW w AS (PARTITION BY symbol ORDER BY "timestamp")
)
SELECT
    symbol,
    CAST("timestamp" AS DATE) AS day,
    arg_min(open, "timestamp") AS open,
    max(high) AS high,
    min(low) AS low,
    arg_max(close, "timestamp") AS close,
    sum(volume) AS volume,
    sum(quote_volume) / nullif(sum(volume), 0) AS vwap,
    -- Volatilité réalisée du jour ; les rendements à travers un trou sont ignorés.
    sqrt(sum(pow(ln(close / prev_close), 2))
         FILTER (WHERE "timestamp" - prev_ts = INTERVAL 1 HOUR)) AS realized_vol,
    count(*) = 24 AS complete
FROM candles
GROUP BY symbol, day
ORDER BY symbol, day
"""


def build_daily(data_dir: Path = DATA_DIR) -> int:
    """Recalcule tout le fichier puis le remplace : relancer donne le même résultat."""
    files = [str(p) for p in data_dir.glob("klines/interval=1h/*/*/part.parquet")]
    if not files:
        raise FileNotFoundError("Aucune donnée 1h : lancer le backfill")
    target = data_dir / "aggregates/daily.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name("daily.parquet.tmp")
    with duckdb.connect() as con:
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"CREATE TABLE daily AS {QUERY}", {"files": files})
        rows = con.execute("SELECT count(*) FROM daily").fetchone()[0]
        con.execute(f"COPY daily TO '{tmp.as_posix()}' (FORMAT parquet)")
    os.replace(tmp, target)
    log.info("daily_done", extra={"ctx": {"rows": rows}})
    return rows


if __name__ == "__main__":
    build_daily()
