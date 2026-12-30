"""Chargement Parquet -> PostgreSQL par COPY puis UPSERT."""

import argparse
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import psycopg
from psycopg import sql

from src.logging_utils import get_logger

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
SCHEMA_FILE = ROOT / "storage/schema.sql"
KEYS = {
    "klines": ["symbol", "interval", "timestamp"],
    "coin_markets": ["symbol"],
    "coin_categories": ["symbol"],
    "book_ticker": ["symbol"],
}
# Colonne d'horodatage : une version plus ancienne n'écrase pas une plus récente.
VERSIONED = {"coin_markets": "fetched_at", "book_ticker": "updated_at"}

log = get_logger(__name__)


def apply_schema(conn: psycopg.Connection) -> None:
    conn.execute("SELECT pg_advisory_xact_lock(42)")  # DAGs concurrents
    conn.execute(SCHEMA_FILE.read_text())


def upsert(conn: psycopg.Connection, table: str, frame: pl.DataFrame) -> int:
    """Retourne le nombre de lignes insérées ou réellement modifiées."""
    keys = KEYS[table]
    values = [c for c in frame.columns if c not in keys]
    names = {
        "table": sql.Identifier(table),
        "columns": sql.SQL(", ").join(map(sql.Identifier, frame.columns)),
        "keys": sql.SQL(", ").join(map(sql.Identifier, keys)),
        "updates": sql.SQL(", ").join(
            sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in values
        ),
        "old": sql.SQL(", ").join(sql.Identifier(table, c) for c in values),
        "new": sql.SQL(", ").join(sql.Identifier("excluded", c) for c in values),
        "guard": sql.SQL("AND EXCLUDED.{c} >= {t}.{c}").format(
            c=sql.Identifier(VERSIONED[table]), t=sql.Identifier(table)
        )
        if table in VERSIONED
        else sql.SQL(""),
    }
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("CREATE TEMP TABLE staging (LIKE {table}) ON COMMIT DROP").format(**names)
        )
        with cur.copy(sql.SQL("COPY staging ({columns}) FROM STDIN").format(**names)) as copy:
            for row in frame.iter_rows():
                copy.write_row(row)
        cur.execute(
            sql.SQL(
                "INSERT INTO {table} ({columns}) SELECT {columns} FROM staging "
                "ON CONFLICT ({keys}) DO UPDATE SET {updates} "
                "WHERE ({old}) IS DISTINCT FROM ({new}) {guard}"
            ).format(**names)
        )
        changed = cur.rowcount
        cur.execute("DROP TABLE staging")
    return changed


def recent_klines(data_dir: Path, interval: str, days: int) -> pl.DataFrame:
    since = datetime.now(UTC) - timedelta(days=days)
    files = [
        path
        for path in (data_dir / f"klines/interval={interval}").glob("symbol=*/date=*/part.parquet")
        if path.parent.name.removeprefix("date=") >= f"{since:%Y-%m-%d}"
    ]
    if not files:
        raise FileNotFoundError(
            f"Aucune partition {interval} sur {days} jours : lancer le backfill"
        )
    frame = pl.read_parquet(files, hive_partitioning=False).filter(pl.col("timestamp") >= since)
    return frame.with_columns(pl.lit(interval).alias("interval"))


def latest_snapshot(data_dir: Path, kind: str) -> pl.DataFrame:
    files = sorted((data_dir / f"metadata/{kind}").rglob("part.parquet"))
    if not files:
        raise FileNotFoundError(f"Aucun snapshot CoinGecko '{kind}'")
    return pl.read_parquet(files[-1], hive_partitioning=False)


def load(job: str, interval: str = "1h", days: int = 30) -> int:
    """job : klines, markets ou categories. Une transaction par appel."""
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError("Variable d'environnement DATABASE_URL absente")
    if job == "klines":
        table, frame = "klines", recent_klines(DATA_DIR, interval, days)
    else:
        table, frame = f"coin_{job}", latest_snapshot(DATA_DIR, job)
    with psycopg.connect(dsn) as conn:
        apply_schema(conn)
        changed = upsert(conn, table, frame)
    log.info(
        "postgres_loaded",
        extra={"ctx": {"table": table, "read": frame.height, "changed": changed}},
    )
    return changed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=["klines", "markets", "categories", "all"])
    parser.add_argument("--interval", default="1h")
    parser.add_argument("--days", type=int, default=30)
    args = parser.parse_args()
    jobs = ["klines", "markets", "categories"] if args.job == "all" else [args.job]
    for job in jobs:
        load(job, args.interval, args.days)


if __name__ == "__main__":
    main()
