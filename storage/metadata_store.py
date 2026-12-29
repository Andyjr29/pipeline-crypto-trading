"""Snapshots CoinGecko en Parquet : une partition par période, réécrite à chaque relance."""

import os
from pathlib import Path
from typing import Any

import polars as pl


def write_snapshot(records: list[dict[str, Any]], path: Path) -> int:
    """Remplace atomiquement la partition : relancer ne crée aucun doublon."""
    if not records:
        raise ValueError(f"Snapshot vide, partition conservée : {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    pl.DataFrame(records, infer_schema_length=None).write_parquet(tmp)
    os.replace(tmp, path)
    return len(records)
