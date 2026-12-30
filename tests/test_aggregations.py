import polars as pl
import pytest

from src.aggregations import build_daily
from src.quality import check
from storage.parquet_store import klines_to_frame, upsert

HOUR = 3_600_000


def write(tmp_path, hours: list[int]) -> None:
    rows = [[h * HOUR, "1", "2", "0.5", "1.5", "10", h * HOUR + 1, "15", 3] for h in hours]
    upsert(klines_to_frame("BTCUSDT", rows, 10**12), tmp_path / "klines", "1h")


def test_daily_is_idempotent(tmp_path):
    write(tmp_path, list(range(25)))
    assert build_daily(tmp_path) == build_daily(tmp_path) == 2
    daily = pl.read_parquet(tmp_path / "aggregates/daily.parquet")
    assert daily["complete"].to_list() == [True, False]
    assert daily["vwap"][0] == pytest.approx(1.5)
    assert daily["realized_vol"][0] == 0


def test_quality_counts_gaps(tmp_path):
    write(tmp_path, [0, 1, 4])
    report = check(tmp_path)
    assert (report["missing"][0], report["duplicates"][0]) == (2, 0)
