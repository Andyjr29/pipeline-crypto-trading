from datetime import UTC, datetime, timedelta

import polars as pl
import pytest

from src.transforms import add_indicators

HOUR = 3_600_000


def candles(hours: list[int], closes: list[float]) -> pl.DataFrame:
    t0 = datetime(2026, 12, 1, tzinfo=UTC)
    return pl.DataFrame(
        {
            "timestamp": [t0 + timedelta(hours=h) for h in hours],
            "close": closes,
            "volume": [1.0] * len(hours),
            "quote_volume": closes,
        }
    )


def test_indicators():
    out = add_indicators(candles([0, 1, 2], [100.0, 110.0, 121.0]), HOUR, window=2)
    assert out["return"][1] == pytest.approx(0.1)
    assert out["vwap"][2] == pytest.approx(115.5)
    assert out["volatility"][2] == pytest.approx(0.0, abs=1e-9)


def test_gap_gives_null_return():
    out = add_indicators(candles([0, 1, 5], [100.0, 110.0, 121.0]), HOUR, window=2)
    assert out["return"][2] is None
