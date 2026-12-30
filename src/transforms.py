"""Indicateurs sur bougies : rendements, VWAP glissant, volatilité réalisée."""

import polars as pl


def add_indicators(frame: pl.DataFrame, step_ms: int, window: int = 24) -> pl.DataFrame:
    """Attend une seule paire. Les trous temporels donnent des valeurs nulles, pas fausses.

    - return : rendement simple par rapport à la bougie précédente
    - vwap : volume en USDT / volume de base sur `window` bougies
    - volatility : écart-type des rendements log sur `window` bougies (non annualisé)
    """
    contiguous = pl.col("timestamp").diff().dt.total_milliseconds() == step_ms
    previous = pl.when(contiguous).then(pl.col("close").shift(1))
    volume = pl.col("volume").rolling_sum(window)
    return (
        frame.sort("timestamp")
        .with_columns(
            (pl.col("close") / previous - 1).alias("return"),
            pl.when(volume > 0)
            .then(pl.col("quote_volume").rolling_sum(window) / volume)
            .alias("vwap"),
            (pl.col("close") / previous).log().alias("_log_return"),
        )
        .with_columns(pl.col("_log_return").rolling_std(window).alias("volatility"))
        .drop("_log_return")
    )
