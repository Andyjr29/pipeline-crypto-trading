"""Génère la section « Résultats » du README à partir des données réellement chargées."""

import os
import time
from datetime import datetime
from pathlib import Path

import polars as pl

from src.quality import check
from storage.postgres import latest_snapshot

ROOT = Path(__file__).resolve().parents[1]
START, END = "<!-- resultats:debut -->", "<!-- resultats:fin -->"


def number(value: float, decimals: int = 0) -> str:
    """Format français : 1 234,5."""
    return f"{value:,.{decimals}f}".replace(",", " ").replace(".", ",")


def table(headers: list[str], rows: list[list[str]]) -> str:
    lines = [headers, ["---"] * len(headers), *rows]
    return "\n".join("| " + " | ".join(line) + " |" for line in lines)


def read(data_dir: Path, pattern: str) -> pl.DataFrame | None:
    files = list(data_dir.glob(pattern))
    return pl.read_parquet(files, hive_partitioning=False) if files else None


def volume_section(data_dir: Path) -> str:
    sources = {
        "Klines 1h (Parquet)": "klines/interval=1h/*/*/part.parquet",
        "Klines 1m (Parquet)": "klines/interval=1m/*/*/part.parquet",
        "Agrégats journaliers": "aggregates/daily.parquet",
    }
    rows = []
    for label, pattern in sources.items():
        frame = read(data_dir, pattern)
        if frame is not None:
            rows.append([label, number(frame.height), number(frame["symbol"].n_unique())])
    return "### Volumétrie\n\n" + table(["Jeu de données", "Lignes", "Paires"], rows)


def quality_section(data_dir: Path) -> str:
    summary = (
        check(data_dir)
        .group_by("interval")
        .agg(pl.len().alias("symbols"), pl.sum("duplicates", "missing"))
        .sort("interval")
    )
    rows = [
        [r["interval"], number(r["symbols"]), number(r["duplicates"]), number(r["missing"])]
        for r in summary.iter_rows(named=True)
    ]
    headers = ["Intervalle", "Paires", "Doublons", "Bougies manquantes"]
    return "### Qualité\n\n" + table(headers, rows)


def market_section(data_dir: Path) -> str:
    daily = read(data_dir, "aggregates/daily.parquet")
    stats = (
        daily.sort("day")
        .group_by("symbol")
        .agg(
            change=(pl.col("close").last() / pl.col("open").first() - 1) * 100,
            last=pl.col("close").last(),
            vol=pl.col("realized_vol").filter(pl.col("complete")).mean() * 100,
        )
    )
    top = (
        latest_snapshot(data_dir, "markets")
        .join(stats, on="symbol")
        .sort("market_cap", descending=True, nulls_last=True)
        .head(10)
    )
    rows = [
        [
            r["symbol"],
            r["name"],
            number(r["last"], 4 if r["last"] < 10 else 2),
            "n/d" if r["market_cap"] is None else number(r["market_cap"] / 1e9, 1),
            f"{number(r['change'], 1)} %",
            "n/d" if r["vol"] is None else f"{number(r['vol'], 2)} %",
        ]
        for r in top.iter_rows(named=True)
    ]
    headers = [
        "Paire",
        "Actif",
        "Dernier prix (USDT)",
        "Capitalisation (Md$)",
        "Variation",
        "Volatilité journalière moyenne",
    ]
    period = f"du {daily['day'].min():%d/%m/%Y} au {daily['day'].max():%d/%m/%Y}"
    return f"### 10 premières capitalisations suivies ({period})\n\n" + table(headers, rows)


def latency_section(repeats: int = 100) -> str:
    """p95 mesuré en processus, sur la base PostgreSQL chargée."""
    from fastapi.testclient import TestClient

    from api.main import create_app

    cases = {
        "`/health`": "/health",
        "`/prices`": "/prices",
        "`/ohlcv` (500 bougies)": "/ohlcv?symbol=BTCUSDT&limit=500",
        "`/ohlcv` avec indicateurs": "/ohlcv?symbol=BTCUSDT&limit=500&indicators=true",
    }
    rows = []
    with TestClient(create_app()) as client:
        for label, url in cases.items():
            durations = []
            for _ in range(repeats):
                start = time.perf_counter()
                client.get(url).raise_for_status()
                durations.append((time.perf_counter() - start) * 1000)
            p95 = sorted(durations)[int(repeats * 0.95) - 1]
            rows.append([label, f"{number(p95, 1)} ms"])
    return (
        "### Latence de l'API (cible : moins de 200 ms)\n\n"
        + table(["Route", "p95"], rows)
        + "\n\nMesure locale, requêtes successives, sans réseau ni charge concurrente."
    )


def build_report(data_dir: Path = ROOT / "data") -> str:
    sections = [
        f"Résultats générés le {datetime.now():%d/%m/%Y} par `src/report.py`.",
        volume_section(data_dir),
        quality_section(data_dir),
        market_section(data_dir),
    ]
    if os.environ.get("DATABASE_URL"):
        sections.append(latency_section())
    return "\n\n".join(sections)


def inject(readme: str, report: str) -> str:
    """Remplace uniquement le contenu entre les deux marqueurs."""
    head, rest = readme.split(START, 1)
    tail = rest.split(END, 1)[1]
    return f"{head}{START}\n{report}\n{END}{tail}"


def main() -> None:
    path = ROOT / "README.md"
    path.write_text(inject(path.read_text(encoding="utf-8"), build_report()), encoding="utf-8")
    print("README.md mis à jour")


if __name__ == "__main__":
    main()
