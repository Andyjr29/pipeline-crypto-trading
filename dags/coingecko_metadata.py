"""CoinGecko : caps horaires (~1 500 crédits/mois), catégories le lundi (~250)."""

import asyncio

import pendulum
from airflow.sdk import dag, task
from common import DEFAULT_ARGS

START = pendulum.datetime(2026, 12, 1, tz="UTC")


@dag(
    schedule="5 * * * *",
    start_date=START,
    catchup=False,  # l'endpoint ne donne que l'instant présent
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
)
def coingecko_markets():
    @task
    def snapshot() -> None:
        from src.coingecko import run_markets

        asyncio.run(run_markets())

    @task
    def to_postgres() -> None:
        from storage.postgres import load

        load("markets")

    snapshot() >> to_postgres()


@dag(
    schedule="40 1 * * 1",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
)
def coingecko_categories():
    @task
    def snapshot() -> None:
        from src.coingecko import run_categories

        asyncio.run(run_categories())

    @task
    def to_postgres() -> None:
        from storage.postgres import load

        load("categories")

    snapshot() >> to_postgres()


coingecko_markets()
coingecko_categories()
