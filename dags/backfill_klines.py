"""Backfill quotidien des klines puis chargement PostgreSQL (idempotent)."""

import asyncio

import pendulum
from airflow.sdk import dag, task
from common import DEFAULT_ARGS


@dag(
    schedule="20 0 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,  # l'historique se rejoue avec le paramètre days
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"days": 3, "interval": "1h"},
)
def backfill_klines():
    @task
    def load(params: dict) -> None:
        from src.backfill import run_backfill

        failed = asyncio.run(run_backfill(params["interval"], int(params["days"])))
        if failed:
            raise RuntimeError(f"Symboles en échec : {failed}")

    @task
    def to_postgres(params: dict) -> None:
        from storage.postgres import load as load_table

        load_table("klines", params["interval"], int(params["days"]))

    @task
    def aggregate() -> None:
        from src.aggregations import build_daily

        build_daily()

    load() >> [to_postgres(), aggregate()]


backfill_klines()
