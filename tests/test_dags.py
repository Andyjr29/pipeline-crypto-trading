"""Exécuté dans le venv Airflow ; ignoré ailleurs."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

EXPECTED = {"backfill_klines", "coingecko_markets", "coingecko_categories"}


def test_dags_load_without_catchup(monkeypatch):
    folder = Path(__file__).resolve().parents[1] / "dags"
    monkeypatch.syspath_prepend(str(folder))  # comme Airflow, pour "import common"
    bag = DagBag(dag_folder=str(folder))
    assert not bag.import_errors
    assert EXPECTED <= set(bag.dag_ids)
    assert not any(bag.dags[d].catchup for d in EXPECTED)
