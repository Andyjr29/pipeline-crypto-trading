#!/usr/bin/env bash
# Vérifie la pile démarrée, sans dépendre de Binance ni de CoinGecko.
set -euo pipefail

docker compose exec -T postgres psql -U pipeline -d crypto -v ON_ERROR_STOP=1 -c \
  "INSERT INTO klines VALUES ('BTCUSDT','1h',date_trunc('hour',now()) - interval '1 hour',1,2,0.5,1.5,10,15,3)"

curl -fsS http://127.0.0.1:8000/health | grep -q '"database":"up"'
curl -fsS 'http://127.0.0.1:8000/ohlcv?symbol=BTCUSDT&indicators=true' | grep -q '"close":1.5'
curl -fsS http://127.0.0.1:8000/prices > /dev/null

# Les trois DAGs s'importent dans l'image Airflow.
docker compose exec -T airflow python -c "
import sys
sys.path.insert(0, '/opt/airflow/project/dags')
from airflow.dag_processing.dagbag import DagBag
bag = DagBag('/opt/airflow/project/dags')
assert not bag.import_errors, bag.import_errors
assert {'backfill_klines', 'coingecko_markets', 'coingecko_categories'} <= set(bag.dag_ids)
"

# Le volume partagé est accessible en écriture des deux côtés.
docker compose run --rm -T --no-deps collector sh -c 'touch data/.probe'
docker compose exec -T airflow sh -c 'touch /opt/airflow/project/data/.probe'
echo "Smoke test OK"
