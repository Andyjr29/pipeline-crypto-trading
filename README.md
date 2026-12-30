# Pipeline Crypto Trading

Collecte de 50+ paires USDT Binance : backfill REST vers Parquet (idempotent), batch Airflow
CoinGecko, PostgreSQL (UPSERT), collector WebSocket,
API FastAPI, Docker Compose testé par GitHub Actions.

Développé sur Google Colab. `data/` n'est pas versionné.

```bash
python -m src.backfill --interval 1h --days 30
python -m src.coingecko universe   # recalcule storage/symbols.json
python -m src.coingecko markets
python -m storage.postgres all      # Parquet -> PostgreSQL (DATABASE_URL)
python -m src.binance_ws           # collector live (--duration pour borner)
uvicorn api.main:app               # /prices, /ohlcv, /health (doc sur /docs)
pytest
```

La clé CoinGecko est lue dans la variable d'environnement `COINGECKO_API_KEY`.
Données de capitalisation et catégories : [CoinGecko](https://www.coingecko.com).

## Docker

```bash
cp .env.example .env               # renseigner POSTGRES_PASSWORD et COINGECKO_API_KEY
docker compose up -d --build       # API : http://localhost:8000/docs, Airflow : http://localhost:8080
docker compose logs airflow        # mot de passe admin Airflow
```

Les DAGs sont en pause au premier démarrage : activez-les dans Airflow.
