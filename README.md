# Pipeline Crypto Trading

Collecte de 50+ paires USDT Binance : backfill REST vers Parquet (idempotent), batch Airflow
CoinGecko, PostgreSQL (UPSERT). À venir : collector WebSocket, API FastAPI.

Développé sur Google Colab. `data/` n'est pas versionné.

```bash
python -m src.backfill --interval 1h --days 30
python -m src.coingecko universe   # recalcule storage/symbols.json
python -m src.coingecko markets
python -m storage.postgres all      # Parquet -> PostgreSQL (DATABASE_URL)
pytest
```

La clé CoinGecko est lue dans la variable d'environnement `COINGECKO_API_KEY`.
Données de capitalisation et catégories : [CoinGecko](https://www.coingecko.com).
