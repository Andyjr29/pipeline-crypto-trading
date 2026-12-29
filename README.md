# Pipeline Crypto Trading

Collecte de 50+ paires USDT Binance : backfill REST vers Parquet (idempotent), puis batch
Airflow, collector WebSocket, PostgreSQL et API FastAPI (à venir).

Développé sur Google Colab. Les notebooks et `data/` ne sont pas versionnés.

```bash
python -m src.backfill --interval 1h --days 30 --top 55
pytest
```
