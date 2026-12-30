# Pipeline Crypto Trading — Données de marché batch et temps réel

[![CI](https://github.com/Andyjr29/pipeline-crypto-trading/actions/workflows/ci.yml/badge.svg)](https://github.com/Andyjr29/pipeline-crypto-trading/actions/workflows/ci.yml)

Ce projet collecte les données de marché de plus de 50 paires USDT (Binance) et les enrichit avec les capitalisations et catégories CoinGecko. Un batch orchestré par Airflow (historique, enrichissement) est séparé du flux temps réel (WebSocket). La chaîne repose sur httpx, websockets, Airflow, Parquet, PostgreSQL, Polars, DuckDB, FastAPI, Docker Compose et GitHub Actions.

L'objectif est de collecter et servir de façon fiable plus de 50 cryptomonnaies, avec des relances sans doublons et une API répondant en moins de 200 ms.

## Résultats

<!-- resultats:debut -->
Résultats générés le 30/12/2026 par `src/report.py`.

### Volumétrie

| Jeu de données | Lignes | Paires |
| --- | --- | --- |
| Klines 1h (Parquet) | 39 552 | 55 |
| Klines 1m (Parquet) | 3 355 | 55 |
| Agrégats journaliers | 1 703 | 55 |

### Qualité

| Intervalle | Paires | Doublons | Bougies manquantes |
| --- | --- | --- | --- |
| 1h | 55 | 0 | 0 |
| 1m | 55 | 0 | 0 |

### 10 premières capitalisations suivies (du 30/11/2026 au 30/12/2026)

| Paire | Actif | Dernier prix (USDT) | Capitalisation (Md$) | Variation | Volatilité journalière moyenne |
| --- | --- | --- | --- | --- | --- |
| BTCUSDT | Bitcoin | 48 654,95 | 979,8 | -17,9 % | 3,57 % |
| ETHUSDT | Ethereum | 1 573,42 | 192,7 | -4,6 % | 3,75 % |
| BNBUSDT | BNB | 460,00 | 60,5 | -16,6 % | 3,05 % |
| XRPUSDT | XRP | 0,7553 | 48,1 | -19,2 % | 3,33 % |
| SOLUSDT | Solana | 60,22 | 36,0 | -15,5 % | 3,74 % |
| TRXUSDT | TRON | 0,2860 | 27,2 | -3,8 % | 1,12 % |
| ZECUSDT | Zcash | 927,00 | 16,2 | 23,9 % | 6,55 % |
| HYPEUSDT | Hyperliquid | 64,61 | 15,2 | -2,6 % | 4,39 % |
| DOGEUSDT | Dogecoin | 0,0466 | 7,3 | -19,2 % | 3,88 % |
| LINKUSDT | Chainlink | 7,5230 | 5,9 | -16,5 % | 3,62 % |

### Latence de l'API (cible : moins de 200 ms)

| Route | p95 |
| --- | --- |
| `/health` | 3,9 ms |
| `/prices` | 4,4 ms |
| `/ohlcv` (500 bougies) | 12,3 ms |
| `/ohlcv` avec indicateurs | 22,2 ms |

Mesure locale, requêtes successives, sans réseau ni charge concurrente.
<!-- resultats:fin -->

### Analyse des écarts

| Objectif | État | Réserve |
|---|---|---|
| 50 paires ou plus | Atteint (55 paires) | Liste figée dans `storage/symbols.json` |
| Relances sans doublons | Atteint | UPSERT PostgreSQL et partitions Parquet réécrites |
| Résilience aux erreurs API | En place | Réponses 429 et coupures testées sur des API simulées |
| Batch et temps réel séparés | Atteint | Airflow n'a pas encore tourné en continu sur une longue durée |
| Latence sous 200 ms | Voir la mesure ci-dessus | Mesure locale uniquement |
| Exécution avec Docker | Images construites et testées en CI | La CI n'interroge ni Binance ni CoinGecko |
| Alertes d'échec | Partiel | Journalisées, sans envoi d'e-mail ou de message |

## Architecture

```
Binance REST     CoinGecko                      Binance WebSocket
      \            /                                    |
       Airflow (batch horaire et quotidien)     collector async (live)
                 \                                     /
                  ──>  Parquet (historique)  +  PostgreSQL (serving)  <──
                              |                        |
                              v                        v
                    DuckDB (agrégats journaliers)   API FastAPI
```

## Structure du dépôt

```
pipeline-crypto-trading/
├── .github/workflows/     # CI : lint, tests, images Docker
├── api/                   # FastAPI
├── dags/                  # DAGs Airflow
├── data/                  # non versionné
├── docker/                # Dockerfiles et smoke test
├── notebooks/             # un notebook Colab par étape
├── src/                   # collecte, indicateurs, agrégats, qualité, rapport
├── storage/               # schéma PostgreSQL, écriture Parquet et chargement
├── tests/
├── docker-compose.yml
├── pyproject.toml
├── LICENSE
└── README.md
```

## Utilisation

### Installation avec `uv`

```bash
git clone https://github.com/Andyjr29/pipeline-crypto-trading.git
cd pipeline-crypto-trading
uv sync
uv run python -m src.backfill --interval 1h --days 30
```

### Installation avec `pip`

```bash
git clone https://github.com/Andyjr29/pipeline-crypto-trading.git
cd pipeline-crypto-trading
python -m venv .venv
source .venv/bin/activate   # Windows : .venv\Scripts\activate
pip install httpx polars duckdb "psycopg[binary,pool]" websockets fastapi uvicorn pytest ruff
python -m src.backfill --interval 1h --days 30
```

### Docker Compose

```bash
cp .env.example .env          # POSTGRES_PASSWORD et COINGECKO_API_KEY
docker compose up -d --build  # API : localhost:8000/docs, Airflow : localhost:8080
docker compose logs airflow   # mot de passe admin
```

Les DAGs sont en pause au premier démarrage : les activer dans Airflow.

### Commandes

Dans l'environnement activé (ou avec le préfixe `uv run`). `DATABASE_URL` et `COINGECKO_API_KEY` sont lues dans l'environnement.

```bash
python -m src.coingecko markets     # capitalisations
python -m storage.postgres klines   # Parquet -> PostgreSQL
python -m src.binance_ws            # collector temps réel
python -m src.aggregations          # agrégats journaliers
uvicorn api.main:app                # documentation sur http://127.0.0.1:8000/docs
```

| Route | Contenu |
|---|---|
| `/prices` | Prix (milieu bid/ask), spread et capitalisation |
| `/ohlcv?symbol=BTCUSDT&interval=1h` | Bougies 1h ou 1m |
| `/ohlcv?symbol=BTCUSDT&indicators=true` | Ajoute rendements, VWAP et volatilité |
| `/health` | État de la base et fraîcheur des données |

### Contrôle qualité

```bash
ruff check . && pytest -q
python -m src.quality      # doublons et trous, code 1 si anomalie
```

### Notebooks

Sur Google Colab, ajouter les secrets `GITHUB_TOKEN` (avec le droit de modifier les workflows) et `COINGECKO_API_KEY`, puis exécuter les notebooks de `notebooks/` dans l'ordre.

## Méthodologie

- **Univers :** paires USDT au plus fort volume sur 24 h, hors stablecoins et actions tokenisées, connues de CoinGecko.
- **Backfill :** bougies clôturées uniquement, pagination, une tentative de réparation des trous.
- **Temps réel :** bougies 1m et meilleur bid/ask ; reconnexion et rattrapage REST limité à 24 h.
- **CoinGecko :** capitalisations chaque heure et catégories chaque semaine, environ 2 000 crédits par mois estimés sur les 10 000 du plan Demo.
- **Indicateurs :** VWAP et volatilité sur 24 bougies par défaut ; la volatilité n'est pas annualisée.

## Limites

- Airflow tourne en mode `standalone`, réservé au développement.
- L'API n'a pas d'authentification ; les ports ne sont exposés qu'en local.
- Aucune purge des bougies 1m dans PostgreSQL.
- La correspondance avec CoinGecko se fait par ticker : la plus grosse capitalisation est retenue.
- Les actions tokenisées sont repérées par leur nom CoinGecko, ce qui peut demander une relecture de la liste.
- Sur Colab, les données et la base disparaissent avec la session.

## Auteur

**Anderson SIMO**
- GitHub : [@Andyjr29](https://github.com/Andyjr29)
- LinkedIn : [Anderson SIMO](https://www.linkedin.com/in/anderson-simo-987b7a227/)

## Licence

MIT pour le code.

Les données restent soumises aux conditions d'utilisation de leur fournisseur : Binance et [CoinGecko](https://www.coingecko.com).
