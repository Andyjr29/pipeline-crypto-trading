-- Données récentes pour le serving. L'historique complet reste en Parquet.
CREATE TABLE IF NOT EXISTS klines (
    symbol       TEXT             NOT NULL,
    "interval"   TEXT             NOT NULL,
    "timestamp"  TIMESTAMPTZ      NOT NULL,
    open         DOUBLE PRECISION NOT NULL,
    high         DOUBLE PRECISION NOT NULL,
    low          DOUBLE PRECISION NOT NULL,
    close        DOUBLE PRECISION NOT NULL,
    volume       DOUBLE PRECISION NOT NULL,
    quote_volume DOUBLE PRECISION NOT NULL,
    trades       BIGINT           NOT NULL,
    -- "interval" dans la clé : des bougies 1m et 1h ne doivent pas s'écraser.
    PRIMARY KEY (symbol, "interval", "timestamp")
);

CREATE TABLE IF NOT EXISTS coin_markets (
    symbol             TEXT PRIMARY KEY,
    coin_id            TEXT        NOT NULL,
    name               TEXT        NOT NULL,
    current_price      DOUBLE PRECISION,
    market_cap         DOUBLE PRECISION,
    total_volume       DOUBLE PRECISION,
    circulating_supply DOUBLE PRECISION,
    fetched_at         TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS coin_categories (
    symbol     TEXT PRIMARY KEY,
    coin_id    TEXT   NOT NULL,
    categories TEXT[] NOT NULL
);
