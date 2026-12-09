SET search_path TO public;
BEGIN;

-- ---------- provenance ----------
CREATE TABLE ingest_run (
    run_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source        TEXT        NOT NULL DEFAULT 'SSI',
    endpoint      TEXT        NOT NULL,
    params        JSONB       NOT NULL DEFAULT '{}'::jsonb,
    started_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at   TIMESTAMPTZ,
    status        TEXT        NOT NULL DEFAULT 'running'
                  CHECK (status IN ('running','succeeded','partial','failed')),
    rows_received INTEGER CHECK (rows_received >= 0),
    rows_written  INTEGER CHECK (rows_written  >= 0),
    error         TEXT
);
CREATE INDEX ix_ingest_run_endpoint ON ingest_run (endpoint, started_at DESC);

-- ---------- reference: industries ----------
CREATE TABLE icb_industry (
    icb_code   TEXT PRIMARY KEY,
    icb_name   TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------- data-securitiesByBoard (current state) ----------
CREATE TABLE instrument (
    symbol              TEXT PRIMARY KEY CHECK (symbol ~ '^[A-Z0-9]{1,20}$'),
    name_vi             TEXT,
    name_en             TEXT,
    board               TEXT CHECK (board IN ('HOSE','HNX','UPCOM','DERIVATIVES')),
    lot_size            INTEGER CHECK (lot_size > 0),
    first_trading_date  DATE,
    last_trading_date   DATE,
    maturity_date       DATE,
    cw_underlying_symbol TEXT,
    cw_exercise_price   NUMERIC(18,4),
    cw_execution_ratio  NUMERIC(24,10),
    listed_share        BIGINT CHECK (listed_share >= 0),
    icb_code            TEXT REFERENCES icb_industry (icb_code),
    i_index             TEXT,            -- semantics unverified: kept as text
    i_nav               NUMERIC(18,4),
    open_interest       BIGINT,
    settlement_price    NUMERIC(18,4),
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    fetched_at          TIMESTAMPTZ NOT NULL,
    ingest_run_id       BIGINT REFERENCES ingest_run (run_id),
    CHECK (first_trading_date IS NULL OR last_trading_date IS NULL
           OR first_trading_date <= last_trading_date)
);
CREATE INDEX ix_instrument_board ON instrument (board);
CREATE INDEX ix_instrument_cw_underlying ON instrument (cw_underlying_symbol)
    WHERE cw_underlying_symbol IS NOT NULL;

-- history of slowly-changing fields (point-in-time universe for backtests)
CREATE TABLE instrument_snapshot (
    symbol        TEXT NOT NULL REFERENCES instrument (symbol),
    snapshot_date DATE NOT NULL,
    board         TEXT,
    lot_size      INTEGER,
    listed_share  BIGINT,
    icb_code      TEXT,
    fetched_at    TIMESTAMPTZ NOT NULL,
    ingest_run_id BIGINT REFERENCES ingest_run (run_id),
    PRIMARY KEY (symbol, snapshot_date)
);

-- ---------- data-securitiesSummary ----------
CREATE TABLE security_daily_summary (
    symbol                  TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,20}$'),
    trading_date            DATE NOT NULL,
    price_change            NUMERIC(18,4),
    price_change_pct        NUMERIC(12,6),
    open                    NUMERIC(18,4),
    high                    NUMERIC(18,4),
    low                     NUMERIC(18,4),
    close                   NUMERIC(18,4),
    average                 NUMERIC(18,4),
    total_match             BIGINT CHECK (total_match >= 0),
    total_match_value       NUMERIC(24,4) CHECK (total_match_value >= 0),
    total_buy               BIGINT,
    total_trade_buy         BIGINT,
    total_sell              BIGINT,
    total_trade_sell        BIGINT,
    total_foreign_buy       BIGINT,
    total_foreign_buy_value NUMERIC(24,4),
    total_foreign_sell      BIGINT,
    total_foreign_sell_value NUMERIC(24,4),
    remain_foreign_room     BIGINT,
    total_foreign_room      BIGINT,
    total_deal              BIGINT,
    total_deal_value        NUMERIC(24,4),
    open_interest           BIGINT,
    settlement_price        NUMERIC(18,4),
    fetched_at              TIMESTAMPTZ NOT NULL,
    ingest_run_id           BIGINT REFERENCES ingest_run (run_id),
    PRIMARY KEY (symbol, trading_date),
    CHECK (high IS NULL OR low IS NULL OR high >= low)
);
CREATE INDEX ix_sds_date ON security_daily_summary (trading_date);

-- ---------- data-indexList ----------
CREATE TABLE market_index (
    index_code    TEXT PRIMARY KEY CHECK (index_code ~ '^[A-Z0-9]{1,20}$'),
    index_name    TEXT,
    board         TEXT CHECK (board IN ('HOSE','HNX','UPCOM','DERIVATIVES')),
    fetched_at    TIMESTAMPTZ NOT NULL,
    ingest_run_id BIGINT REFERENCES ingest_run (run_id)
);

-- ---------- data-indexSummary (index OR board; key injected from request) ----------
CREATE TABLE market_summary_daily (
    subject_type  TEXT NOT NULL CHECK (subject_type IN ('INDEX','BOARD')),
    subject_code  TEXT NOT NULL,            -- index code or board name
    trading_date  DATE NOT NULL,
    total_trade        BIGINT,
    total_trade_value  NUMERIC(24,4),
    total_match        BIGINT,
    total_match_value  NUMERIC(24,4),
    total_deal         BIGINT,
    total_deal_value   NUMERIC(24,4),
    index_change       NUMERIC(18,4),
    index_change_pct   NUMERIC(12,6),
    index_value        NUMERIC(18,4),
    total_advance_stock   INTEGER CHECK (total_advance_stock   >= 0),
    total_ceiling_stock   INTEGER CHECK (total_ceiling_stock   >= 0),
    total_decline_stock   INTEGER CHECK (total_decline_stock   >= 0),
    total_floor_stock     INTEGER CHECK (total_floor_stock     >= 0),
    total_no_change_stock INTEGER CHECK (total_no_change_stock >= 0),
    total_prop_buy        BIGINT,
    total_prop_buy_value  NUMERIC(24,4),
    total_prop_sell       BIGINT,
    total_prop_sell_value NUMERIC(24,4),
    total_buy_foreign        BIGINT,
    total_buy_foreign_value  NUMERIC(24,4),
    total_sell_foreign       BIGINT,
    total_sell_foreign_value NUMERIC(24,4),
    net_purchases_foreign_volume BIGINT,        -- signed
    net_purchases_foreign_value  NUMERIC(24,4), -- signed
    fetched_at    TIMESTAMPTZ NOT NULL,
    ingest_run_id BIGINT REFERENCES ingest_run (run_id),
    PRIMARY KEY (subject_type, subject_code, trading_date)
);

-- ---------- data-ohlc (partitioned) ----------
CREATE TABLE ohlc_bar (
    symbol        TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,20}$'),
    timeframe     TEXT NOT NULL CHECK (timeframe IN ('1d','1h','15m','5m','3m','1m')),
    bar_time      TIMESTAMPTZ NOT NULL,   -- bar start; 1d = 00:00 Asia/Ho_Chi_Minh
    open          NUMERIC(18,4),
    high          NUMERIC(18,4),
    low           NUMERIC(18,4),
    close         NUMERIC(18,4),
    volume        BIGINT CHECK (volume >= 0),
    value         NUMERIC(24,4) CHECK (value >= 0),
    fetched_at    TIMESTAMPTZ NOT NULL,
    ingest_run_id BIGINT,                 -- no FK on partitioned hot table
    PRIMARY KEY (symbol, timeframe, bar_time),
    CHECK (high IS NULL OR low IS NULL OR high >= low)
) PARTITION BY RANGE (bar_time);

CREATE TABLE ohlc_bar_default PARTITION OF ohlc_bar DEFAULT;
CREATE TABLE ohlc_bar_2026 PARTITION OF ohlc_bar
    FOR VALUES FROM ('2026-01-01 00:00+07') TO ('2027-01-01 00:00+07');
CREATE TABLE ohlc_bar_2027 PARTITION OF ohlc_bar
    FOR VALUES FROM ('2027-01-01 00:00+07') TO ('2028-01-01 00:00+07');

-- ---------- data-marketFile / masterData ----------
CREATE TABLE price_limit_daily (
    symbol        TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,20}$'),
    trading_date  DATE NOT NULL,
    exchange      TEXT,
    ceiling       NUMERIC(18,4),
    floor         NUMERIC(18,4),
    ref_price     NUMERIC(18,4),
    fetched_at    TIMESTAMPTZ NOT NULL,
    ingest_run_id BIGINT REFERENCES ingest_run (run_id),
    PRIMARY KEY (symbol, trading_date),
    CHECK (floor IS NULL OR ceiling IS NULL OR floor <= ceiling),
    CHECK (ref_price IS NULL OR floor IS NULL OR ceiling IS NULL
           OR (ref_price BETWEEN floor AND ceiling))
);

-- ---------- data-corporateActions ----------
CREATE TABLE corporate_action (
    action_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol        TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]{1,20}$'),
    event_title   TEXT NOT NULL,
    exright_date  DATE,
    record_date   DATE,
    issue_date    DATE,
    exchange      TEXT,
    ratio         NUMERIC(24,10),         -- meaning depends on event type (not in payload)
    dedup_key     TEXT GENERATED ALWAYS AS (
                      symbol || '|' ||
                      coalesce((exright_date - DATE '2000-01-01')::text, '') || '|' ||
                      coalesce((record_date  - DATE '2000-01-01')::text, '') || '|' ||
                      md5(event_title)
                  ) STORED,
    fetched_at    TIMESTAMPTZ NOT NULL,
    ingest_run_id BIGINT REFERENCES ingest_run (run_id),
    CONSTRAINT uq_corporate_action UNIQUE (dedup_key)
);
CREATE INDEX ix_ca_symbol_exright ON corporate_action (symbol, exright_date);
CREATE INDEX ix_ca_exright ON corporate_action (exright_date);

COMMIT;
ROLLBACK;