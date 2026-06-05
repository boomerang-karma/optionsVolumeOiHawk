-- ============================================================================
-- optionsVolumeOiHawk — Postgres schema
-- Daily options volume / open-interest tracker (Neon serverless Postgres)
--
-- Apply with:   psql "$DATABASE_URL" -f schema.sql
-- Idempotent: safe to run repeatedly.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Core table: one row per option contract per trading day (EOD snapshot).
-- option_symbol is the OCC symbol (e.g. NVDA260116C00200000) and uniquely
-- encodes underlying + expiration + strike + side, so (option_symbol,
-- snapshot_date) is the natural key for an upsert.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS option_snapshot (
    id               BIGSERIAL PRIMARY KEY,
    snapshot_date    DATE        NOT NULL,           -- trading day this row represents
    option_symbol    TEXT        NOT NULL,           -- OCC option symbol
    underlying       TEXT        NOT NULL,           -- e.g. NVDA
    expiration       DATE        NOT NULL,
    strike           NUMERIC(12,4) NOT NULL,
    side             TEXT        NOT NULL CHECK (side IN ('call','put')),
    dte              INTEGER,                         -- days to expiration at snapshot
    -- the two signals that matter --------------------------------------------
    volume           BIGINT,                          -- daily flow (resets each day)
    open_interest    BIGINT,                          -- standing inventory of open contracts
    -- pricing ----------------------------------------------------------------
    bid              NUMERIC(12,4),
    bid_size         BIGINT,
    ask              NUMERIC(12,4),
    ask_size         BIGINT,
    mid              NUMERIC(12,4),
    last             NUMERIC(12,4),
    underlying_price NUMERIC(14,4),
    -- greeks / vol -----------------------------------------------------------
    iv               NUMERIC(10,6),
    delta            NUMERIC(10,6),
    gamma            NUMERIC(10,6),
    theta            NUMERIC(10,6),
    vega             NUMERIC(10,6),
    rho              NUMERIC(10,6),
    -- context ----------------------------------------------------------------
    in_the_money     BOOLEAN,
    intrinsic_value  NUMERIC(12,4),
    extrinsic_value  NUMERIC(12,4),
    updated_at       TIMESTAMPTZ,                      -- API "updated" (source quote time)
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_option_snapshot UNIQUE (option_symbol, snapshot_date)
);

-- Query helpers ---------------------------------------------------------------
CREATE INDEX IF NOT EXISTS ix_snap_underlying_date
    ON option_snapshot (underlying, snapshot_date);

CREATE INDEX IF NOT EXISTS ix_snap_contract
    ON option_snapshot (underlying, expiration, strike, side);

CREATE INDEX IF NOT EXISTS ix_snap_date
    ON option_snapshot (snapshot_date);

CREATE INDEX IF NOT EXISTS ix_snap_symbol_date
    ON option_snapshot (option_symbol, snapshot_date);

-- ----------------------------------------------------------------------------
-- Run log: one row per ingestion run, so the daily job is observable.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ingestion_log (
    id             BIGSERIAL PRIMARY KEY,
    run_started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    run_ended_at   TIMESTAMPTZ,
    snapshot_date  DATE,
    symbols        TEXT[],                  -- watchlist used this run
    rows_upserted  INTEGER,
    requests_made  INTEGER,
    credits_used   INTEGER,                 -- best-effort, from rate-limit headers
    status         TEXT,                    -- 'ok' | 'partial' | 'error'
    message        TEXT
);

-- ============================================================================
-- Convenience views (the dashboard reads these).
-- ============================================================================

-- Day-over-day change in OI and volume per contract. ΔOI > 0 with high volume
-- is the fresh-accumulation tell; high volume with flat/negative ΔOI is churn.
CREATE OR REPLACE VIEW v_contract_daily_change AS
SELECT
    s.snapshot_date,
    s.underlying,
    s.expiration,
    s.strike,
    s.side,
    s.option_symbol,
    s.volume,
    s.open_interest,
    s.open_interest
      - LAG(s.open_interest) OVER (PARTITION BY s.option_symbol ORDER BY s.snapshot_date)
        AS oi_change,
    s.underlying_price,
    s.iv,
    s.delta
FROM option_snapshot s;

-- Put/call ratio per underlying per day (by volume and by open interest).
CREATE OR REPLACE VIEW v_put_call_ratio AS
SELECT
    snapshot_date,
    underlying,
    SUM(volume) FILTER (WHERE side = 'put')           AS put_volume,
    SUM(volume) FILTER (WHERE side = 'call')          AS call_volume,
    SUM(open_interest) FILTER (WHERE side = 'put')    AS put_oi,
    SUM(open_interest) FILTER (WHERE side = 'call')   AS call_oi,
    ROUND(
        SUM(volume) FILTER (WHERE side = 'put')::numeric
        / NULLIF(SUM(volume) FILTER (WHERE side = 'call'), 0), 3
    ) AS pc_ratio_volume,
    ROUND(
        SUM(open_interest) FILTER (WHERE side = 'put')::numeric
        / NULLIF(SUM(open_interest) FILTER (WHERE side = 'call'), 0), 3
    ) AS pc_ratio_oi
FROM option_snapshot
GROUP BY snapshot_date, underlying;

-- "Money on strike": notional dollars resting on each strike/side for the
-- latest snapshot. notional = open_interest * mid_price * 100 (contract multiplier).
CREATE OR REPLACE VIEW v_money_on_strike AS
SELECT
    snapshot_date,
    underlying,
    expiration,
    strike,
    side,
    open_interest,
    volume,
    underlying_price,
    COALESCE(mid, last) AS price,
    ROUND(open_interest * COALESCE(mid, last) * 100)    AS oi_notional,
    ROUND(volume        * COALESCE(mid, last) * 100)    AS volume_notional
FROM option_snapshot;

-- Latest snapshot date available per underlying (handy for "as of" labels).
CREATE OR REPLACE VIEW v_latest_snapshot AS
SELECT underlying, MAX(snapshot_date) AS latest_date
FROM option_snapshot
GROUP BY underlying;
