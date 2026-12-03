-- ClickHouse initialization script for Fatih's serving tables.
-- It creates the project database and six result tables. The tables are run-scoped,
-- so Grafana and replay checks must always filter by the same run_id.
-- ReplacingMergeTree makes a repeated replay replace the logical row for each table key.
CREATE DATABASE IF NOT EXISTS oracle;

CREATE TABLE IF NOT EXISTS oracle.wallet_ranking
(
    -- Snapshot identifier shared by all producers, Spark output and Grafana queries.
    run_id String,
    -- Normalized 20-byte Polygon/Polymarket account address in lowercase 0x form.
    wallet String,
    -- Number of distinct markets in which this wallet made a qualifying winner BUY.
    qualifying_markets UInt32,
    -- Number of individual qualifying BUY fills, including repeated fills in one market.
    qualifying_fills UInt32,
    -- Sum of price multiplied by size for all qualifying fills; fixed precision avoids float drift.
    qualifying_spend Decimal(38,25),
    -- Number of distinct markets in which the wallet had any clean fill.
    markets_traded UInt32,
    -- True when qualifying_markets reaches the run's repeated-markets threshold.
    is_repeated Bool,
    -- Polygon chain ID 137; null when no enrichment is available.
    chain_id Nullable(UInt32),
    -- Earliest verified positive inbound collateral transfer, in UTC; may be unknown.
    earliest_inbound_utc Nullable(DateTime64(6, 'UTC')),
    -- Contract address of the verified collateral token.
    collateral_contract Nullable(String),
    -- Stable Etherscan transaction/block evidence reference.
    evidence_ref Nullable(String),
    -- ok, empty, incomplete or error. Null means enrichment was not supplied.
    lookup_status Nullable(String)
)
ENGINE = ReplacingMergeTree
-- One logical ranking row exists per run and normalized wallet.
ORDER BY (run_id, wallet);

CREATE TABLE IF NOT EXISTS oracle.qualifying_fills
(
    run_id String,
    -- Stable replay ID for the source fill; the drill-down key is run_id plus record_id.
    record_id String,
    wallet String,
    condition_id String,
    question String,
    -- CLOB token ID of the purchased outcome.
    token_id String,
    -- BUY; the ranking only includes winner purchases, not sales or losing outcomes.
    side String,
    -- Fill price in the 0-to-1 unit interval.
    price Decimal(38,25),
    -- Number of shares in this fill.
    size Decimal(38,25),
    -- Price times size for this fill.
    spend Decimal(38,25),
    trade_utc DateTime64(6, 'UTC'),
    close_utc DateTime64(6, 'UTC'),
    -- actual close minus the configured 24-hour buying cutoff.
    cutoff_utc DateTime64(6, 'UTC'),
    transaction_hash Nullable(String),
    chain_id Nullable(UInt32),
    earliest_inbound_utc Nullable(DateTime64(6, 'UTC')),
    collateral_contract Nullable(String),
    evidence_ref Nullable(String),
    lookup_status Nullable(String),
    -- Spark exports elapsed seconds as a double, including subsecond values.
    seconds_since_inbound Nullable(Float64)
)
ENGINE = ReplacingMergeTree
ORDER BY (run_id, record_id);

CREATE TABLE IF NOT EXISTS oracle.crowd_observations
(
    run_id String,
    condition_id String,
    question String,
    yes_token_id String,
    winner_token_id String,
    close_utc DateTime64(6, 'UTC'),
    -- 24-hour cutoff before close, at or before which calibration observations are accepted.
    cutoff_utc DateTime64(6, 'UTC'),
    -- Timestamp of the selected latest valid Yes quote.
    observation_utc DateTime64(6, 'UTC'),
    record_id String,
    -- trade or prices_history, depending on the run manifest.
    price_source String,
    yes_price Decimal(38,25),
    actual_yes Bool,
    -- Null represents a 0.50 tie; otherwise whether the majority prediction was correct.
    majority_correct Nullable(Bool),
    -- Five 20-point bins, numbered 0 through 4. 1.0 belongs to bin 4.
    price_bin UInt8
)
ENGINE = ReplacingMergeTree
ORDER BY (run_id, condition_id);

CREATE TABLE IF NOT EXISTS oracle.calibration_bins
(
    run_id String,
    price_bin UInt8,
    -- Number of observed markets in this bin.
    market_count UInt32,
    -- Average selected Yes price; null when the bin is empty.
    mean_yes_price Nullable(Decimal(38,25)),
    -- Fraction of those markets whose actual outcome was Yes; null when empty.
    actual_yes_rate Nullable(Decimal(38,25)),
    -- Inclusive lower bound of the 20-point bin.
    bin_lower Decimal(38,25),
    -- Exclusive upper bound except that 1.0 is included by the price_bin calculation.
    bin_upper Decimal(38,25)
)
ENGINE = ReplacingMergeTree
ORDER BY (run_id, price_bin);

CREATE TABLE IF NOT EXISTS oracle.crowd_summary
(
    run_id String,
    -- Markets eligible for crowd calibration.
    eligible_markets UInt32,
    -- Markets with a valid timely quote.
    observed_markets UInt32,
    -- Eligible markets whose quote was missing or stale.
    missing_or_stale_markets UInt32,
    -- Markets at exactly 0.50, excluded from majority accuracy.
    majority_ties UInt32,
    -- Observed markets excluding ties.
    majority_predictions UInt32,
    majority_correct_markets UInt32,
    -- majority_correct_markets divided by majority_predictions; null if there are no predictions.
    majority_accuracy Nullable(Decimal(38,25))
)
ENGINE = ReplacingMergeTree
ORDER BY run_id;

CREATE TABLE IF NOT EXISTS oracle.trade_activity
(
    run_id String,
    -- Inclusive hourly window start in UTC, with no fractional seconds.
    window_start_utc DateTime64(3, 'UTC'),
    -- Exclusive window end in UTC.
    window_end_utc DateTime64(3, 'UTC'),
    fill_count UInt32,
    -- Sum of clean fill price multiplied by fill size.
    traded_value Decimal(38,25)
)
ENGINE = ReplacingMergeTree
-- The fixture uses fixed one-hour, non-overlapping UTC windows.
ORDER BY (run_id, window_start_utc);
