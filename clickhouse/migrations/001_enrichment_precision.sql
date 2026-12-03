-- Apply to volumes initialized with the original serving schema before replaying.
SET mutations_sync = 1;

ALTER TABLE oracle.wallet_ranking
    MODIFY COLUMN earliest_inbound_utc Nullable(DateTime64(6, 'UTC'));

ALTER TABLE oracle.qualifying_fills
    MODIFY COLUMN trade_utc DateTime64(6, 'UTC'),
    MODIFY COLUMN close_utc DateTime64(6, 'UTC'),
    MODIFY COLUMN cutoff_utc DateTime64(6, 'UTC'),
    MODIFY COLUMN earliest_inbound_utc Nullable(DateTime64(6, 'UTC')),
    MODIFY COLUMN seconds_since_inbound Nullable(Float64);

ALTER TABLE oracle.crowd_observations
    MODIFY COLUMN close_utc DateTime64(6, 'UTC'),
    MODIFY COLUMN cutoff_utc DateTime64(6, 'UTC'),
    MODIFY COLUMN observation_utc DateTime64(6, 'UTC');
