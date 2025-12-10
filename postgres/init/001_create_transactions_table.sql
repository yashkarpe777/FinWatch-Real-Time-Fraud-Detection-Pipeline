CREATE TABLE IF NOT EXISTS public.transactions_scored (
    transaction_id         UUID PRIMARY KEY,
    user_id                VARCHAR(64) NOT NULL,
    amount                 NUMERIC(12, 2) NOT NULL,
    event_timestamp        TIMESTAMPTZ NOT NULL,
    merchant               VARCHAR(128) NOT NULL,
    merchant_category      VARCHAR(64) NOT NULL,
    transaction_type       VARCHAR(32) NOT NULL,
    card_type              VARCHAR(32) NOT NULL,
    device_type            VARCHAR(32) NOT NULL,
    latitude               DOUBLE PRECISION,
    longitude              DOUBLE PRECISION,
    ip_address             VARCHAR(64),
    channel                VARCHAR(32),
    device_id              VARCHAR(128),
    avg_amount_last_10m    NUMERIC(12, 2),
    txn_count_last_1h      INTEGER,
    merchant_diversity_1d  INTEGER,
    distance_from_last_location DOUBLE PRECISION,
    high_amount_flag       BOOLEAN,
    unusual_time_flag      BOOLEAN,
    new_location_flag      BOOLEAN,
    too_many_attempts_flag BOOLEAN,
    model_score            DOUBLE PRECISION,
    fraud_flag             BOOLEAN,
    shap_values            JSONB,
    updated_at             TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_transactions_user_id ON public.transactions_scored (user_id);
CREATE INDEX IF NOT EXISTS idx_transactions_event_ts ON public.transactions_scored (event_timestamp);
