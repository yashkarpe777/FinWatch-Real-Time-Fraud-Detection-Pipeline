"""Utilities for idempotent upserts from Spark into PostgreSQL."""

from __future__ import annotations

from typing import Iterable

import psycopg2

UPSERT_SQL = """
INSERT INTO public.transactions_scored (
    transaction_id,
    user_id,
    amount,
    event_timestamp,
    merchant,
    merchant_category,
    transaction_type,
    card_type,
    device_type,
    latitude,
    longitude,
    ip_address,
    channel,
    device_id,
    avg_amount_last_10m,
    txn_count_last_1h,
    merchant_diversity_1d,
    distance_from_last_location,
    high_amount_flag,
    unusual_time_flag,
    new_location_flag,
    too_many_attempts_flag,
    model_score,
    fraud_flag,
    shap_values,
    updated_at
) VALUES (
    %(transaction_id)s,
    %(user_id)s,
    %(amount)s,
    %(event_timestamp)s,
    %(merchant)s,
    %(merchant_category)s,
    %(transaction_type)s,
    %(card_type)s,
    %(device_type)s,
    %(latitude)s,
    %(longitude)s,
    %(ip_address)s,
    %(channel)s,
    %(device_id)s,
    %(avg_amount_last_10m)s,
    %(txn_count_last_1h)s,
    %(merchant_diversity_1d)s,
    %(distance_from_last_location)s,
    %(high_amount_flag)s,
    %(unusual_time_flag)s,
    %(new_location_flag)s,
    %(too_many_attempts_flag)s,
    %(model_score)s,
    %(fraud_flag)s,
    %(shap_values)s,
    NOW()
)
ON CONFLICT (transaction_id) DO UPDATE SET
    amount = EXCLUDED.amount,
    event_timestamp = EXCLUDED.event_timestamp,
    merchant = EXCLUDED.merchant,
    merchant_category = EXCLUDED.merchant_category,
    transaction_type = EXCLUDED.transaction_type,
    card_type = EXCLUDED.card_type,
    device_type = EXCLUDED.device_type,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    ip_address = EXCLUDED.ip_address,
    channel = EXCLUDED.channel,
    device_id = EXCLUDED.device_id,
    avg_amount_last_10m = EXCLUDED.avg_amount_last_10m,
    txn_count_last_1h = EXCLUDED.txn_count_last_1h,
    merchant_diversity_1d = EXCLUDED.merchant_diversity_1d,
    distance_from_last_location = EXCLUDED.distance_from_last_location,
    high_amount_flag = EXCLUDED.high_amount_flag,
    unusual_time_flag = EXCLUDED.unusual_time_flag,
    new_location_flag = EXCLUDED.new_location_flag,
    too_many_attempts_flag = EXCLUDED.too_many_attempts_flag,
    model_score = EXCLUDED.model_score,
    fraud_flag = EXCLUDED.fraud_flag,
    shap_values = EXCLUDED.shap_values,
    updated_at = NOW();
"""


def upsert_rows(rows: Iterable[dict], dsn: str) -> None:
    """Perform batched UPSERTs into Postgres using psycopg2."""

    conn = psycopg2.connect(dsn)
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, list(rows))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
