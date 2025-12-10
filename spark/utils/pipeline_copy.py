"""Reusable feature engineering and preprocessing utilities for FinWatch."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import timedelta
from math import atan2, cos, radians, sin, sqrt
from pathlib import Path
from typing import Optional, Tuple

import numpy as np
import pandas as pd
from sklearn.preprocessing import OneHotEncoder, StandardScaler

REQUIRED_COLUMNS = {
    "transaction_id",
    "user_id",
    "amount",
    "timestamp",
    "merchant",
    "merchant_category",
    "transaction_type",
    "card_type",
    "device_type",
    "latitude",
    "longitude",
    "channel",
    "device_id",
    "is_fraud",
}

NUMERIC_FEATURES = [
    "amount",
    "hour_of_day",
    "day_of_week",
    "avg_amount_last_10m",
    "txn_count_last_1h",
    "merchant_diversity_1d",
    "distance_from_last_location",
    "high_amount_flag",
    "unusual_time_flag",
    "new_location_flag",
    "too_many_attempts_flag",
]

CATEGORICAL_FEATURES = [
    "merchant_category",
    "transaction_type",
    "device_type",
    "channel",
    "card_type",
    "merchant",
    "device_id",
]


@dataclass
class PreprocessArtifacts:
    numeric_scaler: StandardScaler
    categorical_encoder: OneHotEncoder
    numeric_features: list[str]
    categorical_features: list[str]
    feature_names: list[str]


def load_dataset(path: str | Path) -> pd.DataFrame:
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(f"Dataset not found at {file_path}")

    df = pd.read_csv(file_path)
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Dataset missing required columns: {missing}")

    df = df.copy()
    df["event_timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df.dropna(subset=["event_timestamp"], inplace=True)
    df.sort_values("event_timestamp", inplace=True)
    df.reset_index(drop=True, inplace=True)
    return df


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    engineered = df.copy()
    engineered["hour_of_day"] = engineered["event_timestamp"].dt.hour
    engineered["day_of_week"] = engineered["event_timestamp"].dt.dayofweek

    engineered["avg_amount_last_10m"] = 0.0
    engineered["txn_count_last_1h"] = 0
    engineered["merchant_diversity_1d"] = 0
    engineered["distance_from_last_location"] = 0.0

    ten_min = timedelta(minutes=10)
    one_hour = timedelta(hours=1)
    one_day = timedelta(days=1)

    for user_id, group in engineered.groupby("user_id", sort=False):
        rolling_amounts: deque[tuple[pd.Timestamp, float]] = deque()
        rolling_count: deque[pd.Timestamp] = deque()
        rolling_merchants: deque[tuple[pd.Timestamp, str]] = deque()
        last_location: Optional[tuple[float, float]] = None

        for idx in group.index:
            row = group.loc[idx]
            current_ts = pd.to_datetime(row["event_timestamp"])
            amount = float(row["amount"])
            lat = float(row["latitude"]) if pd.notna(row["latitude"]) else 0.0
            lon = float(row["longitude"]) if pd.notna(row["longitude"]) else 0.0
            merchant = str(row["merchant"])

            while rolling_amounts and (current_ts - rolling_amounts[0][0]) > ten_min:
                rolling_amounts.popleft()
            while rolling_count and (current_ts - rolling_count[0]) > one_hour:
                rolling_count.popleft()
            while rolling_merchants and (current_ts - rolling_merchants[0][0]) > one_day:
                rolling_merchants.popleft()

            if rolling_amounts:
                engineered.at[idx, "avg_amount_last_10m"] = float(
                    np.mean([amt for _, amt in rolling_amounts])
                )
            if rolling_count:
                engineered.at[idx, "txn_count_last_1h"] = len(rolling_count)
            if rolling_merchants:
                engineered.at[idx, "merchant_diversity_1d"] = len({m for _, m in rolling_merchants})
            if last_location:
                engineered.at[idx, "distance_from_last_location"] = _haversine_km(
                    float(last_location[0]), float(last_location[1]), lat, lon
                )

            rolling_amounts.append((current_ts, amount))
            rolling_count.append(current_ts)
            rolling_merchants.append((current_ts, merchant))
            last_location = (lat, lon)

    engineered["avg_amount_last_10m"] = engineered["avg_amount_last_10m"].fillna(0.0)
    engineered["merchant_diversity_1d"] = engineered["merchant_diversity_1d"].fillna(0)

    engineered["high_amount_flag"] = (engineered["amount"] >= 200_000).astype(int)
    engineered["unusual_time_flag"] = (
        (engineered["hour_of_day"] < 6) | (engineered["hour_of_day"] > 22)
    ).astype(int)
    engineered["new_location_flag"] = (
        engineered["distance_from_last_location"] > 300
    ).astype(int)
    engineered["too_many_attempts_flag"] = (engineered["txn_count_last_1h"] >= 5).astype(int)

    return engineered


def build_feature_matrix(
    df: pd.DataFrame, artifacts: PreprocessArtifacts | None = None
) -> tuple[np.ndarray, PreprocessArtifacts, pd.Series]:
    feature_df = df.copy()

    if "is_fraud" not in feature_df.columns:
        feature_df["is_fraud"] = 0

    numeric_df = feature_df[NUMERIC_FEATURES].fillna(0)
    categorical_df = feature_df[CATEGORICAL_FEATURES].fillna("unknown")

    if artifacts is None:
        scaler = StandardScaler()
        encoder = OneHotEncoder(handle_unknown="ignore", sparse_output=False)
        numeric_array = scaler.fit_transform(numeric_df)
        categorical_array = encoder.fit_transform(categorical_df)
        feature_names = list(NUMERIC_FEATURES) + encoder.get_feature_names_out(
            CATEGORICAL_FEATURES
        ).tolist()
        artifacts = PreprocessArtifacts(
            numeric_scaler=scaler,
            categorical_encoder=encoder,
            numeric_features=list(NUMERIC_FEATURES),
            categorical_features=list(CATEGORICAL_FEATURES),
            feature_names=feature_names,
        )
    else:
        numeric_array = artifacts.numeric_scaler.transform(numeric_df)
        categorical_array = artifacts.categorical_encoder.transform(categorical_df)

    if hasattr(categorical_array, 'toarray'):
        categorical_dense = categorical_array.toarray()
    else:
        categorical_dense = categorical_array
    feature_matrix = np.hstack([numeric_array, categorical_dense]).astype("float32")
    labels = pd.Series(feature_df["is_fraud"].astype(int))
    return feature_matrix, artifacts, labels


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    radius = 6371.0
    lat1_r, lon1_r, lat2_r, lon2_r = map(radians, [lat1, lon1, lat2, lon2])
    dlat = lat2_r - lat1_r
    dlon = lon2_r - lon1_r

    a = sin(dlat / 2) ** 2 + cos(lat1_r) * cos(lat2_r) * sin(dlon / 2) ** 2
    c = 2 * atan2(sqrt(a), sqrt(1 - a))
    return radius * c