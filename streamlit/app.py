"""FinWatch Streamlit dashboard."""

from __future__ import annotations

import os
import time
from typing import List

import pandas as pd
import plotly.express as px
import requests
import streamlit as st

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "finwatchdb")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "finwatch")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "finwatch")
PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://localhost:9090")
REFRESH_SECONDS = int(os.environ.get("STREAMLIT_REFRESH", "5"))


@st.cache_resource
def init_connection():
    from sqlalchemy import create_engine

    engine = create_engine(
        f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
    )
    return engine


def load_transactions(limit: int = 200) -> pd.DataFrame:
    engine = init_connection()
    query = f"""
        SELECT *
        FROM transactions_scored
        ORDER BY event_timestamp DESC
        LIMIT {limit}
    """
    return pd.read_sql(query, engine)


def load_metrics(prom_queries: List[tuple[str, str]]) -> dict:
    results = {}
    for name, query in prom_queries:
        try:
            resp = requests.get(
                f"{PROMETHEUS_URL}/api/v1/query",
                params={"query": query},
                timeout=3,
            )
            resp.raise_for_status()
            data = resp.json()["data"]["result"]
            results[name] = data[0]["value"][1] if data else "0"
        except Exception:
            results[name] = "N/A"
    return results


def render_live_transactions():
    st.subheader("Live Transactions")
    df = load_transactions()
    st.dataframe(df.head(100), use_container_width=True)
    fraud_counts = df.groupby("fraud_flag").size().rename({0: "Legit", 1: "Fraud"})
    fraud_df = fraud_counts.reset_index()
    fraud_df.columns = ["fraud_flag", "count"]
    fraud_df["fraud_flag"] = fraud_df["fraud_flag"].replace({0: "Legit", 1: "Fraud"})
    fig = px.bar(fraud_df, x="fraud_flag", y="count", title="Fraud vs Legit")
    st.plotly_chart(fig, use_container_width=True)


def render_shap(df: pd.DataFrame):
    st.subheader("Latest Fraud Explanation")
    fraud_row = df[df["fraud_flag"] == 1].head(1)
    if fraud_row.empty:
        st.info("No fraud predictions in the latest batch.")
        return
    shap_values = fraud_row.iloc[0].get("shap_values") or {}
    top_features = (
        pd.Series(shap_values)
        .abs()
        .sort_values(ascending=False)
        .head(10)
    )
    fig = px.bar(top_features, orientation="h", title="Top SHAP Features")
    st.plotly_chart(fig, use_container_width=True)


def render_metrics():
    st.subheader("Monitoring Metrics")
    queries = [
        ("Throughput", "rate(spark_messages_processed_total[5m])"),
        ("Fraud Count", "spark_fraud_predictions_total"),
        ("Batch Latency", "spark_batch_latency_seconds"),
    ]
    metrics = load_metrics(queries)
    cols = st.columns(len(metrics))
    for col, (name, value) in zip(cols, metrics.items()):
        col.metric(name, value)


def main():
    st.set_page_config(page_title="FinWatch Dashboard", layout="wide")
    st.title("FinWatch Real-Time Fraud Monitoring")

    tab_live, tab_alerts, tab_metrics = st.tabs(
        ["Live Transactions", "Fraud Insights", "Monitoring"]
    )

    with tab_live:
        render_live_transactions()

    with tab_alerts:
        df = load_transactions(50)
        render_shap(df)

    with tab_metrics:
        render_metrics()

    st.caption(f"Auto-refresh every {REFRESH_SECONDS}s")
    time.sleep(REFRESH_SECONDS)
    st.rerun()


if __name__ == "__main__":
    main()
