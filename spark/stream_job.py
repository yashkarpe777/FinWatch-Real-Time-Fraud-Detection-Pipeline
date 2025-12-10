"""FinWatch Spark Structured Streaming job."""

from __future__ import annotations

import os
import time
from typing import Any, Dict

import pandas as pd
from prometheus_client import Counter, Gauge, Summary, start_http_server
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

import sys
sys.path.append('/opt/spark/app')
from utils import feature_engineering
from utils.model_loader import load_artifacts
from utils.upsert_logic import upsert_rows

KAFKA_BROKERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "transactions")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN",
    "host=postgres port=5432 dbname=finwatchdb user=finwatch password=finwatch",
)
PROM_PORT = int(os.environ.get("PROMETHEUS_PORT", "9108"))

PROM_BATCH_LATENCY = Summary(
    "spark_batch_latency_seconds", "Spark micro-batch processing latency"
)
PROM_RECORDS = Counter(
    "spark_messages_processed_total", "Total Kafka records processed by Spark"
)
PROM_FRAUD = Counter(
    "spark_fraud_predictions_total", "Total fraud predictions emitted"
)
PROM_CONSUMER_LAG = Gauge(
    "spark_consumer_offset", "Max offset processed in the current batch"
)


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FinWatchStreamingJob")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
                "org.postgresql:postgresql:42.6.0")
        .config("spark.driver.extraJavaOptions", "-Divy.cache.dir=/tmp -Divy.home=/tmp")
        .getOrCreate()
    )


def kafka_schema() -> T.StructType:
    return T.StructType(
        [
            T.StructField("transaction_id", T.StringType(), False),
            T.StructField("user_id", T.StringType(), False),
            T.StructField("amount", T.DoubleType(), False),
            T.StructField("timestamp", T.StringType(), False),
            T.StructField("merchant", T.StringType(), False),
            T.StructField("merchant_category", T.StringType(), False),
            T.StructField("transaction_type", T.StringType(), False),
            T.StructField("card_type", T.StringType(), False),
            T.StructField("device_type", T.StringType(), False),
            T.StructField("latitude", T.DoubleType(), True),
            T.StructField("longitude", T.DoubleType(), True),
            T.StructField("ip_address", T.StringType(), True),
            T.StructField("channel", T.StringType(), True),
            T.StructField("device_id", T.StringType(), True),
            T.StructField("is_fraud", T.IntegerType(), True),
        ]
    )


def parse_kafka(df: DataFrame) -> DataFrame:
    schema = kafka_schema()
    parsed = df.select(
        F.from_json(F.col("value").cast("string"), schema).alias("payload"),
        F.col("timestamp").alias("ingest_ts"),
        "offset",
    )
    parsed = parsed.filter(F.col("payload").isNotNull())
    parsed = parsed.select("payload.*", "ingest_ts", "offset")
    parsed = parsed.withColumn("event_timestamp_str", F.col("timestamp"))
    return parsed


def process_batch(model, preprocess, batch_df: DataFrame, batch_id: int) -> None:
    start_time = time.time()
    print(f"Processing batch {batch_id}...")
    
    count = batch_df.count()
    print(f"Batch {batch_id} has {count} records")
    
    if count == 0:
        return

    try:
        pdf = batch_df.drop("ingest_ts", "offset").toPandas()
        pdf["event_timestamp"] = pd.to_datetime(pdf["event_timestamp_str"], utc=True)
        pdf = pdf.drop(columns=["event_timestamp_str"])
        pdf.fillna({"is_fraud": 0}, inplace=True)

        engineered = feature_engineering.engineer(pdf)
        features, _, _ = feature_engineering.build_feature_matrix(engineered, artifacts=preprocess)

        scores = model.predict_proba(features)[:, 1]
        preds = (scores >= 0.5).astype(int)

        engineered["model_score"] = scores
        engineered["fraud_flag"] = preds
        engineered["shap_values"] = None

        print(f"Predictions: {preds.sum()} frauds out of {len(preds)}")

        payload = _build_rows(engineered)
        upsert_rows(payload, dsn=POSTGRES_DSN)
        print(f"Upserted {len(payload)} rows to PostgreSQL")

        PROM_RECORDS.inc(count)
        PROM_FRAUD.inc(int(preds.sum()))
        max_offset = batch_df.agg(F.max("offset")).collect()[0][0]
        PROM_CONSUMER_LAG.set(max_offset or 0)
        PROM_BATCH_LATENCY.observe(time.time() - start_time)
        
    except Exception as e:
        print(f"ERROR in batch {batch_id}: {e}")
        import traceback
        traceback.print_exc()
        raise


def _build_rows(pdf: pd.DataFrame) -> list:
    columns = [
        "transaction_id", "user_id", "amount", "event_timestamp",
        "merchant", "merchant_category", "transaction_type", "card_type",
        "device_type", "latitude", "longitude", "ip_address", "channel",
        "device_id", "avg_amount_last_10m", "txn_count_last_1h",
        "merchant_diversity_1d", "distance_from_last_location",
        "high_amount_flag", "unusual_time_flag", "new_location_flag",
        "too_many_attempts_flag", "model_score", "fraud_flag",
    ]
    
    records = []
    for row in pdf[columns].to_dict(orient="records"):
        # Convert integer flags to boolean for PostgreSQL
        row["high_amount_flag"] = bool(row["high_amount_flag"])
        row["unusual_time_flag"] = bool(row["unusual_time_flag"])
        row["new_location_flag"] = bool(row["new_location_flag"])
        row["too_many_attempts_flag"] = bool(row["too_many_attempts_flag"])
        row["fraud_flag"] = bool(row["fraud_flag"])
        row["shap_values"] = None
        records.append(row)
    return records


def run() -> None:
    print("Starting FinWatch Spark Streaming Job")
    print(f"KAFKA: {KAFKA_BROKERS}, TOPIC: {KAFKA_TOPIC}")
    
    start_http_server(PROM_PORT)
    print(f"Prometheus metrics on port {PROM_PORT}")
    
    spark = build_spark_session()
    print("Spark session created")
    
    model, preprocess, feature_names = load_artifacts()
    print(f"Model loaded with {len(feature_names)} features")

    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = parse_kafka(df)

    def foreach_batch(batch_df: DataFrame, batch_id: int) -> None:
        process_batch(model, preprocess, batch_df, batch_id)

    query = (
        parsed.writeStream
        .outputMode("append")
        .foreachBatch(foreach_batch)
        .option("checkpointLocation", "/tmp/finwatch-checkpoints")
        .trigger(processingTime="10 seconds")
        .start()
    )
    
    print("Streaming started! Waiting for data...")
    query.awaitTermination()


if __name__ == "__main__":
    run()
