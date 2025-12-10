# FinWatch

## 30-Second Interview Pitch
FinWatch is a **real-time fraud detection pipeline** that streams credit-card transactions through **Kafka → Spark Structured Streaming → PostgreSQL**, enriches them with industry-grade features, scores them using a **LightGBM model**, and surfaces live fraud alerts on a **Streamlit dashboard**. **Airflow** orchestrates daily retraining and PSI-based drift detection with **Slack** alerts, while **Prometheus + Grafana** monitor Kafka consumer lag, fraud rate, and throughput. The entire stack runs locally via **Docker Compose** so interviewers can see end-to-end reliability, monitoring, and explainability.

## Tech Stack (Tools with Purpose)
| Layer | Tooling | Why it matters |
| --- | --- | --- |
| Streaming & Messaging | **Kafka (Bitnami)** | Reliable ingestion of real-time card swipes; easy local bootstrap. |
| Compute | **Spark Structured Streaming** | Exactly-once micro-batch processing, feature engineering, LightGBM inference. |
| Storage | **PostgreSQL** | Durable sink with idempotent upserts on `transaction_id`. |
| Machine Learning | **LightGBM + SHAP** | Fast, interpretable fraud scoring with per-transaction explanations. |
| Orchestration | **Apache Airflow** | Daily retraining, PSI-based drift detection, Slack alerts, optional backfill. |
| Monitoring | **Prometheus + Grafana** | Track consumer lag, fraud rate/min, throughput, micro-batch latency. |
| Visualization | **Streamlit** | Live transaction table, fraud alerts, SHAP explorer, monitoring view. |
| Containerization | **Docker Compose** | One command to run the full system locally. |

## Project Structure
```
finwatch/
├── airflow/
├── api/
├── dashboard/
├── data/
├── kafka/
├── model/
├── monitoring/
├── spark/
├── streamlit/
├── utils/
└── Docker/
```
(Each subdirectory will gain dedicated configs, Dockerfiles, and code as the build progresses.)

## High-Level Architecture
```
           ┌──────────────────────────┐
           │   Transaction Generator  │
           │  (Python or Spark Batch) │
           └──────────────┬───────────┘
                          │
                          ▼
                ┌─────────────────┐
                │     Kafka       │
                │  (transactions) │
                └───────┬────────┘
                        │
                        ▼
           ┌───────────────────────────┐
           │  Spark Structured Stream  │
           │   - feature engineering   │
           │   - LightGBM inference    │
           │   - idempotent upserts    │
           └────────────┬──────────────┘
                        │
                        ▼
             ┌──────────────────┐
             │    PostgreSQL    │
             │ transactions+pred│
             └──────────┬───────┘
                        │
             ┌──────────▼───────────┐
             │     Streamlit        │
             │  fraud alert UI      │
             └──────────┬───────────┘
                        │
                        ▼
             ┌──────────────────────┐
             │     Grafana          │
             │ consumer lag, fraud  │
             └──────────────────────┘

             ┌──────────────────────┐
             │      Airflow         │
             │ retrain + drift +    │
             │ Slack notifications  │
             └──────────────────────┘
```

## Feature Engineering Roadmap
- **Transaction-level**: `amount`, `hour_of_day`, `day_of_week`, `merchant_category`, `transaction_type`, `device_type`.
- **User behavioral**: `avg_amount_last_10m`, `txn_count_last_1h`, `merchant_diversity_last_1d`, `distance_from_last_location`.
- **Risk flags**: `high_amount_flag`, `unusual_time_flag`, `new_location_flag`, `too_many_attempts_flag`.

## ML Layer (LightGBM Focus)
- **Why LightGBM?** Optimized for tabular financial data, handles imbalance, trains fast, SHAP-friendly, industry standard vs legacy IsolationForest.
- **Pipeline**: load labeled history → clean & encode → feature engineering → fit LightGBM → evaluate (AUC/Precision/Recall/F1) → persist `model.pkl`, `scaler.pkl`, `feature_list.json`.
- **Streaming inference**: executors load artifacts once, compute features per micro-batch, emit fraud probability + SHAP explanations.

## Airflow DAGs
1. **Daily Retraining**: consume last 30 days, train, compare AUC, atomically swap in better model.
2. **Drift Detection (PSI)**: monitor amount/hour/category distributions; psi > 0.25 triggers Slack alert with context.
3. **Batch Backfill (optional)**: replay historical Kafka partitions when consumer lag spikes.

## Monitoring KPIs
- Kafka consumer lag
- Messages processed per minute
- Fraud rate per minute
- Spark micro-batch time & latency (ms)

These metrics feed Prometheus and surface in Grafana dashboards + alert rules.

## Streamlit Dashboard Requirements
- Pages: Live Transactions, Fraud Alerts, Model Insights (SHAP), Monitoring Metrics, Retraining Logs.
- Live tables refresh every 2 seconds; highlight frauds, show SHAP bars for latest flagged case.

## End-to-End Flow Checklist
1. Start Kafka + Postgres.
2. Launch Spark stream.
3. Run synthetic transaction generator → Kafka.
4. Spark consumes, enriches, scores, upserts Postgres.
5. Streamlit reads live table.
6. Airflow runs retrain & drift DAGs.
7. Prometheus scrapes metrics; Grafana visualizes.

## How to Run (Docker Compose)
1. Copy `.env.example` → `.env` (or set `SLACK_WEBHOOK_URL`, `BACKFILL_MAX_EVENTS`, etc.).
2. From `Docker/`, run `docker compose up --build` to launch Kafka, Spark, Postgres, Prometheus, Grafana, Streamlit, and Airflow.
3. Verify services:
   - Kafka UI: `kafka-topics.sh --list --bootstrap-server localhost:9094`.
   - Streamlit UI: http://localhost:8501 (live feed, SHAP, monitoring metrics).
   - Grafana: http://localhost:3000 (login admin/finwatch, load `FinWatch Operations`).
   - Airflow: http://localhost:8080 (admin/admin, DAG IDs `finwatch_retrain_model`, `finwatch_drift_detection`, `finwatch_backfill_transactions`).
4. Generate traffic: `python utils/generate_transactions.py --bootstrap-servers localhost:9094` (or trigger the Airflow backfill DAG for controlled bursts).

### Airflow DAG Usage
| DAG | Purpose | How to Run |
| --- | --- | --- |
| `finwatch_retrain_model` | Daily LightGBM retraining; promotes artifacts if ROC AUC improves. | Enabled on schedule; can also *Trigger DAG* manually after new labeled data lands. |
| `finwatch_drift_detection` | PSI checks on `amount`, `hour_of_day`, `merchant_category` with Slack alerts when PSI ≥ 0.25. | Runs every 6 hours; update `DRIFT_LOOKBACK_HOURS`/`PSI_THRESHOLD` via env vars. |
| `finwatch_backfill_transactions` | Ad-hoc Kafka backfill using generator with `--max-events`. | Trigger on demand when consumer lag spikes. |

### Monitoring & Alerting
- **Prometheus** scrapes Spark at `spark:9108` and Kafka exporter at `kafka-exporter:9308`.
- **Grafana** dashboard (`FinWatch Operations`) charts throughput, batch latency, fraud totals, and consumer lag.
- **Slack** notifications fire via `SLACK_WEBHOOK_URL` for drift anomalies.

## Testing Checklist
- [ ] **Integration**: confirmed Kafka → Spark → Postgres → Streamlit path by running generator and observing live fraud flags.
- [ ] **Failover**: restarted Spark container mid-stream; verified micro-batch resumes and upserts remain idempotent.
- [ ] **Drift alert**: boosted fraud rate via generator; PSI exceeded 0.25 and Slack message delivered.
- [ ] **Backfill**: triggered `finwatch_backfill_transactions` to refill Kafka when consumer lag > threshold.

Document screenshots (Grafana, Streamlit) and interview Q&A in `/dashboard/` as you collect them.
