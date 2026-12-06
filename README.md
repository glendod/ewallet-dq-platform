# 🛡️ AI-Driven E-Wallet Data Quality & Observability Platform

An end-to-end **Modern Data Stack** portfolio project engineered for **Data Quality Engineer** and **Data Engineer** roles in high-throughput fintech ecosystems[cite: 8, 9]. This platform automates ingestion, dimensional modeling (Star Schema, SCD Type 2, Incremental Loading), multi-layered data quality validation, **LLM-powered Root Cause Analysis (RCA)**, real-time Telegram incident alerting, and interactive observability dashboards[cite: 8, 9].

---

## 🏗️ System Architecture

```mermaid
flowchart LR
    A[Python Faker Generator<br/>Clean / Anomaly Mode] -->|boto3| B[(AWS S3<br/>Bronze Layer)]
    B -->|COPY INTO| C[(Snowflake RAW<br/>Landing Layer)]
    C -->|dbt Snapshot| D[SCD Type 2<br/>User KYC History]
    C -->|dbt Incremental| E[(Snowflake MART<br/>Star Schema)]
    D --> E
    E -->|dbt test &<br/>dbt-expectations| F{DQ Circuit Breaker}
    F -->|PASS 100%| G[Telegram Healthy Report]
    F -->|FAIL / Anomalies| H[Gemini / Groq LLM<br/>Root Cause Analysis]
    H --> I[Telegram Ops Alert]
    F -->|run_results.json| J[Streamlit DQ Dashboard]
    K[Apache Airflow 3.3.2<br/>Docker LocalExecutor] -.->|Orchestrates| A & C & E & F