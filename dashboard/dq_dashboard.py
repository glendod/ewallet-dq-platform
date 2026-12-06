from datetime import datetime
import json
import os
from pathlib import Path
import time

from dotenv import load_dotenv
import pandas as pd
import plotly.express as px
import snowflake.connector
import streamlit as st

load_dotenv(override=True)

st.set_page_config(
    page_title="E-Wallet Data Quality & Observability",
    page_icon="🛡️",
    layout="wide",
    initial_sidebar_state="expanded",
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RUN_RESULTS_PATH = PROJECT_ROOT / "dbt" / "target" / "run_results.json"


def classify_test(unique_id: str) -> str:
    """Mengelompokkan jenis pengujian dbt untuk analisis tata kelola data."""
    name = unique_id.lower()
    if "dbt_expectations" in name:
        return "dbt-expectations (Statistical/Regex)"
    if "assert_" in name:
        return "Custom Business Rule"
    if "relationships_" in name:
        return "Referential Integrity (FK)"
    if "unique_" in name or "not_null_" in name:
        return "Schema & Completeness"
    if "accepted_values_" in name:
        return "Domain / Enum Validation"
    return "General DQ Test"


def load_run_results(path: Path) -> dict | None:
    """Membaca dan mem-parsing file dbt/target/run_results.json."""
    if not path.exists():
        return None

    with path.open("r", encoding="utf-8") as f:
        raw_data = json.load(f)

    results = raw_data.get("results", [])
    records = []
    for item in results:
        status = item.get("status", "unknown").upper()
        unique_id = item.get("unique_id", "unknown_test")
        short_name = unique_id.split(".")[-1]
        failures = item.get("failures") or 0
        exec_time = round(float(item.get("execution_time", 0.0)), 3)
        compiled_path = item.get("compiled_path", "-")

        records.append(
            {
                "Test Name": short_name,
                "Category": classify_test(unique_id),
                "Status": status,
                "Failed Rows": int(failures),
                "Execution Time (s)": exec_time,
                "Message": item.get("message") or ("Passed" if status == "PASS" else "Failed"),
                "Compiled SQL": compiled_path,
            }
        )

    df = pd.DataFrame(records)
    total_tests = len(df)
    passed_count = int((df["Status"] == "PASS").sum()) if total_tests > 0 else 0
    failed_count = int(df["Status"].isin(["FAIL", "ERROR"]).sum()) if total_tests > 0 else 0
    total_anomalous_rows = int(df["Failed Rows"].sum()) if total_tests > 0 else 0
    dq_score = round((passed_count / total_tests) * 100, 2) if total_tests > 0 else 100.0

    generated_at = raw_data.get("metadata", {}).get("generated_at", "Unknown")
    file_mtime = datetime.fromtimestamp(path.stat().st_mtime).strftime("%Y-%m-%d %H:%M:%S")

    return {
        "df": df,
        "total_tests": total_tests,
        "passed_count": passed_count,
        "failed_count": failed_count,
        "total_anomalous_rows": total_anomalous_rows,
        "dq_score": dq_score,
        "generated_at": generated_at,
        "file_mtime": file_mtime,
    }


@st.cache_data(ttl=30)
def fetch_snowflake_preview() -> dict:
    """Mengambil ringkasan metrik langsung dari Snowflake Gold/Mart layer."""
    required_vars = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    if not all(os.getenv(k) for k in required_vars):
        return {"connected": False, "reason": "Kredensial Snowflake belum lengkap di .env"}

    try:
        conn = snowflake.connector.connect(
            account=os.getenv("SNOWFLAKE_ACCOUNT"),
            user=os.getenv("SNOWFLAKE_USER"),
            password=os.getenv("SNOWFLAKE_PASSWORD"),
            role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "EWALLET_WH"),
            database=os.getenv("SNOWFLAKE_DATABASE", "EWALLET_DB"),
        )
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_tx,
                    COALESCE(SUM(CASE WHEN amount <= 0 THEN 1 ELSE 0 END), 0) AS negative_tx,
                    COALESCE(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END), 0) AS total_gtv
                FROM MART.FACT_TRANSACTIONS;
                """
            )
            tx_stats = cur.fetchone()

            cur.execute(
                """
                SELECT user_id, name, email, kyc_status, valid_from, valid_to, is_active
                FROM MART.DIM_USERS
                ORDER BY valid_from DESC
                LIMIT 10;
                """
            )
            cols = [desc[0] for desc in cur.description]
            dim_users_df = pd.DataFrame(cur.fetchall(), columns=cols)

        conn.close()
        return {
            "connected": True,
            "total_tx": tx_stats[0],
            "negative_tx": tx_stats[1],
            "total_gtv": float(tx_stats[2]),
            "dim_users_df": dim_users_df,
        }
    except Exception as e:
        return {"connected": False, "reason": str(e)}


# --- SIDEBAR ---
with st.sidebar:
    st.title("🛡️ E-Wallet DQ Control")
    st.caption("Modern Data Stack Observability")
    st.divider()

    if st.button("🔄 Refresh Hasil Pengujian", use_container_width=True, type="primary"):
        st.cache_data.clear()
        st.rerun()

    auto_refresh = st.toggle("Auto-Refresh (Setiap 10 Detik)", value=False)
    status_filter = st.multiselect(
        "Filter Status Pengujian",
        options=["PASS", "FAIL", "ERROR", "WARN"],
        default=["PASS", "FAIL", "ERROR", "WARN"],
    )

    st.divider()
    st.markdown("**Arsitektur Pipeline:**")
    st.markdown(
        "- **Bronze:** AWS S3 (`raw/`)\n"
        "- **Silver/Gold:** Snowflake + dbt\n"
        "- **Orchestrator:** Airflow 3.3.2\n"
        "- **AI RCA:** Gemini / Groq + Telegram"
    )

# --- HEADER ---
st.title("🛡️ AI-Driven E-Wallet Data Quality & Observability Platform")
st.markdown(
    "Pemantauan kualitas data *end-to-end* pada lapisan **Data Mart (Star Schema)** untuk menjamin "
    "integritas saldo, validasi KYC, dan keakuratan laporan finansial."
)

parsed = load_run_results(RUN_RESULTS_PATH)

if not parsed:
    st.warning(
        f"File `{RUN_RESULTS_PATH}` belum ditemukan. Jalankan `dbt test` terlebih dahulu "
        "atau picu DAG `ewallet_dq_observability_pipeline` di Apache Airflow."
    )
    st.stop()

# --- STATUS BANNER ---
if parsed["failed_count"] == 0:
    st.success(
        f"✅ **PIPELINE HEALTHY** — Seluruh **{parsed['total_tests']} pengujian kualitas data LULUS (100%)**. "
        f"Terakhir diperbarui: `{parsed['file_mtime']}` WIB."
    )
else:
    st.error(
        f"🚨 **DATA QUALITY INCIDENT DETECTED** — Ditemukan **{parsed['failed_count']} pengujian gagal** "
        f"dengan total **{parsed['total_anomalous_rows']} baris anomali**. "
        f"Alert RCA AI telah dikirim ke Telegram. Terakhir diperbarui: `{parsed['file_mtime']}` WIB."
    )

# --- KPI METRICS ---
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric(
    "Skor Kualitas Data",
    f"{parsed['dq_score']}%",
    delta=f"-{parsed['failed_count']} Fail" if parsed["failed_count"] else "Optimal",
)
col2.metric("Total Pengujian", parsed["total_tests"])
col3.metric("Tes Lulus (PASS)", parsed["passed_count"])
col4.metric("Tes Gagal (FAIL)", parsed["failed_count"])
col5.metric("Total Baris Anomali", f"{parsed['total_anomalous_rows']:,}")

st.divider()

# --- CHARTS ---
df_all = parsed["df"]
chart_col1, chart_col2 = st.columns([1, 1.4])

with chart_col1:
    st.subheader("Distribusi Status Pengujian")
    status_counts = df_all["Status"].value_counts().reset_index()
    status_counts.columns = ["Status", "Jumlah"]
    fig_pie = px.pie(
        status_counts,
        names="Status",
        values="Jumlah",
        hole=0.55,
        color="Status",
        color_discrete_map={"PASS": "#10B981", "FAIL": "#EF4444", "ERROR": "#DC2626", "WARN": "#F59E0B"},
    )
    fig_pie.update_layout(margin=dict(t=20, b=20, l=10, r=10), height=320)
    st.plotly_chart(fig_pie, use_container_width=True)

with chart_col2:
    st.subheader("Cakupan Pengujian per Kategori DQ")
    cat_summary = (
        df_all.groupby(["Category", "Status"])
        .size()
        .reset_index(name="Count")
    )
    fig_bar = px.bar(
        cat_summary,
        x="Count",
        y="Category",
        color="Status",
        orientation="h",
        barmode="stack",
        color_discrete_map={"PASS": "#10B981", "FAIL": "#EF4444", "ERROR": "#DC2626", "WARN": "#F59E0B"},
    )
    fig_bar.update_layout(margin=dict(t=20, b=20, l=10, r=10), height=320, yaxis_title="")
    st.plotly_chart(fig_bar, use_container_width=True)

# --- FAILED ANOMALIES HIGHLIGHT ---
df_failed = df_all[df_all["Status"].isin(["FAIL", "ERROR"])]
if not df_failed.empty:
    st.subheader("🚨 Rincian Anomali Terdeteksi")
    st.dataframe(
        df_failed[["Test Name", "Category", "Status", "Failed Rows", "Execution Time (s)", "Message"]],
        use_container_width=True,
        hide_index=True,
    )

# --- FULL TEST AUDIT TABLE ---
st.subheader("📋 Log Lengkap Audit Kualitas Data (`run_results.json`)")
df_filtered = df_all[df_all["Status"].isin(status_filter)]
st.dataframe(
    df_filtered,
    use_container_width=True,
    hide_index=True,
)

# --- SNOWFLAKE LIVE WAREHOUSE PEEK ---
with st.expander("❄️ Pratinjau Langsung Snowflake Gold Layer (Star Schema & SCD Type 2)"):
    sf_data = fetch_snowflake_preview()
    if sf_data.get("connected"):
        s1, s2, s3 = st.columns(3)
        s1.metric("Total Baris `FACT_TRANSACTIONS`", f"{sf_data['total_tx']:,}")
        s2.metric("Transaksi Nominal <= 0", f"{sf_data['negative_tx']:,}")
        s3.metric("Gross Transaction Value (SUCCESS)", f"Rp {sf_data['total_gtv']:,.2f}")

        st.markdown("**Riwayat Perubahan Profil Pengguna (`MART.DIM_USERS` — SCD Type 2):**")
        st.dataframe(sf_data["dim_users_df"], use_container_width=True, hide_index=True)
    else:
        st.info(f"Pratinjau langsung Snowflake tidak aktif: {sf_data.get('reason')}")

if auto_refresh:
    time.sleep(10)
    st.rerun()