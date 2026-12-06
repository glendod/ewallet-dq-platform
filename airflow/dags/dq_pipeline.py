from datetime import datetime, timedelta
import os
from pathlib import Path
import subprocess

import boto3
from dotenv import load_dotenv
import snowflake.connector

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.task.trigger_rule import TriggerRule

load_dotenv("/opt/airflow/.env", override=True)

PROJECT_ROOT = Path("/opt/airflow")
DATA_DIR = PROJECT_ROOT / "data"
DBT_DIR = PROJECT_ROOT / "dbt"
DBT_BIN = "/opt/airflow/dbt_venv/bin/dbt"


def generate_and_upload_s3(**context) -> None:
    """1. Generate mock CSV data (dengan opsi injeksi anomali) & unggah ke AWS S3."""
    dag_run = context.get("dag_run")
    conf = dag_run.conf if (dag_run and dag_run.conf) else {}
    inject_anomalies = conf.get("inject_anomalies", True)

    cmd = ["python", str(PROJECT_ROOT / "scripts" / "generate_mock_data.py")]
    if inject_anomalies:
        cmd.append("--anomalies")

    print(f"[INFO] Menjalankan generator data (inject_anomalies={inject_anomalies})...")
    result = subprocess.run(cmd, cwd=str(PROJECT_ROOT), capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"Gagal menjalankan generate_mock_data.py: {result.stderr}")
    print(result.stdout)

    bucket_name = os.getenv("S3_BUCKET_NAME")
    region_name = os.getenv("AWS_REGION", "ap-southeast-3")
    if not bucket_name:
        raise ValueError("S3_BUCKET_NAME belum diatur di .env")

    s3_client = boto3.client(
        "s3",
        region_name=region_name,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    )

    files_to_upload = {
        "raw_users.csv": "raw/users/raw_users.csv",
        "raw_merchants.csv": "raw/merchants/raw_merchants.csv",
        "raw_transactions.csv": "raw/transactions/raw_transactions.csv",
    }

    for local_name, s3_key in files_to_upload.items():
        local_path = DATA_DIR / local_name
        if not local_path.exists():
            matches = list(DATA_DIR.rglob(local_name))
            if matches:
                local_path = matches[0]
            else:
                existing_files = [str(p.relative_to(DATA_DIR)) for p in DATA_DIR.rglob("*.*")]
                raise FileNotFoundError(
                    f"File {local_name} tidak ditemukan di {DATA_DIR}. File yang ada: {existing_files}"
                )

        # Bersihkan file lama di prefix tujuan agar COPY INTO Snowflake tidak memuat data ganda
        try:
            prefix = s3_key.rsplit("/", 1)[0] + "/"
            existing_objs = s3_client.list_objects_v2(
                Bucket=bucket_name, Prefix=prefix
            ).get("Contents", [])
            if existing_objs:
                s3_client.delete_objects(
                    Bucket=bucket_name,
                    Delete={"Objects": [{"Key": obj["Key"]} for obj in existing_objs]},
                )
        except Exception as cleanup_err:
            print(f"[WARN] Melewati pembersihan prefix S3: {cleanup_err}")

        s3_client.upload_file(str(local_path), bucket_name, s3_key)
        print(f"[OK] Uploaded {local_path} -> s3://{bucket_name}/{s3_key}")


def load_s3_to_snowflake(**context) -> None:
    """2. Muat ulang data terbaru dari AWS S3 ke lapisan RAW Snowflake."""
    dag_run = context.get("dag_run")
    conf = dag_run.conf if (dag_run and dag_run.conf) else {}
    inject_anomalies = conf.get("inject_anomalies", True)
    full_refresh = conf.get("full_refresh", not inject_anomalies)

    db_name = os.getenv("SNOWFLAKE_DATABASE", "EWALLET_DB")
    conn = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "EWALLET_WH"),
        database=db_name,
        schema=os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
    )

    copy_statements = [
        "TRUNCATE TABLE IF EXISTS RAW.RAW_USERS;",
        """
        COPY INTO RAW.RAW_USERS
        FROM @RAW.S3_STAGE/raw/users/
        FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
        ON_ERROR = 'CONTINUE';
        """,
        "TRUNCATE TABLE IF EXISTS RAW.RAW_MERCHANTS;",
        """
        COPY INTO RAW.RAW_MERCHANTS
        FROM @RAW.S3_STAGE/raw/merchants/
        FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
        ON_ERROR = 'CONTINUE';
        """,
        "TRUNCATE TABLE IF EXISTS RAW.RAW_TRANSACTIONS;",
        """
        COPY INTO RAW.RAW_TRANSACTIONS
        FROM @RAW.S3_STAGE/raw/transactions/
        FILE_FORMAT = (TYPE = 'CSV' FIELD_OPTIONALLY_ENCLOSED_BY = '"' SKIP_HEADER = 1)
        ON_ERROR = 'CONTINUE';
        """,
    ]

    try:
        with conn.cursor() as cur:
            # Jika mode data bersih (full_refresh), reset tabel snapshot SCD Type 2 lama
            if full_refresh:
                cur.execute(
                    f"""
                    SELECT TABLE_SCHEMA, TABLE_NAME
                    FROM {db_name}.INFORMATION_SCHEMA.TABLES
                    WHERE TABLE_TYPE = 'BASE TABLE'
                      AND (
                          TABLE_SCHEMA = 'SNAPSHOTS'
                          OR TABLE_NAME ILIKE '%SNAPSHOT%'
                          OR TABLE_NAME ILIKE 'SNP_%'
                      );
                    """
                )
                for schema_name, table_name in cur.fetchall():
                    drop_sql = f'DROP TABLE IF EXISTS "{db_name}"."{schema_name}"."{table_name}";'
                    print(f"[CLEANUP] {drop_sql}")
                    cur.execute(drop_sql)

            for sql in copy_statements:
                print(f"[SQL] Menjalankan: {sql.strip().splitlines()[0]}")
                cur.execute(sql)
        print("[OK] Seluruh tabel RAW Snowflake berhasil diperbarui dari S3.")
    finally:
        conn.close()


default_args = {
    "owner": "glen-data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="ewallet_dq_observability_pipeline",
    default_args=default_args,
    description="End-to-End E-Wallet Data Quality & AI Observability Pipeline",
    schedule="0 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["ewallet", "data-quality", "dbt", "snowflake", "ai-observability"],
) as dag:

    task_generate_upload_s3 = PythonOperator(
        task_id="generate_and_upload_s3",
        python_callable=generate_and_upload_s3,
    )

    task_load_snowflake = PythonOperator(
        task_id="load_s3_to_snowflake",
        python_callable=load_s3_to_snowflake,
    )

    task_dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"{DBT_BIN} deps --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    task_dbt_snapshot = BashOperator(
        task_id="dbt_snapshot_scd2",
        bash_command=f"{DBT_BIN} snapshot --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    task_dbt_run = BashOperator(
        task_id="dbt_run_models",
        bash_command=(
            f"{DBT_BIN} run --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} "
            "{% if dag_run.conf.get('full_refresh', not dag_run.conf.get('inject_anomalies', True)) %}--full-refresh{% endif %}"
        ),
    )

    task_dbt_test = BashOperator(
        task_id="dbt_test_dq",
        bash_command=f"{DBT_BIN} test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    task_ai_alert = BashOperator(
        task_id="trigger_ai_alert_on_failure",
        bash_command=f"cd {PROJECT_ROOT} && python scripts/ai_alerting.py",
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    task_notify_healthy = BashOperator(
        task_id="notify_pipeline_healthy",
        bash_command=f"cd {PROJECT_ROOT} && python scripts/ai_alerting.py --notify-success",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    (
        task_generate_upload_s3
        >> task_load_snowflake
        >> task_dbt_deps
        >> task_dbt_snapshot
        >> task_dbt_run
        >> task_dbt_test
        >> [task_ai_alert, task_notify_healthy]
    )