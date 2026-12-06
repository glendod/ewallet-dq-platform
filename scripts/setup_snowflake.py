import os
import sys
from dotenv import load_dotenv
import snowflake.connector

load_dotenv()


def get_required_env(key: str) -> str:
    value = os.getenv(key)
    if not value or value.startswith("isi_"):
        print(f"[ERROR] Variabel '{key}' belum diisi dengan benar di file .env")
        sys.exit(1)
    return value


def bootstrap_snowflake() -> None:
    account = get_required_env("SNOWFLAKE_ACCOUNT")
    user = get_required_env("SNOWFLAKE_USER")
    password = get_required_env("SNOWFLAKE_PASSWORD")
    role = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
    warehouse = os.getenv("SNOWFLAKE_WAREHOUSE", "EWALLET_WH")
    database = os.getenv("SNOWFLAKE_DATABASE", "EWALLET_DB")
    bucket_name = get_required_env("S3_BUCKET_NAME")
    aws_role_arn = get_required_env("AWS_ROLE_ARN")

    print(f"[INFO] Menghubungkan ke Snowflake account: {account} sebagai {user}...")
    conn = snowflake.connector.connect(
        account=account,
        user=user,
        password=password,
        role=role,
    )
    cursor = conn.cursor()

    ddl_statements = [
        f"""
        CREATE WAREHOUSE IF NOT EXISTS {warehouse}
          WITH WAREHOUSE_SIZE = 'XSMALL'
          AUTO_SUSPEND = 60
          AUTO_RESUME = TRUE
          INITIALLY_SUSPENDED = TRUE
        """,
        f"CREATE DATABASE IF NOT EXISTS {database}",
        f"CREATE SCHEMA IF NOT EXISTS {database}.RAW",
        f"CREATE SCHEMA IF NOT EXISTS {database}.STAGING",
        f"CREATE SCHEMA IF NOT EXISTS {database}.MART",
        f"USE WAREHOUSE {warehouse}",
        f"USE DATABASE {database}",
        "USE SCHEMA RAW",
        """
        CREATE OR REPLACE FILE FORMAT RAW.csv_ewallet_format
          TYPE = 'CSV'
          FIELD_DELIMITER = ','
          SKIP_HEADER = 1
          FIELD_OPTIONALLY_ENCLOSED_BY = '"'
          NULL_IF = ('NULL', 'null', '')
        """,
        f"""
        CREATE OR REPLACE STORAGE INTEGRATION s3_ewallet_int
          TYPE = EXTERNAL_STAGE
          STORAGE_PROVIDER = 'S3'
          ENABLED = TRUE
          STORAGE_AWS_ROLE_ARN = '{aws_role_arn}'
          STORAGE_ALLOWED_LOCATIONS = ('s3://{bucket_name}/')
        """,
        f"""
        CREATE OR REPLACE STAGE RAW.s3_stage
          STORAGE_INTEGRATION = s3_ewallet_int
          URL = 's3://{bucket_name}/'
          FILE_FORMAT = RAW.csv_ewallet_format
        """,
        """
        CREATE TABLE IF NOT EXISTS RAW.raw_users (
            user_id VARCHAR,
            name VARCHAR,
            email VARCHAR,
            kyc_status VARCHAR,
            updated_at TIMESTAMP_NTZ
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS RAW.raw_merchants (
            merchant_id VARCHAR,
            merchant_name VARCHAR,
            category VARCHAR,
            created_at TIMESTAMP_NTZ
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS RAW.raw_transactions (
            transaction_id VARCHAR,
            user_id VARCHAR,
            merchant_id VARCHAR,
            amount FLOAT,
            status VARCHAR,
            transaction_date TIMESTAMP_NTZ
        )
        """,
    ]

    try:
        for stmt in ddl_statements:
            cursor.execute(stmt)
        print("[SUCCESS] Seluruh Warehouse, Database, Schema, Stage, dan Tabel RAW berhasil dibuat!")

        # Ambil kredensial Trust Policy dari Storage Integration baru
        cursor.execute("DESC INTEGRATION s3_ewallet_int")
        rows = cursor.fetchall()
        integration_props = {row[0]: row[2] for row in rows}

        iam_user_arn = integration_props.get("STORAGE_AWS_IAM_USER_ARN", "")
        external_id = integration_props.get("STORAGE_AWS_EXTERNAL_ID", "")

        print("\n" + "=" * 70)
        print("LANGKAH TERAKHIR (30 DETIK): Update Trust Policy di AWS IAM Role")
        print("=" * 70)
        print(f"Buka AWS IAM -> Roles -> snowflake-s3-access-role -> Trust relationships")
        print("Tempelkan JSON berikut:\n")
        print(
            f"""{{
  "Version": "2012-10-17",
  "Statement": [
    {{
      "Effect": "Allow",
      "Principal": {{
        "AWS": "{iam_user_arn}"
      }},
      "Action": "sts:AssumeRole",
      "Condition": {{
        "StringEquals": {{
          "sts:ExternalId": "{external_id}"
        }}
      }}
    }}
  ]
}}"""
        )
        print("=" * 70)
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    bootstrap_snowflake()