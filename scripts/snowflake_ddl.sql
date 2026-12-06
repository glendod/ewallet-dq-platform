USE ROLE ACCOUNTADMIN;

-- 1. Warehouse (X-Small, auto-suspend 60 detik)
CREATE WAREHOUSE IF NOT EXISTS EWALLET_WH
  WITH WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

-- 2. Database & Arsitektur Medallion Schemas
CREATE DATABASE IF NOT EXISTS EWALLET_DB;
CREATE SCHEMA IF NOT EXISTS EWALLET_DB.RAW;
CREATE SCHEMA IF NOT EXISTS EWALLET_DB.STAGING;
CREATE SCHEMA IF NOT EXISTS EWALLET_DB.MART;

USE WAREHOUSE EWALLET_WH;
USE DATABASE EWALLET_DB;
USE SCHEMA RAW;

-- 3. File Format CSV Standar
CREATE OR REPLACE FILE FORMAT RAW.csv_ewallet_format
  TYPE = 'CSV'
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  NULL_IF = ('NULL', 'null', '');

-- 4. Storage Integration ke AWS S3 (Ganti placeholder jika dijalankan manual)
CREATE OR REPLACE STORAGE INTEGRATION s3_ewallet_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = '<AWS_ROLE_ARN>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<S3_BUCKET_NAME>/');

-- 5. External Stage S3
CREATE OR REPLACE STAGE RAW.s3_stage
  STORAGE_INTEGRATION = s3_ewallet_int
  URL = 's3://<S3_BUCKET_NAME>/'
  FILE_FORMAT = RAW.csv_ewallet_format;

-- 6. Tabel Landing Zone (RAW) - Tanpa constraint kaku agar anomali tertangkap oleh dbt
CREATE TABLE IF NOT EXISTS RAW.raw_users (
    user_id VARCHAR,
    name VARCHAR,
    email VARCHAR,
    kyc_status VARCHAR,
    updated_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS RAW.raw_merchants (
    merchant_id VARCHAR,
    merchant_name VARCHAR,
    category VARCHAR,
    created_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS RAW.raw_transactions (
    transaction_id VARCHAR,
    user_id VARCHAR,
    merchant_id VARCHAR,
    amount FLOAT,
    status VARCHAR,
    transaction_date TIMESTAMP_NTZ
);