FROM apache/airflow:3.3.2

USER airflow

RUN PIP_CONSTRAINT="" pip install --no-cache-dir --default-timeout=100 --retries 5 \
    Faker \
    google-genai \
    python-dotenv
    
RUN python -m venv /opt/airflow/dbt_venv && \
    PIP_CONSTRAINT="" /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --default-timeout=100 --retries 5 --upgrade pip && \
    PIP_CONSTRAINT="" /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --default-timeout=100 --retries 5 dbt-snowflake