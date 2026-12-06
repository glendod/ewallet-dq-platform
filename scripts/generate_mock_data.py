import argparse
import os
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

fake = Faker("id_ID")


def resolve_data_dir() -> Path:
    """Menentukan direktori output CSV secara otomatis (lokal Windows vs Docker Airflow)."""
    env_dir = os.getenv("DATA_DIR")
    if env_dir:
        path = Path(env_dir)
    elif Path("/opt/airflow/data").exists():
        path = Path("/opt/airflow/data")
    else:
        path = Path(__file__).resolve().parent.parent / "data"

    path.mkdir(parents=True, exist_ok=True)
    return path


def generate_data(inject_anomalies: bool = False) -> None:
    data_dir = resolve_data_dir()

    num_users = 100
    num_merchants = 20
    num_transactions = 500
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # 1. Generate Users (dilengkapi updated_at untuk SCD Type 2)
    users = []
    for _ in range(num_users):
        users.append(
            {
                "user_id": str(uuid.uuid4()),
                "name": fake.name(),
                "email": fake.email(),
                "kyc_status": random.choice(["PENDING", "VERIFIED", "REJECTED"]),
                "updated_at": now_str,
            }
        )

    # Injeksi Anomali 1: Format email salah (melanggar aturan regex email)
    if inject_anomalies:
        for _ in range(5):
            idx = random.randint(0, num_users - 1)
            users[idx]["email"] = "invalid_email_format.com"

    df_users = pd.DataFrame(users)
    df_users.to_csv(data_dir / "raw_users.csv", index=False)

    # 2. Generate Merchants
    merchants = []
    for _ in range(num_merchants):
        merchants.append(
            {
                "merchant_id": str(uuid.uuid4()),
                "merchant_name": fake.company(),
                "category": random.choice(
                    ["F&B", "Retail", "Transport", "Utilities", "E-Commerce"]
                ),
                "created_at": now_str,
            }
        )

    df_merchants = pd.DataFrame(merchants)
    df_merchants.to_csv(data_dir / "raw_merchants.csv", index=False)

    # 3. Generate Transactions
    transactions = []
    user_ids = [u["user_id"] for u in users]
    merchant_ids = [m["merchant_id"] for m in merchants]
    current_time = datetime.now()

    for _ in range(num_transactions):
        # Rentang waktu maksimal 5 detik terakhir agar selalu terdeteksi sebagai data baru
        t_date = current_time - timedelta(seconds=random.randint(0, 5))
        transactions.append(
            {
                "transaction_id": str(uuid.uuid4()),
                "user_id": random.choice(user_ids),
                "merchant_id": random.choice(merchant_ids),
                "amount": round(random.uniform(10000, 500000), 2),
                "status": random.choice(["SUCCESS", "FAILED", "PENDING"]),
                "transaction_date": t_date.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    # Injeksi Anomali 2 & 3: Nominal negatif & Orphan User ID (melanggar integritas referensial)
    if inject_anomalies:
        for _ in range(10):
            idx = random.randint(0, num_transactions - 1)
            transactions[idx]["amount"] = round(random.uniform(-50000, -10000), 2)
        for _ in range(15):
            idx = random.randint(0, num_transactions - 1)
            transactions[idx]["user_id"] = "orphan_user_id_999"

    df_transactions = pd.DataFrame(transactions)
    df_transactions.to_csv(data_dir / "raw_transactions.csv", index=False)

    print(f"[SUCCESS] Mock data berhasil dibuat di: {data_dir}")
    print(f"          Mode Anomali Aktif : {inject_anomalies}")
    print(
        f"          Total Baris        : {len(df_users)} users, "
        f"{len(df_merchants)} merchants, {len(df_transactions)} transactions"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate mock data untuk E-Wallet Data Quality Platform."
    )
    parser.add_argument(
        "--anomalies",
        action="store_true",
        help="Suntikkan data anomali secara sengaja untuk simulasi Data Quality",
    )
    args = parser.parse_args()
    generate_data(inject_anomalies=args.anomalies)