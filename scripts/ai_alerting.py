import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from google import genai

load_dotenv(override=True)

RUN_RESULTS_PATH = Path("dbt/target/run_results.json")


def parse_dbt_results(results_path: Path) -> dict:
    """Membaca dan merangkum hasil eksekusi dbt test dari run_results.json."""
    if not results_path.exists():
        raise FileNotFoundError(
            f"File {results_path} tidak ditemukan. Jalankan 'dbt test' terlebih dahulu."
        )

    with results_path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    results = data.get("results", [])
    total_tests = len(results)
    passed_tests = []
    failed_tests = []

    for item in results:
        status = item.get("status", "").lower()
        unique_id = item.get("unique_id", "unknown_test")
        test_name = unique_id.split(".")[-1]
        failures = item.get("failures", 0)
        message = item.get("message", "")
        exec_time = round(item.get("execution_time", 0.0), 2)

        record = {
            "test_name": test_name,
            "status": status.upper(),
            "failed_rows": failures,
            "message": message,
            "execution_time_sec": exec_time,
        }

        if status in ("fail", "error"):
            failed_tests.append(record)
        elif status == "pass":
            passed_tests.append(record)

    dq_score = round((len(passed_tests) / total_tests) * 100, 2) if total_tests > 0 else 100.0

    return {
        "generated_at": data.get("metadata", {}).get(
            "generated_at", datetime.now(timezone.utc).isoformat()
        ),
        "total_tests": total_tests,
        "passed_count": len(passed_tests),
        "failed_count": len(failed_tests),
        "dq_score": dq_score,
        "failed_details": failed_tests,
    }


def analyze_with_gemini(summary: dict) -> str:
    """Mengirim ringkasan kegagalan DQ ke Gemini API untuk Root Cause Analysis."""
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        return "[Peringatan] GEMINI_API_KEY belum diatur di .env. Analisis AI dilewati."

    primary_model = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite").strip()
    candidate_models = list(
        dict.fromkeys([primary_model, "gemini-2.5-flash-lite", "gemini-2.5-flash"])
    )

    prompt = f"""
Kamu adalah Senior Data Reliability Engineer di platform fintech e-wallet (seperti DANA).
Pipeline data harian baru saja menjalankan pengujian kualitas data (dbt test) pada lapisan Data Mart (Star Schema) dan menemukan kegagalan berikut:

Skor Kualitas Data: {summary['dq_score']}% ({summary['passed_count']}/{summary['total_tests']} tes lulus)
Detail Anomali Terdeteksi:
{json.dumps(summary['failed_details'], indent=2)}

Berikan analisis insiden operasional yang ringkas, tajam, dan siap dibaca tim engineering di Telegram dengan struktur berikut (gunakan teks biasa tanpa tanda bintang markdown ** atau _ agar aman di Telegram):
1. RINGKASAN INSIDEN: Jelaskan anomali apa saja yang terjadi dan jumlah baris terdampak.
2. AKAR MASALAH (ROOT CAUSE): Dugaan teknis penyebab munculnya data kotor tersebut di sistem hulu/ingesti.
3. DAMPAK BISNIS: Risiko terhadap laporan keuangan, saldo pengguna, atau kepatuhan KYC jika dibiarkan.
4. TINDAKAN MITIGASI: 2-3 langkah konkret perbaikan segera untuk Data Engineer.

Batasi jawaban maksimal 180 kata agar padat dan mudah dibaca di layar ponsel.
""".strip()

    client = (
        genai.Client(vertexai=True, api_key=api_key)
        if api_key.startswith("AQ.")
        else genai.Client(api_key=api_key)
    )
    last_error = None

    for model_name in candidate_models:
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
            )
            text = (response.text or "").replace("**", "").replace("##", "").strip()
            if text:
                return f"[Model: {model_name}]\n{text}"
        except Exception as e:
            last_error = e
            continue

    return (
        f"[Fallback Alert - Gemini API Error: {last_error}]\n"
        f"Ditemukan {summary['failed_count']} pengujian gagal. "
        f"Segera periksa tabel MART di Snowflake untuk anomali nominal transaksi, format email, atau integritas user_id."
    )


def send_telegram_alert(message: str) -> None:
    """Mengirim pesan notifikasi operasional ke Telegram Bot."""
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()

    if not bot_token or not chat_id:
        raise ValueError("TELEGRAM_BOT_TOKEN atau TELEGRAM_CHAT_ID belum diatur di .env.")

    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": message[:4000],
    }

    response = requests.post(url, json=payload, timeout=15)
    if not response.ok:
        raise RuntimeError(
            f"Gagal mengirim pesan Telegram ({response.status_code}): {response.text}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="AI Data Quality Observability & Telegram Alerter")
    parser.add_argument(
        "--notify-success",
        action="store_true",
        help="Tetap kirim notifikasi ke Telegram meskipun semua tes DQ lulus.",
    )
    args = parser.parse_args()

    print("[INFO] Membaca hasil pengujian dari dbt/target/run_results.json...")
    summary = parse_dbt_results(RUN_RESULTS_PATH)
    print(
        f"[INFO] Skor DQ: {summary['dq_score']}% | "
        f"PASS: {summary['passed_count']} | FAIL: {summary['failed_count']}"
    )

    if summary["failed_count"] == 0:
        print("[OK] Seluruh pengujian kualitas data LULUS.")
        if args.notify_success:
            msg = (
                "✅ E-WALLET DATA QUALITY REPORT: HEALTHY\n"
                f"Waktu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"Skor DQ: {summary['dq_score']}% ({summary['passed_count']}/{summary['total_tests']} tes lulus)\n"
                "Status: Tidak ada anomali terdeteksi pada lapisan MART."
            )
            send_telegram_alert(msg)
            print("[OK] Notifikasi status sehat terkirim ke Telegram.")
        sys.exit(0)

    print("[ALERT] Terdeteksi anomali data! Meminta analisis akar masalah ke Gemini API...")
    ai_analysis = analyze_with_gemini(summary)

    failed_list_str = "\n".join(
        f"- {f['test_name']} ({f['failed_rows']} baris bermasalah)"
        for f in summary["failed_details"]
    )

    alert_message = (
        "🚨 E-WALLET DATA QUALITY ALERT 🚨\n"
        f"Waktu: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"Skor DQ: {summary['dq_score']}% ({summary['passed_count']}/{summary['total_tests']} PASS, {summary['failed_count']} FAIL)\n\n"
        "📌 PENGUJIAN GAGAL:\n"
        f"{failed_list_str}\n\n"
        "🤖 ANALISIS AI (GEMINI):\n"
        f"{ai_analysis}"
    )

    print("\n" + "=" * 60)
    print(alert_message)
    print("=" * 60 + "\n")

    send_telegram_alert(alert_message)
    print("[OK] Alert AI berhasil dikirim ke Telegram!")


if __name__ == "__main__":
    main()