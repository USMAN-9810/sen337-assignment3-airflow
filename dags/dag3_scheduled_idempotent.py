"""DAG 3: Daily air quality summary (scheduled and idempotent).

Shows a cron schedule, a deliberate catchup choice, BashOperator, and
output file names that contain the logical date, so re-running a date
overwrites the same files instead of creating duplicates.
Flow:
    prepare_folder -> generate_daily_readings -> summarize_day -> report_file_size
"""
import csv
import random
from datetime import datetime
from pathlib import Path

from airflow import DAG

try:  # Airflow 3.x
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

BASE_DIR = Path(__file__).resolve().parent.parent / "output" / "air_quality_daily"

STATIONS = ["Clifton", "Korangi", "Gulshan", "Saddar", "North Nazimabad"]


def generate_daily_readings(ds):
    """ds is the logical date (YYYY-MM-DD). The file name contains it, and the data is
    seeded from it, so running the same date twice rewrites the same file with the same rows."""
    random.seed(ds)
    path = BASE_DIR / f"readings_{ds}.csv"
    with open(path, "w", newline="") as f:  # "w" overwrites: no duplicates
        writer = csv.writer(f)
        writer.writerow(["station", "pm25"])
        for station in STATIONS:
            writer.writerow([station, round(random.uniform(30, 180), 1)])
    print(f"Wrote {path}")


def summarize_day(ds):
    path = BASE_DIR / f"readings_{ds}.csv"
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    values = [float(r["pm25"]) for r in rows]
    worst = max(rows, key=lambda r: float(r["pm25"]))
    summary = BASE_DIR / f"summary_{ds}.txt"
    summary.write_text(
        f"Date: {ds}\n"
        f"Average PM2.5: {sum(values) / len(values):.1f}\n"
        f"Worst station: {worst['station']} ({worst['pm25']})\n"
    )
    print(summary.read_text())


with DAG(
    dag_id="air_quality_daily_scheduled",
    description="Daily 6 AM PM2.5 summary with date-stamped output files so reruns are idempotent",
    start_date=datetime(2026, 12, 1),
    schedule="0 6 * * *",  # every day at 06:00
    catchup=False,  # deliberate: see README
    tags=["sen337", "assignment3"],
) as dag:
    t_prepare = BashOperator(
        task_id="prepare_folder",
        bash_command='mkdir -p "$OUT_DIR"',
        env={"OUT_DIR": str(BASE_DIR)},
        append_env=True,
    )
    t_generate = PythonOperator(task_id="generate_daily_readings", python_callable=generate_daily_readings)
    t_summarize = PythonOperator(task_id="summarize_day", python_callable=summarize_day)
    t_size = BashOperator(
        task_id="report_file_size",
        bash_command='wc -c "$OUT_DIR/summary_{{ ds }}.txt"',
        env={"OUT_DIR": str(BASE_DIR)},
        append_env=True,
    )

    t_prepare >> t_generate >> t_summarize >> t_size