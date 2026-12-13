"""DAG 1: Karachi air quality, fan-out and fan-in.

Shows linear + parallel dependencies and a non-default trigger rule.
Flow:
    start -> generate_readings -> clean_readings -> (daily_average, worst_station) -> write_report
"""
import csv
import random
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from airflow import DAG

try:  # Airflow 3.x
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.python import PythonOperator

# One base path, relative to the dags folder (no machine-specific paths).
# Output goes to <dags folder>/../output/air_quality_fan
BASE_DIR = Path(__file__).resolve().parent.parent / "output" / "air_quality_fan"

RAW_FILE = BASE_DIR / "readings_raw.csv"
CLEAN_FILE = BASE_DIR / "readings_clean.csv"
AVERAGE_FILE = BASE_DIR / "daily_average.txt"
WORST_FILE = BASE_DIR / "worst_station.txt"
REPORT_FILE = BASE_DIR / "air_quality_report.txt"

STATIONS = ["Clifton", "Korangi", "Gulshan", "Saddar", "North Nazimabad"]


def start():
    """Create the output folder and delete files from earlier runs, so an old
    result can never show up in a new report."""
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    for old_file in [RAW_FILE, CLEAN_FILE, AVERAGE_FILE, WORST_FILE, REPORT_FILE]:
        old_file.unlink(missing_ok=True)
    print(f"Output folder ready: {BASE_DIR}")


def generate_readings():
    """Create a small fake CSV of PM2.5 readings. Two rows are dirty on purpose."""
    random.seed(337)
    with open(RAW_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["station", "hour", "pm25"])
        for station in STATIONS:
            base = random.randint(40, 120)
            for hour in range(24):
                writer.writerow([station, hour, round(base + random.uniform(-20, 40), 1)])
        writer.writerow(["Clifton", 25, 55.0])      # invalid hour
        writer.writerow(["Saddar", 10, -999.0])     # sensor error value
    print(f"Wrote raw readings to {RAW_FILE}")


def clean_readings():
    """Drop rows with an invalid hour or an impossible PM2.5 value."""
    with open(RAW_FILE, newline="") as f:
        rows = list(csv.DictReader(f))
    good = [r for r in rows if 0 <= int(r["hour"]) <= 23 and float(r["pm25"]) >= 0]
    with open(CLEAN_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["station", "hour", "pm25"])
        writer.writeheader()
        writer.writerows(good)
    print(f"Kept {len(good)} of {len(rows)} rows")


def _load_clean():
    with open(CLEAN_FILE, newline="") as f:
        return list(csv.DictReader(f))


def daily_average():
    """Branch A: average PM2.5 per station."""
    totals = defaultdict(list)
    for r in _load_clean():
        totals[r["station"]].append(float(r["pm25"]))
    lines = [f"{s}: {sum(v) / len(v):.1f}" for s, v in sorted(totals.items())]
    AVERAGE_FILE.write_text("\n".join(lines) + "\n")
    print(AVERAGE_FILE.read_text())


def worst_station():
    """Branch B: the single worst reading of the day."""
    worst = max(_load_clean(), key=lambda r: float(r["pm25"]))
    WORST_FILE.write_text(f"{worst['station']} at hour {worst['hour']}: {worst['pm25']} ug/m3\n")
    print(WORST_FILE.read_text())


def write_report():
    """Join point. Runs even if one branch failed and says what is missing."""
    parts = ["KARACHI AIR QUALITY REPORT", "=========================="]
    for label, path in [("Station averages", AVERAGE_FILE), ("Worst reading", WORST_FILE)]:
        if path.exists():
            parts.append(f"{label}:\n{path.read_text().strip()}")
        else:
            parts.append(f"{label}: not available (upstream task failed)")
    REPORT_FILE.write_text("\n\n".join(parts) + "\n")
    print(REPORT_FILE.read_text())


with DAG(
    dag_id="air_quality_fan_out_fan_in",
    description="Cleans Karachi PM2.5 readings, runs two analyses in parallel, joins them into one report",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,  # runs share fixed output files, so never run two at once
    tags=["sen337", "assignment3"],
) as dag:
    t_start = PythonOperator(task_id="start", python_callable=start)
    t_generate = PythonOperator(task_id="generate_readings", python_callable=generate_readings)
    t_clean = PythonOperator(task_id="clean_readings", python_callable=clean_readings)
    t_average = PythonOperator(task_id="daily_average", python_callable=daily_average)
    t_worst = PythonOperator(task_id="worst_station", python_callable=worst_station)
    t_report = PythonOperator(
        task_id="write_report",
        python_callable=write_report,
        trigger_rule="all_done",  # non-default: runs once both analyses finish, pass or fail
    )

    # linear part, fan-out to two parallel tasks, fan-in to the report
    t_start >> t_generate >> t_clean
    t_clean >> [t_average, t_worst]
    [t_average, t_worst] >> t_report