"""DAG 2: Air quality model with a promote/reject branch.

Shows branching, XCom and retries.
Flow:
    ingest_readings -> validate_readings -> train_model -> evaluate_model -> choose_path
        choose_path -> promote_model | reject_model -> finish
"""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG

try:  # Airflow 3.x
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.empty import EmptyOperator
    from airflow.operators.python import BranchPythonOperator, PythonOperator

BASE_DIR = Path(__file__).resolve().parent.parent / "output" / "air_quality_model"

DATA_FILE = BASE_DIR / "training_data.csv"
MODEL_FILE = BASE_DIR / "model.json"
PROMOTED_FILE = BASE_DIR / "promoted_model.json"
REJECTED_FILE = BASE_DIR / "rejected_note.txt"

# Promote the model only if its mean absolute error (ug/m3) is below this value.
MAE_THRESHOLD = 12.0


def ingest_readings():
    """Create fake training data: PM2.5 depends on temperature, plus noise.

    This task is the one with retries (set on the task below). It also removes the
    results of any earlier run, so old promote/reject files never contradict this run.
    """
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    PROMOTED_FILE.unlink(missing_ok=True)
    REJECTED_FILE.unlink(missing_ok=True)
    random.seed(2026)
    with open(DATA_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["temperature", "pm25"])
        for _ in range(200):
            temp = random.uniform(15, 40)
            writer.writerow([round(temp, 1), round(20 + 2.5 * temp + random.gauss(0, 10), 1)])
    print(f"Ingested 200 rows into {DATA_FILE}")


def _load():
    with open(DATA_FILE, newline="") as f:
        return [(float(r["temperature"]), float(r["pm25"])) for r in csv.DictReader(f)]


def validate_readings():
    rows = _load()
    if len(rows) < 200:  # 150 rows to train + 50 rows to test
        raise ValueError(f"Too few rows: {len(rows)}")
    if any(pm < 0 for _, pm in rows):
        raise ValueError("Negative PM2.5 value found")
    print(f"Validation passed for {len(rows)} rows")


def train_model():
    """Fit pm25 = a * temperature + b with least squares on the first 150 rows."""
    train = _load()[:150]
    n = len(train)
    mean_x = sum(x for x, _ in train) / n
    mean_y = sum(y for _, y in train) / n
    a = sum((x - mean_x) * (y - mean_y) for x, y in train) / sum((x - mean_x) ** 2 for x, _ in train)
    b = mean_y - a * mean_x
    MODEL_FILE.write_text(json.dumps({"slope": a, "intercept": b}))
    print(f"Model trained: pm25 = {a:.2f} * temperature + {b:.2f}")


def evaluate_model():
    """Score the model on the last 50 rows. The return value is pushed to XCom."""
    model = json.loads(MODEL_FILE.read_text())
    test = _load()[150:]
    mae = sum(abs(model["slope"] * x + model["intercept"] - y) for x, y in test) / len(test)
    print(f"MAE on test rows: {mae:.2f}")
    return mae  # returned value becomes the XCom "return_value" (not rounded, so the branch is exact)


def choose_path(ti):
    """Read the MAE from XCom and pick the next task_id."""
    mae = ti.xcom_pull(task_ids="evaluate_model")
    print(f"MAE from XCom: {mae:.2f} (threshold {MAE_THRESHOLD})")
    return "promote_model" if mae < MAE_THRESHOLD else "reject_model"


def promote_model(ti):
    mae = ti.xcom_pull(task_ids="evaluate_model")
    PROMOTED_FILE.write_text(MODEL_FILE.read_text())
    print(f"Model promoted (MAE {mae:.2f})")


def reject_model(ti):
    mae = ti.xcom_pull(task_ids="evaluate_model")
    REJECTED_FILE.write_text(f"Model rejected: MAE {mae:.2f} is not below {MAE_THRESHOLD}\n")
    print(REJECTED_FILE.read_text())


with DAG(
    dag_id="air_quality_branching_pipeline",
    description="Trains a small PM2.5 model, evaluates it and branches to promote or reject it",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,  # runs share fixed output files, so never run two at once
    tags=["sen337", "assignment3"],
) as dag:
    t_ingest = PythonOperator(
        task_id="ingest_readings",
        python_callable=ingest_readings,
        retries=2,
        retry_delay=timedelta(seconds=10),
    )
    t_validate = PythonOperator(task_id="validate_readings", python_callable=validate_readings)
    t_train = PythonOperator(task_id="train_model", python_callable=train_model)
    t_evaluate = PythonOperator(task_id="evaluate_model", python_callable=evaluate_model)
    t_branch = BranchPythonOperator(task_id="choose_path", python_callable=choose_path)
    t_promote = PythonOperator(task_id="promote_model", python_callable=promote_model)
    t_reject = PythonOperator(task_id="reject_model", python_callable=reject_model)
    t_finish = EmptyOperator(
        task_id="finish",
        trigger_rule="none_failed_min_one_success",  # one branch is skipped, so default would skip this too
    )

    t_ingest >> t_validate >> t_train >> t_evaluate >> t_branch
    t_branch >> [t_promote, t_reject]
    [t_promote, t_reject] >> t_finish