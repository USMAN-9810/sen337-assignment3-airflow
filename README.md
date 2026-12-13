# SEN 337 Assignment 3: Working Airflow DAGs

**Name:** USMAN HAMEED
**Enrollment number:** 02-131232-074
**Course:** SEN 337 Introduction to ML Ops, Bahria University Karachi, Fall 2026

Three small Apache Airflow DAGs built around one domain: **Karachi air quality (PM2.5)**.
All data is generated locally by the DAGs, so there are no downloads, accounts or paid services. Everything runs on CPU and each DAG finishes in well under 2 minutes.

## The DAGs

### DAG 1: `air_quality_fan_out_fan_in` (`dags/dag1_fan_out_fan_in.py`)
Generates a small CSV of hourly PM2.5 readings for five stations and cleans out bad rows. It then runs two analyses **in parallel** (station averages and the single worst reading). A final `write_report` task joins both using `trigger_rule="all_done"`, so the report is still written (and says what is missing) even if one analysis fails. The first task deletes files from earlier runs so old results never appear in a new report, and `max_active_runs=1` stops two runs overwriting each other's files.
Concepts: linear and parallel dependencies, fan-out and fan-in, non-default trigger rule.

### DAG 2: `air_quality_branching_pipeline` (`dags/dag2_branching_pipeline.py`)
Ingests training data, validates it, trains a small linear regression model (PM2.5 from temperature) and evaluates it. The evaluation returns the mean absolute error (MAE), which is passed to the next tasks through **XCom**. A `BranchPythonOperator` reads it and chooses `promote_model` (MAE below 12) or `reject_model`. `ingest_readings` has `retries=2` and `retry_delay=10s`. It also clears earlier promote/reject files, so results from different runs never conflict.
Concepts: branching, XCom, retries, trigger rule `none_failed_min_one_success` on the join task.

### DAG 3: `air_quality_daily_scheduled` (`dags/dag3_scheduled_idempotent.py`)
Runs every day at 06:00 UTC (11:00 Pakistan time) with the cron expression `0 6 * * *`. It creates a folder with a `BashOperator`, generates the day's readings, writes a summary, and prints the summary file size with a second `BashOperator`. Every output file name contains the logical date (for example `readings_2026-12-13.csv` and `summary_2026-12-13.txt`), and the data is seeded from that date, so re-running a date overwrites the same files instead of adding duplicates.
Concepts: cron schedule, catchup, idempotency, BashOperator, Jinja templating (`{{ ds }}`).

**Why `catchup=False`:** this DAG only reports the current day's air quality, so replaying every missed day since the start date would create old reports nobody needs.

## Setup

Tested with **Apache Airflow 3.1.5** and Python 3.12 (CPU only, no cloud). Airflow does not run natively on Windows, so on Windows use **WSL2 (Ubuntu)**. Linux and macOS work directly.

```bash
# 1. Clone the repository
git clone https://github.com/USMAN-9810/sen337-assignment3-airflow.git
cd sen337-assignment3-airflow

# 2. Create a virtual environment and install Airflow with the official constraints file
#    (use constraints-3.12.txt for Python 3.12, or 3.10 / 3.11 / 3.13 to match your Python)
python3 -m venv ~/airflow-venv
source ~/airflow-venv/bin/activate
pip install -r requirements.txt --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.5/constraints-3.12.txt"

# 3. Point Airflow at this repository's dags folder and start the scheduler and web UI
export AIRFLOW_HOME=~/airflow_home
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

`airflow standalone` starts the scheduler and the web UI and prints an `admin` username and password in the terminal. Open http://localhost:8080 and log in. The three `air_quality_...` DAGs appear in the DAG list. Click a DAG and press **Trigger** to run it.

Output files are written to an `output/` folder next to `dags/` (ignored by git). No passwords or tokens are stored in this repository.

## Screenshots

**DAG 1 graph**

![DAG 1 graph](screenshots/dag1_graph.png)

**DAG 2 graph**

![DAG 2 graph](screenshots/dag2_graph.png)

**DAG 3 graph**

![DAG 3 graph](screenshots/dag3_graph.png)

**Successful run: all three DAGs green**

![Successful run](screenshots/successful_run.png)

## Repository structure

```
sen337-assignment3-airflow/
├── dags/
│   ├── dag1_fan_out_fan_in.py
│   ├── dag2_branching_pipeline.py
│   └── dag3_scheduled_idempotent.py
├── screenshots/
│   ├── dag1_graph.png
│   ├── dag2_graph.png
│   ├── dag3_graph.png
│   └── successful_run.png
├── README.md
├── requirements.txt
└── .gitignore
```
