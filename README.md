# SEN 337 Assignment 3: Airflow DAGs

**Name:** M Sufiyan Aasim
**Enrollment:** 02-131222-019
**Course:** SEN 337 Introduction to MLOps, Bahria University Karachi, Fall 2026

All three DAGs work with solar panel data from small sites around Karachi. The data is generated inside the DAGs, so nothing has to be downloaded and every DAG finishes in a few seconds on a laptop CPU.

## The DAGs

### DAG 1: `solar_sites_fan_out_fan_in`
File: `dags/dag1_fan_out_fan_in.py`

`create_folders` runs first, then three site tasks (`process_gulshan_rooftop`, `process_dha_rooftop`, `process_korangi_factory`) run in parallel. Each one generates the hourly readings for its site, drops bad sensor values, and returns the daily energy in kWh. `combine_sites` joins the three branches and uses `trigger_rule="all_done"`, so it still runs if one site fails and lists that site as missing. `write_report` then saves the summary. **Concepts:** linear and parallel dependencies (fan-out and fan-in), a non-default trigger rule, and passing results between tasks with XCom.

### DAG 2: `solar_power_model_branching`
File: `dags/dag2_branching_pipeline.py`

A small ML pipeline that predicts panel power from irradiance. `ingest_readings` creates 200 sensor rows (some broken) and has `retries=2` and `retry_delay` of 10 seconds. `validate_readings` removes the bad rows, `train_model` fits a least squares line, and `evaluate_model` works out R² and MAE on the 20% test split. `choose_path` is a `BranchPythonOperator`: if R² is at least `R2_THRESHOLD` it goes to `promote_model` (copies the model to `production/`), otherwise it goes to `reject_model`. `log_outcome` joins both paths with `trigger_rule="none_failed_min_one_success"`, because one branch is always skipped. **Concepts:** branching, XCom (row counts, model coefficients, R², MAE and the chosen path), and retries.

### DAG 3: `daily_solar_generation_report`
File: `dags/dag3_scheduled_idempotent.py`

Runs every day at 8 PM Karachi time (`schedule="0 20 * * *"`), after the sun has set. A `BashOperator` makes the folders, a Python task generates that day's readings, another builds the report, and two more `BashOperator` tasks print the report and remove the raw file. The report is saved as `solar_report_<date>.csv`, and the data is seeded from the same date, so re-running a date overwrites the same file with the same numbers instead of creating a duplicate. **Concepts:** cron schedule, catchup, idempotency and `BashOperator`.

**Catchup choice:** `catchup=False` because this report only matters for the latest evening, and turning catchup on would make Airflow queue one run for every day since 1 December 2026 as soon as the DAG is unpaused.

## Setup

Tested with **Apache Airflow 3.4.1** on Python 3.13. Airflow needs Linux, macOS or WSL on Windows.

```bash
git clone https://github.com/SufiyanAasim/sen337-assignment3-airflow.git
cd sen337-assignment3-airflow

python3 -m venv venv
source venv/bin/activate

AIRFLOW_VERSION=3.4.1
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

Start Airflow:

```bash
export AIRFLOW_HOME="$(pwd)/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

Open http://localhost:8080. The login password is printed in the terminal (it is also saved inside `airflow_home/`). Unpause a DAG and press Trigger.

Output files go to a `solar_data/` folder next to the `dags/` folder. To put them somewhere else, set one variable before starting Airflow:

```bash
export SOLAR_DATA_DIR=/path/you/want
```

## Screenshots

**DAG 1 Graph view**
![DAG 1 graph](screenshots/dag1_graph.png)

**DAG 2 Graph view**
![DAG 2 graph](screenshots/dag2_graph.png)

**DAG 3 Graph view**
![DAG 3 graph](screenshots/dag3_graph.png)

**Successful run**
![Successful run](screenshots/successful_run.png)

## Things to try

| Change | Where | What you will see |
|---|---|---|
| `BROKEN_SITE = "dha_rooftop"` | DAG 1 | That site fails, `combine_sites` still runs because of `all_done` |
| `trigger_rule="all_success"` on `combine_sites` | DAG 1 | With a broken site, `combine_sites` becomes `upstream_failed` |
| `FAIL_FIRST_TRY = True` | DAG 2 | `ingest_readings` fails once, waits 10 s, then succeeds on try 2 |
| `R2_THRESHOLD = 0.99` | DAG 2 | The branch goes to `reject_model` instead of `promote_model` |
| `schedule="@hourly"` | DAG 3 | The next run time in the UI changes |
