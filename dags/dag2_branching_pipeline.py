import csv
import json
import os
import random
import shutil
from datetime import timedelta
from pathlib import Path

import pendulum

try:
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
except ImportError:
    from airflow import DAG
    from airflow.operators.python import BranchPythonOperator, PythonOperator

BASE_DIR = Path(os.getenv("SOLAR_DATA_DIR", Path(__file__).resolve().parent.parent / "solar_data"))
MODEL_DIR = BASE_DIR / "model_pipeline"
RAW_FILE = MODEL_DIR / "raw_readings.csv"
CLEAN_FILE = MODEL_DIR / "clean_readings.csv"
CANDIDATE_FILE = MODEL_DIR / "candidate_model.json"
PRODUCTION_FILE = MODEL_DIR / "production" / "model.json"

R2_THRESHOLD = 0.85
SENSOR_NOISE = 0.25
FAIL_FIRST_TRY = False  # set True to see the retry in action


def read_rows(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def ingest_readings(ti):
    if FAIL_FIRST_TRY and ti.try_number == 1:
        raise ConnectionError("Sensor gateway timed out, Airflow will retry this task")

    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    rng = random.Random(42)
    rows = []
    for _ in range(200):
        irradiance = rng.uniform(100, 1050)
        panel_temp = rng.uniform(25, 60)
        power = 0.005 * irradiance - 0.01 * (panel_temp - 25) + rng.gauss(0, SENSOR_NOISE)
        rows.append([round(irradiance, 1), round(panel_temp, 1), round(power, 3)])

    for i in rng.sample(range(200), 14):
        if i % 2 == 0:
            rows[i][2] = ""
        else:
            rows[i][0] = 9999

    with open(RAW_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["irradiance", "panel_temp", "power_kw"])
        writer.writerows(rows)

    print(f"Ingested {len(rows)} readings into {RAW_FILE}")
    return len(rows)


def validate_readings(ti):
    good = []
    for row in read_rows(RAW_FILE):
        if row["power_kw"] == "":
            continue
        if not 0 <= float(row["irradiance"]) <= 1200:
            continue
        good.append(row)

    dropped = ti.xcom_pull(task_ids="ingest_readings") - len(good)
    if len(good) < 100:
        raise ValueError(f"Only {len(good)} valid rows, not enough to train")

    with open(CLEAN_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["irradiance", "panel_temp", "power_kw"])
        writer.writeheader()
        writer.writerows(good)

    ti.xcom_push(key="rows_dropped", value=dropped)
    print(f"Kept {len(good)} rows, dropped {dropped} bad rows")
    return len(good)


def train_model():
    rows = read_rows(CLEAN_FILE)
    train = rows[: int(len(rows) * 0.8)]
    x = [float(r["irradiance"]) for r in train]
    y = [float(r["power_kw"]) for r in train]

    n = len(x)
    numerator = n * sum(a * b for a, b in zip(x, y)) - sum(x) * sum(y)
    denominator = n * sum(a * a for a in x) - sum(x) ** 2
    slope = numerator / denominator
    intercept = (sum(y) - slope * sum(x)) / n

    model = {"slope": round(slope, 6), "intercept": round(intercept, 4), "trained_on": n}
    with open(CANDIDATE_FILE, "w") as f:
        json.dump(model, f, indent=2)

    print(f"Model: power = {model['slope']} * irradiance {model['intercept']:+}")
    return model


def evaluate_model(ti):
    model = ti.xcom_pull(task_ids="train_model")
    rows = read_rows(CLEAN_FILE)
    test = rows[int(len(rows) * 0.8):]

    actual = [float(r["power_kw"]) for r in test]
    predicted = [model["slope"] * float(r["irradiance"]) + model["intercept"] for r in test]

    mean = sum(actual) / len(actual)
    ss_res = sum((a - p) ** 2 for a, p in zip(actual, predicted))
    ss_tot = sum((a - mean) ** 2 for a in actual)
    r2 = round(1 - ss_res / ss_tot, 4)
    mae = round(sum(abs(a - p) for a, p in zip(actual, predicted)) / len(actual), 4)

    ti.xcom_push(key="mae", value=mae)
    print(f"Test rows: {len(test)}, R2 = {r2}, MAE = {mae} kW")
    return r2


def choose_path(ti):
    r2 = ti.xcom_pull(task_ids="evaluate_model")
    chosen = "promote_model" if r2 >= R2_THRESHOLD else "reject_model"
    ti.xcom_push(key="chosen_path", value=chosen)
    print(f"R2 = {r2}, threshold = {R2_THRESHOLD}, going to {chosen}")
    return chosen


def promote_model():
    PRODUCTION_FILE.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(CANDIDATE_FILE, PRODUCTION_FILE)
    print(f"Model copied to {PRODUCTION_FILE}")


def reject_model(ti):
    r2 = ti.xcom_pull(task_ids="evaluate_model")
    print(f"Model rejected with R2 = {r2}. Production model was not changed.")


def log_outcome(ti):
    chosen = ti.xcom_pull(task_ids="choose_path", key="chosen_path")
    r2 = ti.xcom_pull(task_ids="evaluate_model")
    mae = ti.xcom_pull(task_ids="evaluate_model", key="mae")
    print(f"Pipeline finished. Path taken: {chosen}, R2 = {r2}, MAE = {mae}")


with DAG(
    dag_id="solar_power_model_branching",
    description="Trains a solar power model and branches to promote or reject it",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Karachi"),
    schedule=None,
    catchup=False,
    default_args={"owner": "sufiyan"},
    tags=["sen337", "solar", "ml"],
) as dag:

    ingest = PythonOperator(
        task_id="ingest_readings",
        python_callable=ingest_readings,
        retries=2,
        retry_delay=timedelta(seconds=10),
    )

    validate = PythonOperator(task_id="validate_readings", python_callable=validate_readings)
    train = PythonOperator(task_id="train_model", python_callable=train_model)
    evaluate = PythonOperator(task_id="evaluate_model", python_callable=evaluate_model)
    branch = BranchPythonOperator(task_id="choose_path", python_callable=choose_path)
    promote = PythonOperator(task_id="promote_model", python_callable=promote_model)
    reject = PythonOperator(task_id="reject_model", python_callable=reject_model)

    outcome = PythonOperator(
        task_id="log_outcome",
        python_callable=log_outcome,
        trigger_rule="none_failed_min_one_success",
    )

    ingest >> validate >> train >> evaluate >> branch
    branch >> [promote, reject] >> outcome
