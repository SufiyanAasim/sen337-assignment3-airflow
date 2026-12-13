import csv
import os
import random
from pathlib import Path

import pendulum

try:
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

BASE_DIR = Path(os.getenv("SOLAR_DATA_DIR", Path(__file__).resolve().parent.parent / "solar_data"))
RAW_DIR = BASE_DIR / "daily" / "raw"
REPORT_DIR = BASE_DIR / "daily" / "reports"

# manual runs in Airflow 3 can have no logical date, so fall back to the trigger time
RUN_DATE = "{{ (dag_run.logical_date or dag_run.run_after) | ds }}"
BASH_ENV = {"RAW_DIR": str(RAW_DIR), "REPORT_DIR": str(REPORT_DIR), "RUN_DATE": RUN_DATE}


def generate_readings(run_date):
    rng = random.Random(run_date)
    cloud_cover = rng.uniform(0, 0.6)
    raw_file = RAW_DIR / f"readings_{run_date}.csv"

    with open(raw_file, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["hour", "power_kw"])
        for hour in range(24):
            sun = max(0, 1 - abs(hour - 12) / 6)
            power = 5 * sun * (1 - cloud_cover) + rng.uniform(0, 0.1) * sun
            writer.writerow([hour, round(power, 3)])

    print(f"Generated readings for {run_date} with cloud cover {cloud_cover:.0%}")


def build_daily_report(run_date):
    with open(RAW_DIR / f"readings_{run_date}.csv") as f:
        rows = list(csv.DictReader(f))

    power = [float(r["power_kw"]) for r in rows]
    energy = round(sum(power), 2)
    peak = max(power)
    peak_hour = rows[power.index(peak)]["hour"]
    sunny_hours = sum(1 for p in power if p > 0)

    report_file = REPORT_DIR / f"solar_report_{run_date}.csv"
    with open(report_file, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "energy_kwh", "peak_kw", "peak_hour", "sunny_hours"])
        writer.writerow([run_date, energy, peak, peak_hour, sunny_hours])

    print(f"{run_date}: {energy} kWh, peak {peak} kW at hour {peak_hour}. Saved to {report_file}")
    return energy


with DAG(
    dag_id="daily_solar_generation_report",
    description="Builds one solar generation report per day, safe to re-run for any date",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Karachi"),
    schedule="0 20 * * *",
    catchup=False,
    default_args={"owner": "sufiyan"},
    tags=["sen337", "solar", "scheduled"],
) as dag:

    prepare_folders = BashOperator(
        task_id="prepare_folders",
        bash_command='mkdir -p "$RAW_DIR" "$REPORT_DIR" && echo "Folders ready for $RUN_DATE"',
        env=BASH_ENV,
        append_env=True,
    )

    generate = PythonOperator(
        task_id="generate_readings",
        python_callable=generate_readings,
        op_kwargs={"run_date": RUN_DATE},
    )

    report = PythonOperator(
        task_id="build_daily_report",
        python_callable=build_daily_report,
        op_kwargs={"run_date": RUN_DATE},
    )

    verify_report = BashOperator(
        task_id="verify_report",
        bash_command=(
            'cat "$REPORT_DIR/solar_report_$RUN_DATE.csv" && '
            'echo "Reports for $RUN_DATE on disk: $(ls "$REPORT_DIR" | grep -c "$RUN_DATE")"'
        ),
        env=BASH_ENV,
        append_env=True,
    )

    clean_raw = BashOperator(
        task_id="clean_raw_file",
        bash_command='rm -f "$RAW_DIR/readings_$RUN_DATE.csv" && echo "Raw file removed"',
        env=BASH_ENV,
        append_env=True,
    )

    prepare_folders >> generate >> report >> verify_report >> clean_raw
