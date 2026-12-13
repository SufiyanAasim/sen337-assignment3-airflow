import csv
import os
import random
from pathlib import Path

import pendulum

try:
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow import DAG
    from airflow.operators.python import PythonOperator

BASE_DIR = Path(os.getenv("SOLAR_DATA_DIR", Path(__file__).resolve().parent.parent / "solar_data"))
SITES_DIR = BASE_DIR / "sites"
REPORTS_DIR = BASE_DIR / "reports"

SITES = ["gulshan_rooftop", "dha_rooftop", "korangi_factory"]
BROKEN_SITE = None  # put a site name here to make that task fail


def create_folders():
    SITES_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Data folder: {BASE_DIR}")


def process_site(site):
    if site == BROKEN_SITE:
        raise RuntimeError(f"Inverter at {site} is not responding")

    rng = random.Random(site)
    rows = []
    for hour in range(6, 19):
        irradiance = max(0, 1000 * (1 - abs(hour - 12) / 6.5)) + rng.uniform(-40, 40)
        power = irradiance * 0.0048 + rng.uniform(-0.2, 0.2)
        if rng.random() < 0.15:
            power = -1
        rows.append((hour, round(irradiance, 1), round(power, 2)))

    clean = [row for row in rows if row[2] >= 0]
    energy = sum(row[2] for row in clean)
    peak = max(row[2] for row in clean)

    with open(SITES_DIR / f"{site}.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["hour", "irradiance", "power_kw"])
        writer.writerows(clean)

    print(f"{site}: {len(clean)}/{len(rows)} readings kept, {energy:.2f} kWh, peak {peak} kW")
    return {"site": site, "energy_kwh": round(energy, 2), "peak_kw": peak}


def combine_sites(ti):
    results, missing = [], []
    for site in SITES:
        data = ti.xcom_pull(task_ids=f"process_{site}")
        if data:
            results.append(data)
        else:
            missing.append(site)

    total = round(sum(r["energy_kwh"] for r in results), 2)
    best = max(results, key=lambda r: r["energy_kwh"])["site"] if results else "none"
    print(f"Sites received: {len(results)}, missing: {missing}")
    print(f"Total energy: {total} kWh, best site: {best}")
    return {"total_kwh": total, "best_site": best, "missing": missing}


def write_report(ti):
    summary = ti.xcom_pull(task_ids="combine_sites")
    report_path = REPORTS_DIR / "site_summary.txt"

    with open(report_path, "w") as f:
        f.write("Solar site summary\n")
        f.write(f"Total energy: {summary['total_kwh']} kWh\n")
        f.write(f"Best site: {summary['best_site']}\n")
        f.write(f"Missing sites: {', '.join(summary['missing']) or 'none'}\n")

    print(f"Report saved to {report_path}")


with DAG(
    dag_id="solar_sites_fan_out_fan_in",
    description="Processes three solar sites in parallel and joins them into one summary",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Karachi"),
    schedule=None,
    catchup=False,
    default_args={"owner": "sufiyan"},
    tags=["sen337", "solar"],
) as dag:

    create_folders_task = PythonOperator(
        task_id="create_folders",
        python_callable=create_folders,
    )

    site_tasks = [
        PythonOperator(
            task_id=f"process_{site}",
            python_callable=process_site,
            op_kwargs={"site": site},
        )
        for site in SITES
    ]

    combine_task = PythonOperator(
        task_id="combine_sites",
        python_callable=combine_sites,
        trigger_rule="all_done",
    )

    report_task = PythonOperator(
        task_id="write_report",
        python_callable=write_report,
    )

    create_folders_task >> site_tasks >> combine_task >> report_task
