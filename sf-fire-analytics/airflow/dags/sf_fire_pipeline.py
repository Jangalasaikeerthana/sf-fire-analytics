from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import psycopg2
import csv
import logging

default_args = {
    "owner": "de_user",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,  # set to True and add email config for prod
}

DB_CONN = dict(host="postgres", dbname="sf_fire", user="de_user", password="de_pass")

CREATE_RAW_TABLE = """
CREATE TABLE IF NOT EXISTS raw.fire_incidents (
    incident_number       VARCHAR,
    call_type             VARCHAR,
    call_date             VARCHAR,
    received_dttm         VARCHAR,
    response_dttm         VARCHAR,
    on_scene_dttm         VARCHAR,
    available_dttm        VARCHAR,
    neighborhood_district VARCHAR,
    supervisor_district   VARCHAR,
    zipcode_of_incident   VARCHAR,
    battalion             VARCHAR,
    station_area          VARCHAR,
    unit_id               VARCHAR,
    unit_type             VARCHAR,
    final_priority        VARCHAR,
    final_call_type       VARCHAR,
    call_type_group       VARCHAR,
    latitude              FLOAT,
    longitude             FLOAT,
    loaded_at             TIMESTAMP DEFAULT NOW()
);
"""

def load_csv_to_postgres():
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()

    cur.execute(CREATE_RAW_TABLE)

    # Truncate for full reload (swap for incremental logic in production)
    cur.execute("TRUNCATE TABLE raw.fire_incidents;")
    logging.info("Truncated raw.fire_incidents")

    filepath = "/opt/airflow/data/sf_fire_raw.csv"
    rows_loaded = 0

    with open(filepath, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        batch = []
        for row in reader:
            batch.append((
                row.get("Incident Number"),
                row.get("Call Type"),
                row.get("Call Date"),
                row.get("Received DtTm"),
                row.get("Response DtTm"),
                row.get("On Scene DtTm"),
                row.get("Available DtTm"),
                row.get("Neighborhooods - Analysis Boundaries"),
                row.get("Supervisor District"),
                row.get("Zipcode of Incident"),
                row.get("Battalion"),
                row.get("Station Area"),
                row.get("Unit ID"),
                row.get("Unit Type"),
                row.get("Final Priority"),
                row.get("Final Call Type"),
                row.get("Call Type Group"),
                float(row["Latitude"]) if row.get("Latitude") else None,
                float(row["Longitude"]) if row.get("Longitude") else None,
            ))
            if len(batch) >= 5000:
                cur.executemany(
                    """INSERT INTO raw.fire_incidents (
                        incident_number, call_type, call_date,
                        received_dttm, response_dttm, on_scene_dttm, available_dttm,
                        neighborhood_district, supervisor_district, zipcode_of_incident,
                        battalion, station_area, unit_id, unit_type,
                        final_priority, final_call_type, call_type_group,
                        latitude, longitude
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    batch
                )
                rows_loaded += len(batch)
                batch = []

        if batch:
            cur.executemany(
                """INSERT INTO raw.fire_incidents (
                    incident_number, call_type, call_date,
                    received_dttm, response_dttm, on_scene_dttm, available_dttm,
                    neighborhood_district, supervisor_district, zipcode_of_incident,
                    battalion, station_area, unit_id, unit_type,
                    final_priority, final_call_type, call_type_group,
                    latitude, longitude
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                batch
            )
            rows_loaded += len(batch)

    conn.commit()
    cur.close()
    conn.close()
    logging.info(f"Loaded {rows_loaded} rows into raw.fire_incidents")


def check_row_count():
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM raw.fire_incidents;")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()
    logging.info(f"Row count check: {count} rows in raw.fire_incidents")
    if count < 1_000_000:
        raise ValueError(f"Data quality check failed: only {count} rows loaded, expected > 1M")


with DAG(
    dag_id="sf_fire_pipeline",
    default_args=default_args,
    description="Ingest SF fire incidents CSV → Postgres → dbt models",
    schedule_interval="0 6 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["sf-fire", "dbt", "postgres"],
) as dag:

    ingest = PythonOperator(
        task_id="load_csv_to_postgres",
        python_callable=load_csv_to_postgres,
    )

    quality_check = PythonOperator(
        task_id="check_row_count",
        python_callable=check_row_count,
    )

    run_dbt_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command="cd /opt/dbt && dbt run --select staging --profiles-dir . --target prod",
    )

    run_dbt_warehouse = BashOperator(
        task_id="dbt_run_warehouse",
        bash_command="cd /opt/dbt && dbt run --select dimensions facts --profiles-dir . --target prod",
    )

    run_dbt_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command="cd /opt/dbt && dbt run --select marts --profiles-dir . --target prod",
    )

    test_dbt = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt && dbt test --profiles-dir . --target prod",
    )

    # Pipeline order: ingest → quality check → staging → dims+facts → marts → test
    ingest >> quality_check >> run_dbt_staging >> run_dbt_warehouse >> run_dbt_marts >> test_dbt
