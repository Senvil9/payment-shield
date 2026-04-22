from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from docker.types import Mount
from datetime import datetime, timedelta
import psycopg2
import os
import csv

default_args = {
    "owner":            "data-engineering",
    "retries":          3,
    "retry_delay":      timedelta(minutes=10),
}

MOUNTS =[
    Mount(source="paymentflow_data", target="/data", type="volume"),
]
NETWORK = "paymentflow_paymentflow"
DOCKER_URL = "unix://var/run/docker.sock"

with DAG(
    dag_id="daily_pipeline",
    description="Daily: Silver→Gold, dbt run+test, export CSVs",
    default_args=default_args,
    schedule_interval="0 2 * * *",   # every day at 2am UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["silver", "gold", "dbt", "daily"],
) as dag:
    
     # ── Task 1: Silver → Gold (Spark) ────────────────────────────
    silver_to_gold = DockerOperator(
        task_id="silver_to_gold",
        image="apache/spark:3.5.0",
        container_name="airflow_silver_to_gold_{{ ds_nodash }}",
        command=(
            "/opt/spark/bin/spark-submit "
            "--master spark://spark-master:7077 "
            "--conf spark.jars.ivy=/tmp/.ivy2 "
            "--packages org.postgresql:postgresql:42.7.1 "
            "/opt/spark_jobs/silver_to_gold.py "
            "{{ ds }}"
        ),
        mounts=MOUNTS,
        mount_tmp_dir=False,
        network_mode=NETWORK,
        auto_remove=True,
        docker_url=DOCKER_URL,
    )
    
    # ── Task 2: dbt run (build models) ──────────────────────────
    dbt_run = DockerOperator(
        task_id="dbt_run",
        image="ghcr.io/dbt-labs/dbt-postgres:1.8.0",
        container_name="airflow_dbt_run_{{ ds_nodash }}",
        command="dbt run --profiles-dir /dbt --project-dir /dbt",
        mounts=[
            Mount(
                source="paymentflow_paymentflow_dbt",
                target="/dbt",
                type="bind"
            ),
        ],
        mount_tmp_dir=False,
        network_mode=NETWORK,
        auto_remove=True,
        docker_url=DOCKER_URL,
    )

    # ── Task 3: dbt test (validate data quality) ─────────────────
    dbt_test = DockerOperator(
        task_id="dbt_test",
        image="ghcr.io/dbt-labs/dbt-postgres:1.8.0",
        container_name="airflow_dbt_test_{{ ds_nodash }}",
        command="dbt test --profiles-dir /dbt --project-dir /dbt",
        mounts=[
            Mount(
                source="paymentflow_paymentflow_dbt",
                target="/dbt",
                type="bind"
            ),
        ],
        mount_tmp_dir=False,
        network_mode=NETWORK,
        auto_remove=True,
        docker_url=DOCKER_URL,
    )
    # ── Task 4: Export settlement CSV ────────────────────────────
    def export_settlement(**context):
        run_date = context["ds"]
        os.makedirs("/data/reports", exist_ok=True)
        out_path = f"/data/reports/settlement_{run_date}.csv"

        conn = psycopg2.connect(
            host="postgres", dbname="warehouse",
            user="postgres", password="postgres"
        )
        cur = conn.cursor()
        cur.execute(f"""
            SELECT settlement_date, merchant_id, currency,
                   total_txns, approved_amount,
                   fee_amount, net_settlement, approval_rate_pct
            FROM warehouse.mart_settlement
            WHERE settlement_date = '{run_date}'
            ORDER BY gross_amount DESC
        """)

        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description]
        cur.close()
        conn.close()

        with open(out_path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(cols)
            writer.writerows(rows)
        
        print(f"Settlement report written: {out_path} ({len(rows)} rows)")

    export_settlement_csv = PythonOperator(
        task_id="export_settlement_csv",
        python_callable=export_settlement,
    )

    # ── Task 5: Export fraud alerts CSV ──────────────────────────
    def export_fraud(**context):
        run_date = context["ds"]
        os.makedirs("/data/reports", exist_ok=True)
        out_path = f"/data/reports/fraud_alerts_{run_date}.csv"

        conn = psycopg2.connect(
            host="postgres", dbname="warehouse",
            user="postgres", password="postgres"
        )
        cur = conn.cursor()
        cur.execute(f"""
            SELECT transaction_id, ts_event, amount, currency,
                   channel, location, card_hash,
                   merchant_id, is_fraud_flagged
            FROM warehouse.mart_transactions
            WHERE txn_date = '{run_date}'
            AND   is_fraud_flagged = TRUE
            ORDER BY amount DESC
        """)

        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description]
        cur.close()
        conn.close()

        with open(out_path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(cols)
            writer.writerows(rows)
        
        print(f"Fraud alerts written: {out_path} ({len(rows)} rows)")

    export_fraud_csv = PythonOperator(
        task_id="export_fraud_csv",
        python_callable=export_fraud,
    )

    # ── Task order ───────────────────────────────────────────────
    # Silver→Gold must finish before dbt runs
    # dbt run must pass before dbt test
    # exports run after tests pass
    silver_to_gold >> dbt_run >> dbt_test >> [export_settlement_csv, export_fraud_csv]