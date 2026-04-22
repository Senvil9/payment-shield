from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.python import PythonOperator
from docker.types import Mount
from datetime import datetime, timedelta

# ── Default settings applied to every task ──────────────────────
default_args = {
    "owner":            "data-engineering",
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
}

# ── DAG definition ───────────────────────────────────────────────
with DAG(
    dag_id="bronze_to_silver",
    description="Hourly: read Bronze Parquet, clean, write Silver",
    default_args=default_args,
    schedule_interval="0 * * * *",           # every hour at :00 # type: ignore
    start_date=datetime(2024, 1, 1),
    catchup=False,                           # don't backfill old runs
    tags=["bronze", "silver", "hourly"]
) as dag:
    
    # Task 1: run the Spark job
    # {{ ds }} is an Airflow macro — it injects the run date
    # automatically as YYYY-MM-DD

     # ── Task 1: Silver → Gold (Spark) ────────────────────────────
    run_spark = DockerOperator(
    task_id="run_bronze_to_silver",
    # run command inside the spark-master container
    image="apache/spark:3.5.0",
    container_name=None,
    command=(
        "/opt/spark/bin/spark-submit "
        "--master spark://spark-master:7077 "
        "--conf spark.jars.ivy=/tmp/.ivy2 "
        "/opt/spark_jobs/bronze_to_silver.py "
        "{{ ds }}"
    ),
    #mount the same volumes spark-master uses
    mounts=[
        Mount(
            source="C:/Users/LENOVO/Desktop/paymentshield/spark",
            target="/opt/spark_jobs",
            type="bind"
        ),
        Mount(
            source="C:/Users/LENOVO/Desktop/paymentshield/data",
            target="/data",
            type="bind"
        ),
    ],
    mount_tmp_dir=False,
    network_mode="paymentshield_paymentflow",
    auto_remove=True,
    docker_url="unix://var/run/docker.sock",
)

    # Task 2: log completion
    def log_success(**context):
        print(f"Bronze->Silver complete for {context['ds']}")

    log_done = PythonOperator(
        task_id="log_success",
        python_callable=log_success
    )

    # Task order: spark first, then log
    run_spark >> log_done




    