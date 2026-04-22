import subprocess
import sys
import os
from datetime import datetime

# ── Config ───────────────────────────────────────────────────────
PROCESSING_DATE = datetime.utcnow().strftime("%Y-%m-%d")

# override date from command line if provided
if len(sys.argv) > 1:
    PROCESSING_DATE = sys.argv[1]

print(f"""
╔══════════════════════════════════════════════════╗
║         PaymentFlow Pipeline Runner              ║
║         Processing date: {PROCESSING_DATE}       ║
╚══════════════════════════════════════════════════╝
""")


def run_step(step_name, command):
    """Run a step and print clear success or failure."""
    print(f"\n{'='*50}")
    print(f"STEP: {step_name}")
    print(f"{'='*50}")

    result = subprocess.run(
        command,
        shell=True,
        text=True,
        capture_output=True
    )

    if result.returncode == 0:
        print(f"✓ {step_name} PASSED")
        # print last 10 lines of output
        output_lines = result.stdout.strip().split("\n")
        for line in output_lines[-10:]:
            print(f"  {line}")
    else:
        print(f"✗ {step_name} FAILED")
        print(result.stdout[-2000:])
        print(result.stderr[-2000:])
        sys.exit(1)

    return result


# ════════════════════════════════════════════════════════════════
# STEP 1 — Check all containers are running
# ════════════════════════════════════════════════════════════════
run_step(
    "Check Docker containers",
    "docker compose ps"
)

# ════════════════════════════════════════════════════════════════
# STEP 2 — Check Kafka topics exist
# ════════════════════════════════════════════════════════════════
run_step(
    "Check Kafka topics",
    "docker exec kafka kafka-topics "
    "--bootstrap-server localhost:9092 --list"
)

# ════════════════════════════════════════════════════════════════
# STEP 3 — Check Bronze data exists for this date
# ════════════════════════════════════════════════════════════════
bronze_path = f"C:/Users/LENOVO/Desktop/paymentshield/data/bronze/payments/event_date={PROCESSING_DATE}"
if os.path.exists(bronze_path):
    files = os.listdir(bronze_path)
    print(f"\n✓ Bronze data found: {len(files)} parquet files")
else:
    print(f"\n✗ No Bronze data for {PROCESSING_DATE}")
    print("  Run the producer and streaming job first")
    sys.exit(1)

# ════════════════════════════════════════════════════════════════
# STEP 4 — Run Bronze → Silver
# ════════════════════════════════════════════════════════════════
run_step(
    "Spark: Bronze → Silver",
    f"docker exec spark-master "
    f"/opt/spark/bin/spark-submit "
    f"--master spark://spark-master:7077 "
    f"--conf spark.jars.ivy=/tmp/.ivy2 "
    f"/opt/spark_jobs/bronze_to_silver.py "
    f"{PROCESSING_DATE}"
)

# ════════════════════════════════════════════════════════════════
# STEP 5 — Verify Silver was written
# ════════════════════════════════════════════════════════════════
silver_path = f"C:/Users/LENOVO/Desktop/paymentshield/data/silver/payments/event_date={PROCESSING_DATE}"
if os.path.exists(silver_path):
    files = os.listdir(silver_path)
    print(f"\n✓ Silver data written: {len(files)} parquet files")
else:
    print(f"\n✗ Silver data missing at {silver_path}")
    sys.exit(1)

# ════════════════════════════════════════════════════════════════
# STEP 6 — Run Silver → Gold (Postgres)
# ════════════════════════════════════════════════════════════════
run_step(
    "Spark: Silver → Gold (Postgres)",
    f"docker exec spark-master "
    f"/opt/spark/bin/spark-submit "
    f"--master spark://spark-master:7077 "
    f"--conf spark.jars.ivy=/tmp/.ivy2 "
    f"--packages org.postgresql:postgresql:42.7.1 "
    f"/opt/spark_jobs/silver_to_gold.py "
    f"{PROCESSING_DATE}"
)

# ════════════════════════════════════════════════════════════════
# STEP 7 — Verify Postgres has data
# ════════════════════════════════════════════════════════════════
run_step(
    "Verify Postgres warehouse",
    'docker exec postgres psql -U postgres -d warehouse -c "'
    'SELECT COUNT(*) AS transactions FROM fact_transactions;'
    '"'
)

# ════════════════════════════════════════════════════════════════
# STEP 8 — Run dbt models
# ════════════════════════════════════════════════════════════════
run_step(
    "dbt run",
    "cd paymentflow_dbt && dbt run --profiles-dir ."
)

# ════════════════════════════════════════════════════════════════
# STEP 9 — Run dbt tests
# ════════════════════════════════════════════════════════════════
run_step(
    "dbt test",
    "cd paymentflow_dbt && dbt test --profiles-dir ."
)

# ════════════════════════════════════════════════════════════════
# STEP 10 — Export CSV reports
# ════════════════════════════════════════════════════════════════
import psycopg2
import csv

os.makedirs("data/reports", exist_ok=True)

print(f"\n{'='*50}")
print("STEP: Export CSV Reports")
print(f"{'='*50}")

conn = psycopg2.connect(
    host="localhost",
    dbname="warehouse",
    user="postgres",
    password="postgres"
)
cur = conn.cursor()

# settlement report
cur.execute(f"""
    SELECT settlement_date, merchant_id, currency,
           total_txns, approved_amount,
           fee_amount, net_settlement
    FROM warehouse.mart_settlement
    WHERE settlement_date = '{PROCESSING_DATE}'
    ORDER BY approved_amount DESC
""")
rows = cur.fetchall()
cols = [d[0] for d in cur.description]

settlement_path = f"data/reports/settlement_{PROCESSING_DATE}.csv"
with open(settlement_path, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(cols)
    writer.writerows(rows)
print(f"✓ Settlement report: {settlement_path} ({len(rows)} rows)")

# fraud alerts report
cur.execute(f"""
    SELECT transaction_id, ts_event, amount,
           currency, merchant_id, is_fraud_flagged
    FROM warehouse.mart_transactions
    WHERE txn_date = '{PROCESSING_DATE}'
    AND   is_fraud_flagged = TRUE
    ORDER BY amount DESC
""")
rows = cur.fetchall()
cols = [d[0] for d in cur.description]

fraud_path = f"data/reports/fraud_alerts_{PROCESSING_DATE}.csv"
with open(fraud_path, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(cols)
    writer.writerows(rows)
print(f"✓ Fraud alerts report: {fraud_path} ({len(rows)} rows)")

cur.close()
conn.close()

# ════════════════════════════════════════════════════════════════
# DONE
# ════════════════════════════════════════════════════════════════
print(f"""
╔══════════════════════════════════════════════════╗
║           Pipeline Complete!                     ║
╠══════════════════════════════════════════════════╣
║  Bronze    → data/bronze/payments/               ║
║  Silver    → data/silver/payments/               ║
║  Gold      → Postgres warehouse tables           ║
║  dbt       → mart_transactions, mart_settlement  ║
║  Reports   → data/reports/                       ║
╚══════════════════════════════════════════════════╝
""")