import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime

# ── Config ───────────────────────────────────────────────────────
SILVER_PATH = "/data/silver/payments"

# Postgres connection details
PG_URL = "jdbc:postgresql://postgres:5432/warehouse"
PG_USER = "postgres"
PG_PASS = "postgres"
PG_DRIVER = "org.postgresql.Driver"

# Helper: build JDBC options dict
def pg_opts(table):
    return {
        "url": PG_URL,
        "dbtable": table,
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }

# ── Processing date ──────────────────────────────────────────────
if len(sys.argv) > 1:
    processing_date = sys.argv[1]
else:
    processing_date = datetime.utcnow().strftime("%Y-%m-%d")

print(f"Processing date : {processing_date}")

# ── Spark session ────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("PaymentFlow-Silver-to-Gold") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ════════════════════════════════════════════════════════════════
# STEP 1 — Read Silver partition
# ════════════════════════════════════════════════════════════════
silver_path = f"{SILVER_PATH}/event_date={processing_date}"
print(f"Reading Silver: {silver_path}")

df = spark.read.parquet(silver_path)
print(f"Silver rows: {df.count()}")

# ════════════════════════════════════════════════════════════════
# STEP 2 — Load dim_date
# One row per date — we derive all date parts from event_date
# ════════════════════════════════════════════════════════════════
print("Loading dim_date...")

dim_date = df.select(
    F.to_date("ts_event").alias("full_date")
).distinct() \
 .withColumn(
    "date_key",
    F.date_format("full_date", "yyyyMMdd").cast("int")
) \
 .withColumn("year", F.year("full_date").cast("short")) \
 .withColumn("month", F.month("full_date").cast("short")) \
 .withColumn("month_name", F.date_format("full_date", "MMMM")) \
 .withColumn("quarter", F.quarter("full_date").cast("short")) \
 .withColumn("day_of_week", F.dayofweek("full_date").cast("short")) \
 .withColumn("day_name", F.date_format("full_date", "EEEE")) \
 .withColumn("is_weekend", F.dayofweek("full_date").isin([1, 7]))

# Read existing dim_date keys from Postgres
existing_dim_date = spark.read.jdbc(
    url=PG_URL,
    table="dim_date",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
).select("date_key")

# Keep only new dates not already in Postgres
new_dim_date = dim_date.join(
    existing_dim_date,
    on="date_key",
    how="left_anti"
)

new_dim_date_count = new_dim_date.count()
print(f"New dim_date rows to insert: {new_dim_date_count}")

if new_dim_date_count > 0:
    new_dim_date.write.jdbc(
        url=PG_URL,
        table="dim_date",
        mode="append",
        properties={
            "user": PG_USER,
            "password": PG_PASS,
            "driver": PG_DRIVER
        }
    )
    print(f"dim_date loaded: {new_dim_date_count} rows")
else:
    print("No new dim_date rows to insert.")

# ════════════════════════════════════════════════════════════════
# STEP 3 — Load dim_card
# One row per unique card_hash
# ════════════════════════════════════════════════════════════════
print("Loading dim_card....")

dim_card = df.groupBy("card_hash").agg(
    F.min(F.to_date("ts_event")).alias("first_seen"),
    F.max(F.to_date("ts_event")).alias("last_seen"),
).withColumn("risk_tier", F.lit("STANDARD"))

# Read existing card_hash values
existing_dim_card = spark.read.jdbc(
    url=PG_URL,
    table="dim_card",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
).select("card_hash")

new_dim_card = dim_card.join(
    existing_dim_card,
    on="card_hash",
    how="left_anti"
)

new_dim_card_count = new_dim_card.count()
print(f"New dim_card rows to insert: {new_dim_card_count}")

if new_dim_card_count > 0:
    new_dim_card.write.jdbc(
        url=PG_URL,
        table="dim_card",
        mode="append",
        properties={
            "user": PG_USER,
            "password": PG_PASS,
            "driver": PG_DRIVER
        }
    )
    print(f"dim_card loaded: {new_dim_card_count} rows")
else:
    print("No new dim_card rows to insert.")

# ════════════════════════════════════════════════════════════════
# STEP 4 — Load dim_merchant
# ════════════════════════════════════════════════════════════════
print("Loading dim_merchant...")

BLACKLISTED = ["M00001", "M00002", "M99999"]
blacklist = F.array([F.lit(m) for m in BLACKLISTED])

dim_merchant = df.groupBy("merchant_id").agg(
    F.first("mcc").alias("mcc")
).withColumn(
    "is_blacklisted",
    F.array_contains(blacklist, F.col("merchant_id"))
)

# Read existing merchant_id values
existing_dim_merchant = spark.read.jdbc(
    url=PG_URL,
    table="dim_merchant",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
).select("merchant_id")

new_dim_merchant = dim_merchant.join(
    existing_dim_merchant,
    on="merchant_id",
    how="left_anti"
)

new_dim_merchant_count = new_dim_merchant.count()
print(f"New dim_merchant rows to insert: {new_dim_merchant_count}")

if new_dim_merchant_count > 0:
    new_dim_merchant.write.jdbc(
        url=PG_URL,
        table="dim_merchant",
        mode="append",
        properties={
            "user": PG_USER,
            "password": PG_PASS,
            "driver": PG_DRIVER
        }
    )
    print(f"dim_merchant loaded: {new_dim_merchant_count} rows")
else:
    print("No new dim_merchant rows to insert.")

# ════════════════════════════════════════════════════════════════
# STEP 5 — Reload dim tables with surrogate keys
# ════════════════════════════════════════════════════════════════
print("Reloading dimension tables...")

pg_dim_date = spark.read.jdbc(
    PG_URL,
    "dim_date",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
).select("date_key", "full_date")

pg_dim_card = spark.read.jdbc(
    PG_URL,
    "dim_card",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
).select("card_key", "card_hash")

pg_dim_merchant = spark.read.jdbc(
    PG_URL,
    "dim_merchant",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
).select("merchant_key", "merchant_id")

# ════════════════════════════════════════════════════════════════
# STEP 6 — Load fact_transactions
# ════════════════════════════════════════════════════════════════
print("Loading fact_transactions....")

fact = df \
    .withColumn("full_date", F.to_date("ts_event")) \
    .join(pg_dim_date, on="full_date", how="inner") \
    .join(pg_dim_card, on="card_hash", how="inner") \
    .join(pg_dim_merchant, on="merchant_id", how="inner") \
    .select(
        "transaction_id",
        "date_key",
        "card_key",
        "merchant_key",
        "ts_event",
        "amount",
        "currency",
        "channel",
        "auth_result",
        "location",
        "country",
        "is_fraud_flagged",
        "processing_ts"
    )

# Avoid duplicate transaction_id loads
existing_fact_txn = spark.read.jdbc(
    url=PG_URL,
    table="fact_transactions",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
).select("transaction_id")

new_fact = fact.join(
    existing_fact_txn,
    on="transaction_id",
    how="left_anti"
)

new_fact_count = new_fact.count()
print(f"New fact_transactions rows to insert: {new_fact_count}")

if new_fact_count > 0:
    new_fact.write.jdbc(
        url=PG_URL,
        table="fact_transactions",
        mode="append",
        properties={
            "user": PG_USER,
            "password": PG_PASS,
            "driver": PG_DRIVER
        }
    )
    print(f"fact_transactions loaded: {new_fact_count} rows")
else:
    print("No new fact_transactions rows to insert.")

# ════════════════════════════════════════════════════════════════
# STEP 7 — Load fact_settlement_daily
# ════════════════════════════════════════════════════════════════
print("Loading fact_settlement_daily...")

settlement = df \
    .withColumn("full_date", F.to_date("ts_event")) \
    .join(pg_dim_date, on="full_date", how="left") \
    .join(pg_dim_merchant, on="merchant_id", how="left") \
    .groupBy("date_key", "merchant_key", "currency") \
    .agg(
        F.count("*").alias("total_txns"),
        F.sum(
            F.when(F.col("auth_result") == "APPROVED", 1).otherwise(0)
        ).alias("approved_count"),
        F.sum(
            F.when(F.col("auth_result") == "DECLINED", 1).otherwise(0)
        ).alias("declined_count"),
        F.sum("amount").alias("gross_amount"),
        F.sum(
            F.when(F.col("auth_result") == "APPROVED", F.col("amount"))
            .otherwise(0)
        ).alias("approved_amount")
    ) \
    .withColumn(
        "fee_amount",
        F.col("approved_amount") * F.lit(0.005)
    ) \
    .withColumn(
        "net_settlement",
        F.col("approved_amount") - F.col("fee_amount")
    )

settlement.write.jdbc(
    url=PG_URL,
    table="fact_settlement_daily",
    mode="append",
    properties={
        "user": PG_USER,
        "password": PG_PASS,
        "driver": PG_DRIVER
    }
)

print(f"fact_settlement_daily loaded: {settlement.count()} rows")

print("Silver -> Gold complete.")
spark.stop()