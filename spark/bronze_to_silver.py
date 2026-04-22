import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from datetime import datetime, timedelta

# ── Config ───────────────────────────────────────────────────────
BRONZE_PATH = "/data/bronze/payments"
SILVER_PATH = "/data/silver/payments"

# Valid ISO 4217 currency codes we accept
VALID_CURRENCIES = [
    "USD", "EUR", "GBP", "JPY", "AUD",
    "CAD", "SGD", "YUAN", "NPR"
]

# ── Get the processing date ───────────────────────────────────────
# Default to today. Later Airflow will pass this as an argument.
if len(sys.argv) > 1:
    processing_date = sys.argv[1]           #e.g. "2025-09-24"
else:
    processing_date = datetime.utcnow().strftime("%Y-%m-%d")

print(f"processing date: {processing_date}")

# ── Create Spark session ─────────────────────────────────────────
spark = SparkSession.builder \
    .appName("PaymentFlow-Bronze-to-Silver") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ════════════════════════════════════════════════════════════════
# STEP 1 — Read Bronze partition for this date
# ════════════════════════════════════════════════════════════════
bronze_partition = f"{BRONZE_PATH}/event_date={processing_date}"
print(f"Reading Bronze: {bronze_partition}")

df = spark.read.parquet(bronze_partition)
print(f"Bronze rows read: {df.count()}")

# ════════════════════════════════════════════════════════════════
# STEP 2 — Deduplicate on transaction_id
# Keep the first time we saw each transaction (lowest ingested_at)
# ════════════════════════════════════════════════════════════════
from pyspark.sql.window import Window

window = Window \
    .partitionBy("transaction_id") \
    .orderBy(F.col("ingested_at").asc())

df_deduped = df \
    .withColumn("row_num", F.row_number().over(window)) \
    .filter(F.col("row_num") == 1) \
    .drop("row_num")

dupes_removed = df.count() - df_deduped.count()
print(f"Duplicates removed: {dupes_removed}")

# ════════════════════════════════════════════════════════════════
# STEP 3 — Fix data types
# ════════════════════════════════════════════════════════════════

df_typed = df_deduped \
    .withColumn(
        # amount: DoubleType is imprecise for money
        #Decimal(18,4) means up to 18 digits, 4 after the decimal
        #e.g. 249.7500 - safe for financial calculations
        "amount",
        F.col("amount").cast(DecimalType(18, 4))
    ) \
    .withColumn(
        # ts_event came in as a string like "2025-09-24T09:45:31Z"
        # we parse it into a real TimestampType column
        "ts_event",
        F.to_timestamp(F.col("ts_event"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    )

# ════════════════════════════════════════════════════════════════
# STEP 4 — Standardise string fields
# ════════════════════════════════════════════════════════════════

df_clean = df_typed \
    .withColumn(
        # currency should be always be uppercase - "usd" becomes "USD"
        "currency",
        F.upper(F.trim(F.col("currency")))
    ) \
    .withColumn(
        "channel",
        F.upper(F.trim(F.col("channel")))
    ) \
    .withColumn(
        "auth_result",
        F.upper(F.trim(F.col("auth_result")))
    ) \
    .withColumn(
        # extract country from "New York, USA" -> "USA"
        "country",
        F.trim(F.split(F.col("location"), ",").getItem(1))
    )

# ════════════════════════════════════════════════════════════════
# STEP 5 — Validate currency codes
# ════════════════════════════════════════════════════════════════

valid_currency_list = F.array([F.lit(c) for c in VALID_CURRENCIES])

df_validated = df_clean \
    .withColumn(
        "is_valid_currency",
        F.array_contains(valid_currency_list, F.col("currency"))
    )

# ════════════════════════════════════════════════════════════════
# STEP 6 — Drop rows that are critically broken
# These cannot be fixed — move them to quarantine
# ════════════════════════════════════════════════════════════════

good_rows = df_validated.filter(
    (F.col("transaction_id").isNotNull()) &
    (F.col("card_hash").isNotNull()) &
    (F.col("amount").isNotNull()) &
    (F.col("amount") >= 0) &
    (F.col("ts_event").isNotNull()) &
    (F.col("is_valid_currency"))
)

quarantine_rows = df_validated.filter(
    (F.col("transaction_id").isNull()) |
    (F.col("card_hash").isNull()) |
    (F.col("amount").isNull()) |
    ((F.col("amount") < 0)) |
    (F.col("ts_event").isNull()) |
    (~F.col("is_valid_currency"))
)

print(f"Good rows:      {good_rows.count()}")
print(f"Quarantine rows:    {quarantine_rows.count()}")

# ════════════════════════════════════════════════════════════════
# STEP 7 — Add Silver metadata columns
# ════════════════════════════════════════════════════════════════

df_silver = good_rows \
    .withColumn("processing_date", F.lit(processing_date)) \
    .withColumn("processing_ts", F.current_timestamp())

# ════════════════════════════════════════════════════════════════
# STEP 8 — Write Silver Parquet
# ════════════════════════════════════════════════════════════════

silver_partition = f"{SILVER_PATH}/event_date={processing_date}"
print(f"Writing Silver:     {silver_partition}")

df_silver.write \
    .mode("overwrite") \
    .parquet(silver_partition)

print(f"Silver write complete. Rows written: {df_silver.count()}")

# ════════════════════════════════════════════════════════════════
# STEP 9 — Write quarantine if any bad rows exist
# ════════════════════════════════════════════════════════════════

if quarantine_rows.count() >0:
    quarantine_path =F"{SILVER_PATH}/_quarantine/event_date={processing_date}"
    print(f"Writing quarantine: {quarantine_path}")
    quarantine_rows.write.mode("overwrite").parquet(quarantine_path)

print("Bronze -> Silver Complete.")
spark.stop()