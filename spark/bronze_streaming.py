import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,StructField,
    StringType,DoubleType
)

# ── Config ──────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = "kafka:29092"         # inside Docker, use internal address
TOPIC_RAW = "payments.raw"
TOPIC_DEADLETTER = "payments.deadletter"
BRONZE_PATH = "/data/bronze/payments"
CHECKPOINT_PATH = "/data/bronze/_checkpoints"

# ── Step 1: Create Spark session ────────────────────────────────
spark = SparkSession.builder \
    .appName("PaymentFlow-Bronze") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")      # quieten noisy logs

print("Spark session created")

# ── Step 2: Define the schema we expect from Kafka ──────────────
# This is the shape of our payment JSON
payment_schema = StructType([
    StructField("transaction_id",   StringType()),
    StructField("ts_event",         StringType()),
    StructField("card_hash",      StringType()),
    StructField("merchant_id",    StringType()),
    StructField("amount",         DoubleType()),
    StructField("currency",       StringType()),
    StructField("mcc",            StringType()),
    StructField("channel",        StringType()),
    StructField("auth_result",    StringType()),
    StructField("location",       StringType()),
])

# ── Step 3: Read from Kafka ─────────────────────────────────────
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", TOPIC_RAW) \
    .option("startingOffests", "latest") \
    .load()

print("Connected to Kafka topic:", TOPIC_RAW)

# ── Step 4: Kafka gives us bytes — parse to columns ─────────────
# raw_stream has one column called "value" which is bytes
# we cast it to string then parse the JSON using our schema
parsed = raw_stream \
    .select(
        F.from_json(
            F.col("value").cast("string"),
            payment_schema
        ).alias("data")
    ) \
    .select("data.*")           # flatten -- each field becomes its own column

# ── Step 5: Split valid vs invalid rows ─────────────────────────
# A row is invalid if the key fields are null
# (this happens when JSON doesn't match our schema)
valid = parsed.filter(
    F.col("transaction_id").isNotNull() &
    F.col("amount").isNotNull() &
    F.col("card_hash").isNotNull()
)

invalid = parsed.filter(
    F.col("transaction_id").isNull() |
    F.col("amount").isNull() |
    F.col("card_hash").isNull()
)

# ── Step 6: Apply fraud rules to valid rows ──────────────────────
BLACKLISTED = ["M00001", "M00002", "M99999"]
blacklist   = F.array([F.lit(m) for m in BLACKLISTED])

# RULE 1: amount > 10,000
high_amount = F.when(
    F.col("amount") > 10000,
    F.lit("HIGH_AMOUNT")
)

# RULE 2:  merchant is blacklisted
blacklisted_merchant = F.when(
    F.array_contains(blacklist, F.col("merchant_id")),
    F.lit("BLACKLISTED_MERCHANT")
)

# Combine rules into one array column, remove nulls
flagged = valid \
    .withColumn("fraud_rules_hit",
                F.array_remove(
                    F.array(high_amount, blacklisted_merchant),
                    None
                )
    ) \
    .withColumn("is_fraud_flagged",
                F.size(F.col("fraud_rules_hit")) >0
    ) \
    .withColumn("event_date",
                F.to_date(F.col("ts_event"))
    ) \
    .withColumn("ingested_at",
                F.current_timestamp()
    )

# ── Step 7: Write valid+flagged events to Bronze (Parquet) ───────
bronze_query = flagged \
    .writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", BRONZE_PATH) \
    .option("checkpointLocation", CHECKPOINT_PATH + "/bronze") \
    .partitionBy("event_date") \
    .trigger(processingTime="30 seconds") \
    .start()

print("Bronze writer started ->", BRONZE_PATH)

# ── Step 8: Route invalid rows to dead letter topic ──────────────
deadletter_query = invalid \
    .select(
        F.col("transaction_id").cast("string").alias("key"),
        F.lit("INVALID_SCHEMA").alias("value")
    ) \
    .writeStream \
    .outputMode("append") \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("topic", TOPIC_DEADLETTER) \
    .option("checkpointLocation", CHECKPOINT_PATH + "/deadletter") \
    .trigger(processingTime="30 seconds") \
    .start()

print("Dead letter writer started ->", TOPIC_DEADLETTER)

# ── Step 9: Keep the job running until manually stopped ──────────
print("\nStreaming running. Ctrl+C to stop.\n")
spark.streams.awaitAnyTermination()
