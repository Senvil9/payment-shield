#!/usr/bin/env python3
"""
Simple as possible
no classes, no fancy config, just a function that generates one event and a loop that calls
"""

import json
import time
import random
import hashlib
from datetime import datetime, timezone
from kafka import KafkaProducer

# ── Config ──────────────────────────────────────────
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC           = "payments.raw"

# ── Fixed lists to pick from randomly ───────────────
CURRENCIES  = ["USD", "NPR", "EUR", "CNY", "GBP"]
CHANNELS    = ["POS", "ONLINE", "ATM", "MOBILE"]
AUTH_RESULTS =["APPROVED", "APPROVED", "APPROVED", "DECLINED"] # high chance of approve rate
LOCATIONS   = [
    "Kathmandu, Nepal",
    "Chicago, USA",
    "London, UK",
    "Beijing, China",
    "Sydney, Australia"
]
MERCHANT_IDS = [f"M{str(i).zfill(5)}" for i in range(1,20)]

# ── A small pool of fake card hashes ────────────────
# hashlib just gives us a realistic-looking hash string
CARD_HASES = [
    hashlib.sha256(f"card_{i}".encode()).hexdigest()[:16]
    for i in range(10)
]


def make_event():
    """Build one fake payment event as a python dict."""
    return{
        "transaction_id": f"TXN{random.randint(100000000, 999999999)}",
        "ts_event":       datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "card_hash":      random.choice(CARD_HASES),
        "merchant_id":    random.choice(MERCHANT_IDS),\
        "amount":         round(random.uniform(1.0, 500.0), 2),
        "currency":       random.choice(CURRENCIES),
        "mcc":            random.choice(["5411", "5812", "4111", "7011"]),
        "channel":        random.choice(CHANNELS),
        "auth_result":    random.choice(AUTH_RESULTS),
        "location":       random.choice(LOCATIONS)
    }

def main():
    print(f"Connecting to Kafka at {KAFKA_BOOTSTRAP}....fuck")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        # converts our python dict -> JSON string -> bytes
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        #uses card_hash as the partition key
        key_serializer=lambda k: k.encode("utf-8"),
    )

    print("Connected. Sending events. Press Ctrl + c to stop.\n")

    sent = 0
    while True:
        event = make_event()

        producer.send(
            TOPIC,
            key=event["card_hash"],  # same card -> same partition
            value=event          # ← must be the dict, not a string
        )

        sent += 1
        print(f"[{sent}] Sent: {event['transaction_id']} | "
              f"{event['amount']} {event['currency']} | "
              f"{event['auth_result']}")
        
        time.sleep(0.1)  # 10 event per second


if __name__ == "__main__":
    main()


