# save as spark/check_bronze.py and run on your laptop
import pandas as pd

df = pd.read_parquet("data/bronze/payments/")
print(f"Total rows: {len(df)}")
print(f"Columns: {list(df.columns)}")
print(df.head(5).to_string())

# check fraud flags
flagged = df[df["is_fraud_flagged"] == True]
print(f"\nFlagged rows: {len(flagged)}")
print(flagged[["transaction_id","amount","merchant_id","fraud_rules_hit"]].head())
