# save as spark/check_silver.py
import pandas as pd

df = pd.read_parquet("data/silver/payments/")

print(f"Total rows: {len(df)}")
print(f"\nColumn types:\n{df.dtypes}")
print(f"\nSample rows:")
print(df[["transaction_id","amount","currency","auth_result","country","is_fraud_flagged"]].head(10).to_string())

# confirm no duplicates
dupes = df[df.duplicated("transaction_id")]
print(f"\nDuplicate transaction_ids: {len(dupes)}")

# confirm currency is always uppercase
bad_currency = df[~df["currency"].isin(["USD","EUR","GBP","JPY","CNY","CAD","SGD","CHF","INR","NPR"])]
print(f"Invalid currencies: {len(bad_currency)}")