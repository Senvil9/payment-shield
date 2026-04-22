import pandas as pd
from producer import make_event

#call make_event() 20 times and collect results into a list
rows = [make_event() for _ in range(500)]

# turn the list of dicts into a DataFrame
df = pd.DataFrame(rows)

#wrtie to excel
df.to_excel("sample_events.xlsx", index=False)

print(f"DONE. {len(df)} rows written to sample_events.xls")
print(df.head())

