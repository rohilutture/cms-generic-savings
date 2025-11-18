# analytics/simulator.py
import pandas as pd
from pathlib import Path

PROC = Path("data/processed")
FILE = sorted(PROC.glob("provider_generic_*.parquet"))[0]

TARGET_GENERIC_RATE = 0.85  # can swap to specialty/state medians later

df = pd.read_parquet(FILE)
df["unit_cost"] = df["avg_cost_per_30d_w"].fillna(df["avg_cost_per_30d"])
df["total_claims"] = df["total_claims"].fillna(0)

# Baseline
df["baseline_cost"] = df["total_30d_fills"] * df["unit_cost"]

# Simulated mix at target generic rate
df["target_generic_claims"] = (df["total_claims"] * TARGET_GENERIC_RATE).round()
df["target_brand_claims"]   = df["total_claims"] - df["target_generic_claims"]

# Estimate brand vs generic unit costs:
# Without per-brand unit costs from raw, we approximate:
# assume generic is fraction of baseline unit cost (conservative). Tune as needed.
GENERIC_DISCOUNT = 0.65
brand_uc   = df["unit_cost"]
generic_uc = df["unit_cost"] * GENERIC_DISCOUNT

df["target_cost"] = (df["target_brand_claims"] * brand_uc) + (df["target_generic_claims"] * generic_uc)
df["savings"] = (df["baseline_cost"] - df["target_cost"]).clip(lower=0)

# rollups
by_state = df.groupby("state", dropna=False)["savings"].sum().sort_values(ascending=False)
by_spec  = df.groupby("specialty", dropna=False)["savings"].sum().sort_values(ascending=False)
by_generic = df.groupby("generic_name", dropna=False)["savings"].sum().sort_values(ascending=False)

print("Top states (potential savings):")
print(by_state.head(10))
print("\nTop specialties:")
print(by_spec.head(10))
print("\nTop generics:")
print(by_generic.head(10))
