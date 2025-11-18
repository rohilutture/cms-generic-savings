import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from pathlib import Path

# ---- Load processed parquet ----
DATA = Path("data/processed/provider_generic_1023.parquet")  # or your cms_provider_generic_savings_2023.parquet
df = pd.read_parquet(DATA)

# ---- Basic sanity ----
print(df.head(3))
print("Rows:", len(df))

# Ensure numerics
for c in ["brand_claims","generic_claims","total_claims","total_cost","avg_cost_per_30d_w"]:
    if c in df.columns:
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0)

# ---- Aggregate per provider ----
prov = (
    df.groupby(["npi","state","specialty"], dropna=False)
      .agg(
          total_claims=("total_claims","sum"),
          brand_claims=("brand_claims","sum"),
          generic_claims=("generic_claims","sum"),
          total_cost=("total_cost","sum"),
          avg_cost_per_30d=("avg_cost_per_30d_w","mean")
      )
      .reset_index()
)

prov["brand_rate"]   = prov["brand_claims"] / prov["total_claims"].replace(0,np.nan)
prov["generic_rate"] = 1 - prov["brand_rate"]

# ---- Normalize sub-scores ----
# Generic: already 0–1 (higher is better)
prov["generic_score"] = prov["generic_rate"].clip(0,1)

# Cost: lower avg cost → higher score
cost_min, cost_max = prov["avg_cost_per_30d"].quantile([0.05, 0.95])
prov["cost_score"] = 1 - ((prov["avg_cost_per_30d"] - cost_min) / (cost_max - cost_min))
prov["cost_score"] = prov["cost_score"].clip(0,1)

# Volume: log-scaled
prov["volume_score"] = np.log1p(prov["total_claims"])
prov["volume_score"] = (prov["volume_score"] - prov["volume_score"].min()) / (prov["volume_score"].max() - prov["volume_score"].min())

# ---- Combine into Efficiency Index ----
prov["efficiency_index"] = (
    0.6*prov["generic_score"] +
    0.3*prov["cost_score"] +
    0.1*prov["volume_score"]
).round(4)

# ---- Rank ----
prov["rank"] = prov["efficiency_index"].rank(ascending=False)
prov = prov.sort_values("efficiency_index", ascending=False)

# ---- Summary ----
print(prov.describe()[["generic_score","cost_score","volume_score","efficiency_index"]])
print("Top 10 efficient providers:\n", prov.head(10)[["npi","state","specialty","efficiency_index"]])
print("Bottom 10 inefficient providers:\n", prov.tail(10)[["npi","state","specialty","efficiency_index"]])

# ---- Save ----
OUT = Path("data/processed/provider_efficiency_index.parquet")
prov.to_parquet(OUT, index=False)
print("Wrote:", OUT)


sns.set(style="whitegrid")

# Histogram
plt.figure(figsize=(8,5))
sns.histplot(prov["efficiency_index"], bins=40, color="#60a5fa")
plt.title("Distribution of Provider Efficiency Index")
plt.xlabel("Efficiency Index"); plt.ylabel("Providers")
plt.show()

# Scatter: total claims vs efficiency
plt.figure(figsize=(8,5))
sns.scatterplot(x="total_claims", y="efficiency_index", data=prov, alpha=0.5)
plt.xscale("log")
plt.title("Provider Efficiency vs Total Claims")
plt.xlabel("Total Claims (log scale)"); plt.ylabel("Efficiency Index")
plt.show()

# Boxplot by specialty (top 10 specialties by count)
top_specs = prov["specialty"].value_counts().head(10).index
plt.figure(figsize=(10,5))
sns.boxplot(x="specialty", y="efficiency_index", data=prov[prov["specialty"].isin(top_specs)])
plt.xticks(rotation=45, ha="right")
plt.title("Efficiency Distribution by Specialty")
plt.show()
