# etl/transform.py
import sys, math
from pathlib import Path
import pandas as pd

RAW = Path("data/raw")
OUT = Path("data/processed")
OUT.mkdir(parents=True, exist_ok=True)

def sdiv(a, b):
    try:
        a = float(a); b = float(b)
        return a / b if b else None
    except Exception:
        return None

def normalize_chunk(df):
    # rename to canonical
    ren = {
        "Prscrbr_NPI": "npi",
        "Prscrbr_Last_Org_Name": "last_name",
        "Prscrbr_First_Name": "first_name",
        "Prscrbr_City": "city",
        "Prscrbr_State_Abrvtn": "state",
        "Prscrbr_Type": "specialty",
        "Brnd_Name": "brand_name",
        "Gnrc_Name": "generic_name",
        "Tot_Clms": "claims",
        "Tot_30day_Fills": "fills_30d",
        "Tot_Day_Suply": "days_supply",
        "Tot_Drug_Cst": "drug_cost",
        "Tot_Benes": "beneficiaries"
    }
    keep = [c for c in df.columns if c in ren]
    df = df[keep].rename(columns=ren).copy()

    # basic hygiene
    df["npi"] = df["npi"].astype(str).str.strip()
    for c in ("state","city","specialty","brand_name","generic_name","last_name","first_name"):
        if c in df.columns:
            df[c] = df[c].astype(str).str.strip()

    for c in ("claims","fills_30d","days_supply","drug_cost","beneficiaries"):
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")

    # brand flag
    df["is_brand"] = (df["brand_name"].fillna("") != df["generic_name"].fillna("")).astype(int)
    return df

def process_file(csv_path):
    print("Processing:", csv_path.name)
    chunks = []
    for chunk in pd.read_csv(csv_path, chunksize=1_000_000, dtype=str, low_memory=False):
        chunk = normalize_chunk(chunk)

        # roll up to provider + generic (brand vs generic split)
        g = chunk.groupby(["npi","state","city","specialty","generic_name"], dropna=False).agg(
            total_claims=("claims","sum"),
            total_cost=("drug_cost","sum"),
            total_30d_fills=("fills_30d","sum"),
            total_days_supply=("days_supply","sum"),
            brand_claims = ("is_brand","sum")
        ).reset_index()
        g["generic_claims"] = g["total_claims"] - g["brand_claims"]

        # average unit costs (per standardized 30-day fill; fallback to claim-based)
        g["avg_cost_per_30d"] = g.apply(
            lambda r: sdiv(r["total_cost"], r["total_30d_fills"]) or sdiv(r["total_cost"], r["total_claims"]),
            axis=1
        )
        g["brand_rate"] = g.apply(
            lambda r: sdiv(r["brand_claims"], r["total_claims"]), axis=1
        )
        g["generic_rate"] = g.apply(
            lambda r: sdiv(r["generic_claims"], r["total_claims"]), axis=1
        )
        chunks.append(g)

    if not chunks:
        print("No data.")
        return None

    df = pd.concat(chunks, ignore_index=True)

    # winsorize avg cost for stability
    q1, q99 = df["avg_cost_per_30d"].quantile([0.01, 0.99])
    df["avg_cost_per_30d_w"] = df["avg_cost_per_30d"].clip(lower=q1, upper=q99)

    # infer year from filename (last 4 digits)
    stem = "".join([c for c in csv_path.stem if c.isdigit()])
    year = stem[-4:] if len(stem) >= 4 else "YYYY"
    df["year"] = int(year) if year.isdigit() else None

    out = OUT / f"provider_generic_{year}.parquet"
    df.to_parquet(out, index=False)
    print("Wrote:", out)
    return out

def main():
    files = sorted(RAW.glob("*.csv"))
    if not files:
        print("Place your CSV(s) in data/raw.")
        sys.exit(1)
    for f in files:
        process_file(f)

if __name__ == "__main__":
    main()
