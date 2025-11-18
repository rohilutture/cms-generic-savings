# -*- coding: utf-8 -*-
"""
Streaming Mongo loader (disk-bucketized, low RAM)
Phase 1: Stream parquet with PyArrow -> split rows into N disk buckets by NPI hash.
Phase 2: For each bucket, read in manageable chunks, group by NPI, build provider docs,
         and bulk upsert to MongoDB. Memory stays bounded.

Idempotent: upserts keyed by (npi, year). Safe to re-run.
"""

import os, sys, math, hashlib, csv
from pathlib import Path
from typing import Dict, List, Any, Iterable

import pandas as pd
import pyarrow.parquet as pq
from pymongo import MongoClient, UpdateOne
from dotenv import load_dotenv

# ---------------- Config ----------------
load_dotenv()
MONGO_URI = os.getenv("MONGO_URI")
DB_NAME   = os.getenv("MONGO_DB", "cms_generic_savings")
COLL_NAME = os.getenv("MONGO_COLL", "prescribers")

PROCESSED_DIR = Path("data/processed")
PARQUET_GLOB  = "provider_generic_*.parquet"

# Bucketing + streaming
N_BUCKETS   = 128                 # increase to 256 for even smaller files
TMP_DIR     = Path("tmp_buckets") # will be created; safe to delete anytime
CSV_DIALECT = "unix"
CHUNK_ROWS  = 100_000             # parquet stream batch size
READ_CHUNK  = 500_000             # pandas.read_csv chunk size per bucket
BATCH_SIZE  = 1000                # Mongo bulk_write size (providers per batch)

# Minimal set we need to build provider docs
NEEDED_COLS = [
    "npi","state","city","specialty","generic_name","year",
    "total_claims","brand_claims","generic_claims","total_cost",
    "avg_cost_per_30d_w","brand_rate","generic_rate"
]

# -------------- Helpers ----------------
def safe_npi(x) -> str:
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "NA"
    return str(x).strip()

def bucket_idx(npi: str) -> int:
    # stable hash -> int -> modulo
    h = hashlib.md5(npi.encode("utf-8")).hexdigest()
    return int(h[:8], 16) % N_BUCKETS

def ensure_tmp():
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    # initialize empty CSVs only when writing first time to avoid truncation

def fix_year(y):
    try:
        y = int(y)
        return 2023 if y == 1023 else y
    except Exception:
        return None

def to_float(x, default=0.0):
    try:
        return float(x)
    except Exception:
        return default

def to_int(x, default=0):
    try:
        if x is None:
            return default
        if isinstance(x, float) and math.isnan(x):
            return default
        # handle pandas NA
        if pd.isna(x):
            return default
        return int(x)
    except Exception:
        return default

def build_provider_doc(npi: str, frame: pd.DataFrame) -> dict:
    first = frame.iloc[0]
    yr = fix_year(first.get("year"))
    doc = {
        "npi": str(npi),
        "state": (None if pd.isna(first.get("state")) else str(first.get("state"))),
        "city": (None if pd.isna(first.get("city")) else str(first.get("city"))),
        "specialty": (None if pd.isna(first.get("specialty")) else str(first.get("specialty"))),
        "year": yr,
        "drugs": []
    }
    # Ensure columns exist
    for c in ["generic_name","brand_claims","generic_claims","total_claims","total_cost",
              "avg_cost_per_30d_w","brand_rate","generic_rate"]:
        if c not in frame.columns:
            frame[c] = pd.NA

    for _, r in frame.iterrows():
        doc["drugs"].append({
            "generic": (None if pd.isna(r.get("generic_name")) else str(r.get("generic_name"))),
            "brand_claims": to_int(r.get("brand_claims")),
            "generic_claims": to_int(r.get("generic_claims")),
            "total_claims": to_int(r.get("total_claims")),
            "total_cost": to_float(r.get("total_cost")),
            "avg_cost_per_30d": to_float(r.get("avg_cost_per_30d_w")),
            "brand_rate": to_float(r.get("brand_rate")),
            "generic_rate": to_float(r.get("generic_rate")),
        })
    return doc

def write_batch_to_buckets(df: pd.DataFrame, writers: Dict[int, Any], opened: Dict[int, bool]):
    """Append a pandas DataFrame batch to NPI-hash buckets as CSV."""
    # ensure NEEDED_COLS present
    for c in NEEDED_COLS:
        if c not in df.columns:
            df[c] = pd.NA
    # iterate rows and route by bucket
    for _, row in df.iterrows():
        npi = safe_npi(row.get("npi"))
        b = bucket_idx(npi)
        if not opened[b]:
            # open file in append mode and write a header just once per bucket
            f = open(TMP_DIR / f"bucket_{b:03d}.csv", mode="a", newline="", encoding="utf-8")
            w = csv.writer(f)
            writers[b] = (f, w)
            if not (TMP_DIR / f"bucket_{b:03d}.csv").exists():
                # (we're opening in append; file may exist from previous run)
                pass
            opened[b] = True

        f, w = writers[b]
        # row values in column order
        vals = [row.get(c) for c in NEEDED_COLS]
        w.writerow(vals)

def close_writers(writers: Dict[int, Any]):
    for b, fw in list(writers.items()):
        if fw:
            f, _ = fw
            f.close()
    writers.clear()

# -------------- Phase 1: bucketize --------------
def bucketize_parquet(parquet_path: Path):
    print(f"📥 Phase 1: bucketizing {parquet_path.name} into {N_BUCKETS} files ...")
    ensure_tmp()
    pf = pq.ParquetFile(str(parquet_path))
    writers: Dict[int, Any] = {}
    opened = {i: False for i in range(N_BUCKETS)}

    rows = 0
    for rec in pf.iter_batches(batch_size=CHUNK_ROWS, columns=NEEDED_COLS):
        batch_df = rec.to_pandas(types_mapper=None)
        write_batch_to_buckets(batch_df, writers, opened)
        rows += len(batch_df)
        print(f"  wrote {rows:,} rows", end="\r")

    close_writers(writers)
    print(f"\n✅ Bucketized {rows:,} rows")

# -------------- Phase 2: load per bucket --------------
def load_bucket_to_mongo(bucket_csv: Path, coll, count_offset=0) -> int:
    """Read a bucket CSV in chunks, group by NPI, bulk upsert docs. Returns total providers upserted (added to offset)."""
    if not bucket_csv.exists() or bucket_csv.stat().st_size == 0:
        return count_offset

    cols = NEEDED_COLS
    total_providers = 0
    ops: List[UpdateOne] = []

    for chunk in pd.read_csv(bucket_csv, names=cols, header=None, chunksize=READ_CHUNK, dtype=str):
        # minimal dtype fixes for numerics (keep light)
        for numcol in ["total_claims","brand_claims","generic_claims","total_cost",
                       "avg_cost_per_30d_w","brand_rate","generic_rate","year"]:
            if numcol in chunk.columns:
                # don't force heavy casts here; handled in build_provider_doc
                pass

        # group by npi inside this chunk
        for npi, g in chunk.groupby("npi", dropna=False):
            npi = safe_npi(npi)
            doc = build_provider_doc(npi, g)
            ops.append(UpdateOne(
                {"npi": str(doc["npi"]), "year": doc["year"]},
                {"$set": doc},
                upsert=True
            ))
            if len(ops) >= BATCH_SIZE:
                coll.bulk_write(ops, ordered=False)
                total_providers += len(ops)
                print(f"  upserted {count_offset + total_providers:,} providers...", end="\r")
                ops = []

    if ops:
        coll.bulk_write(ops, ordered=False)
        total_providers += len(ops)
        print(f"  upserted {count_offset + total_providers:,} providers...", end="\r")

    return count_offset + total_providers

# -------------- Main ----------------
def main():
    if not MONGO_URI:
        print("❌  Set MONGO_URI in your .env")
        sys.exit(1)

    files = sorted(PROCESSED_DIR.glob(PARQUET_GLOB))
    if not files:
        print("No parquet files found in data/processed.")
        sys.exit(1)

    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    coll = db[COLL_NAME]

    # helpful indexes (safe if already exist)
    coll.create_index([("npi", 1)])
    coll.create_index([("year", 1)])
    coll.create_index([("state", 1)])
    coll.create_index([("specialty", 1)])
    coll.create_index([("drugs.generic", 1)])

    for p in files:
        print(f"\n=== Streaming load for {p.name} ===")

        # Phase 1: stream parquet -> bucket CSVs
        bucketize_parquet(p)

        # Phase 2: per bucket upserts
        print("📦 Phase 2: loading buckets into Mongo ...")
        total = 0
        for b in range(N_BUCKETS):
            bucket_csv = TMP_DIR / f"bucket_{b:03d}.csv"
            if not bucket_csv.exists():
                continue
            total = load_bucket_to_mongo(bucket_csv, coll, count_offset=total)
            # free space ASAP
            try:
                bucket_csv.unlink(missing_ok=True)
            except Exception:
                pass

        # final cleanup of tmp dir if empty
        try:
            if not any(TMP_DIR.iterdir()):
                TMP_DIR.rmdir()
        except Exception:
            pass

        print(f"\n✅ Completed Mongo streaming load for {p.name}. Total provider upserts: {total:,}")

    print("\nDone.")

if __name__ == "__main__":
    main()
