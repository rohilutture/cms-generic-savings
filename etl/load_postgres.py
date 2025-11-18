# -*- coding: utf-8 -*-
"""
Fast streaming PostgreSQL loader for CMS project
Uses PyArrow + COPY for high-speed, low-memory bulk insert.
"""

import os, sys
from io import StringIO
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------
load_dotenv()
POSTGRES_URI = os.getenv("POSTGRES_URI")
PROCESSED = Path("data/processed")
DDL = Path("db/warehouse_ddl.sql")

CHUNK = 100_000  # adjust batch size for COPY performance

FACT_COLS = [
    "npi", "state", "city", "specialty", "generic_name", "year",
    "total_claims", "total_30d_fills", "total_days_supply",
    "brand_claims", "generic_claims", "total_cost", "avg_cost_per_30d_w",
    "brand_rate", "generic_rate",
]

RENAME_MAP = {"avg_cost_per_30d_w": "avg_cost_per_30d"}  # staging name


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------
def ensure_schema(engine):
    """Create all tables including staging table."""
    with engine.begin() as cn:
        cn.execute(text(DDL.read_text()))
        cn.execute(text("""
            DROP TABLE IF EXISTS stg_rx;
            CREATE TABLE stg_rx (
              npi TEXT,
              state TEXT,
              city TEXT,
              specialty TEXT,
              generic_name TEXT,
              year INTEGER,
              total_claims NUMERIC,
              total_30d_fills NUMERIC,
              total_days_supply NUMERIC,
              brand_claims NUMERIC,
              generic_claims NUMERIC,
              total_cost NUMERIC,
              avg_cost_per_30d NUMERIC,
              brand_rate NUMERIC,
              generic_rate NUMERIC
            );
        """))


def df_to_copy_csv(df: pd.DataFrame) -> StringIO:
    """Convert chunk to CSV buffer for COPY."""
    cols = [c for c in FACT_COLS if c in df.columns]
    out = df[cols].rename(columns=RENAME_MAP)
    if "year" in out.columns:
        out["year"] = pd.to_numeric(out["year"], errors="coerce").fillna(0).astype(int)
    buf = StringIO()
    out.to_csv(buf, index=False, header=False)
    buf.seek(0)
    return buf


def parquet_batches(parquet_path: Path, batch_size: int, columns: list[str]):
    """Yield DataFrames directly from Parquet in streaming batches."""
    pf = pq.ParquetFile(str(parquet_path))
    for rec_batch in pf.iter_batches(batch_size=batch_size, columns=columns):
        yield rec_batch.to_pandas(types_mapper=None)


def bulk_copy(engine, df: pd.DataFrame):
    """COPY chunk to Postgres staging."""
    if df.empty:
        return
    buf = df_to_copy_csv(df)
    with engine.begin() as cn:
        raw = cn.connection
        cur = raw.cursor()
        cur.copy_expert("""
            COPY stg_rx (
              npi, state, city, specialty, generic_name, year,
              total_claims, total_30d_fills, total_days_supply,
              brand_claims, generic_claims, total_cost, avg_cost_per_30d,
              brand_rate, generic_rate
            ) FROM STDIN WITH (FORMAT CSV)
        """, buf)
        cur.close()


def fix_year_column(df: pd.DataFrame) -> pd.DataFrame:
    """Fixes misparsed 1023 year to 2023."""
    if "year" in df.columns:
        df.loc[df["year"].astype(str) == "1023", "year"] = 2023
    return df


# ---------------------------------------------------------------------
# UPSERT operations
# ---------------------------------------------------------------------
def upsert_dims(engine):
    with engine.begin() as cn:
        cn.execute(text("""
            INSERT INTO dim_provider (npi, name_last, name_first, specialty, state, city)
            SELECT DISTINCT s.npi, NULL, NULL, s.specialty, s.state, s.city
            FROM stg_rx s
            WHERE s.npi IS NOT NULL
            ON CONFLICT (npi) DO UPDATE SET
              specialty = EXCLUDED.specialty,
              state = EXCLUDED.state,
              city = EXCLUDED.city;
        """))
        cn.execute(text("""
            INSERT INTO dim_drug (generic_name, brand_names)
            SELECT DISTINCT s.generic_name, NULL
            FROM stg_rx s
            WHERE s.generic_name IS NOT NULL
            ON CONFLICT (generic_name) DO NOTHING;
        """))
        cn.execute(text("""
            INSERT INTO dim_time (year)
            SELECT DISTINCT s.year
            FROM stg_rx s
            WHERE s.year IS NOT NULL
            ON CONFLICT (year) DO NOTHING;
        """))


def upsert_fact(engine):
    with engine.begin() as cn:
        cn.execute(text("""
            INSERT INTO fact_rx (
              provider_id, drug_id, time_id,
              total_claims, total_30d_fills, total_days_supply,
              brand_claims, generic_claims, total_cost, avg_cost_per_30d,
              brand_rate, generic_rate
            )
            SELECT
              p.provider_id,
              d.drug_id,
              t.time_id,
              s.total_claims,
              s.total_30d_fills,
              s.total_days_supply,
              s.brand_claims,
              s.generic_claims,
              s.total_cost,
              s.avg_cost_per_30d,
              s.brand_rate,
              s.generic_rate
            FROM stg_rx s
            JOIN dim_provider p ON p.npi = s.npi
            JOIN dim_drug     d ON d.generic_name = s.generic_name
            JOIN dim_time     t ON t.year = s.year
            ON CONFLICT (provider_id, drug_id, time_id) DO UPDATE SET
              total_claims = EXCLUDED.total_claims,
              total_30d_fills = EXCLUDED.total_30d_fills,
              total_days_supply = EXCLUDED.total_days_supply,
              brand_claims = EXCLUDED.brand_claims,
              generic_claims = EXCLUDED.generic_claims,
              total_cost = EXCLUDED.total_cost,
              avg_cost_per_30d = EXCLUDED.avg_cost_per_30d,
              brand_rate = EXCLUDED.brand_rate,
              generic_rate = EXCLUDED.generic_rate;
        """))


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------
def main():
    if not POSTGRES_URI:
        print("❌  Set POSTGRES_URI in .env")
        sys.exit(1)

    engine = create_engine(POSTGRES_URI, future=True)

    ensure_schema(engine)

    files = sorted(PROCESSED.glob("provider_generic_*.parquet"))
    if not files:
        print("No parquet files found in data/processed.")
        sys.exit(1)

    for p in files:
        print(f"\n🚀 Fast loading {p.name} ...")
        copied = 0
        for part in parquet_batches(p, CHUNK, FACT_COLS):
            part = fix_year_column(part)
            for c in FACT_COLS:
                if c not in part.columns:
                    part[c] = pd.NA
            bulk_copy(engine, part)
            copied += len(part)
            print(f"  COPIED {copied:,} rows", end="\r")

        print("\nUpserting dimensions ...")
        upsert_dims(engine)
        print("Upserting fact table ...")
        upsert_fact(engine)

        with engine.begin() as cn:
            cn.execute(text("TRUNCATE TABLE stg_rx"))

        print(f"✅ Completed fast load for {p.name}\n")


if __name__ == "__main__":
    main()