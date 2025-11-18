-- db/warehouse_ddl.sql
CREATE TABLE IF NOT EXISTS dim_provider (
  provider_id SERIAL PRIMARY KEY,
  npi TEXT UNIQUE,
  name_last TEXT,
  name_first TEXT,
  specialty TEXT,
  state TEXT,
  city TEXT
);

CREATE TABLE IF NOT EXISTS dim_drug (
  drug_id SERIAL PRIMARY KEY,
  generic_name TEXT UNIQUE,
  brand_names TEXT
);

CREATE TABLE IF NOT EXISTS dim_time (
  time_id SERIAL PRIMARY KEY,
  year INTEGER UNIQUE
);

CREATE TABLE IF NOT EXISTS fact_rx (
  provider_id INT REFERENCES dim_provider(provider_id),
  drug_id INT REFERENCES dim_drug(drug_id),
  time_id INT REFERENCES dim_time(time_id),
  total_claims NUMERIC,
  total_30d_fills NUMERIC,
  total_days_supply NUMERIC,
  brand_claims NUMERIC,
  generic_claims NUMERIC,
  total_cost NUMERIC,
  avg_cost_per_30d NUMERIC,
  brand_rate NUMERIC,
  generic_rate NUMERIC,
  PRIMARY KEY (provider_id, drug_id, time_id)
);
CREATE INDEX IF NOT EXISTS idx_fact_provider_drug_time ON fact_rx(provider_id, drug_id, time_id);
