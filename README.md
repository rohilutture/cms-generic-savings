# CMS Medicare Part D Analytics & ETL

## Overview
This project provides a robust ETL (Extract, Transform, Load) pipeline and analytics suite for Medicare Part D Prescriber utilization data. It is designed to ingest raw CSV data (typically from CMS.gov), transform it into an optimized Parquet format, and load it into both MongoDB (document store) and PostgreSQL (data warehouse).

The project also includes analytics scripts to assess provider efficiency and simulate potential cost savings by increasing generic drug substitution rates.

## Features
- **ETL Pipeline:**
  - **Extract:** Previews raw CSV data.
  - **Transform:** Normalizes column names, aggregates data by provider and drug, calculates metrics (brand/generic rates, costs), and saves as Parquet.
  - **Load (MongoDB):** Streaming loader using bucketed approach for low memory usage.
  - **Load (PostgreSQL):** Fast bulk loader using `COPY` and Upserts.
- **Analytics:**
  - **Efficiency Index:** Ranks providers based on generic prescribing rate, cost efficiency, and volume.
  - **Simulator:** Estimates potential savings by modeling increased generic drug usage.

## Prerequisites
- Python 3.8+
- PostgreSQL
- MongoDB

## Installation

1.  **Clone the repository:**
    ```bash
    git clone <repository-url>
    cd <repository-directory>
    ```

2.  **Install Python dependencies:**
    ```bash
    pip install -r requirements.txt
    ```

3.  **Configuration:**
    Create a `.env` file in the root directory with your database connection strings:
    ```env
    MONGO_URI=mongodb://localhost:27017/
    MONGO_DB=cms_generic_savings
    MONGO_COLL=prescribers
    POSTGRES_URI=postgresql://user:password@localhost:5432/cms_db
    ```

## Project Structure

```
├── analytics/           # Analytics and simulation scripts
│   ├── efficiency_index.py
│   └── simulator.py
├── db/                  # Database schemas
│   └── warehouse_ddl.sql
├── etl/                 # ETL pipeline scripts
│   ├── extract.py       # Data preview
│   ├── transform.py     # Data cleaning and aggregation
│   ├── load_mongo.py    # MongoDB loader
│   └── load_postgres.py # PostgreSQL loader
├── data/                # Data storage (local, not git-tracked)
│   ├── raw/             # Place input CSVs here
│   └── processed/       # Transformed Parquet files
└── requirements.txt     # Python dependencies
```

## Usage

### 1. Prepare Data
Download Medicare Part D Prescriber utilization data (CSV format) from [CMS.gov](https://data.cms.gov/) and place the files in `data/raw/`.

### 2. Extract & Preview
Run the extraction script to preview the data columns:
```bash
python etl/extract.py
```

### 3. Transform
Process the raw CSV files into optimized Parquet files. This step aggregates data and calculates key metrics.
```bash
python etl/transform.py
```
*Output will be saved to `data/processed/`.*

### 4. Load Data
Load the processed data into your databases.

**MongoDB:**
```bash
python etl/load_mongo.py
```

**PostgreSQL:**
```bash
python etl/load_postgres.py
```

### 5. Run Analytics
Analyze the data using the provided scripts.

**Calculate Provider Efficiency Index:**
Generates a score for each provider and visualizes the distribution.
```bash
python analytics/efficiency_index.py
```

**Simulate Savings:**
Estimates savings if providers increased their generic prescribing rate (default target: 85%).
```bash
python analytics/simulator.py
```

## Data Source
This project is designed to work with **Medicare Part D Prescriber - by Provider and Drug** datasets.
