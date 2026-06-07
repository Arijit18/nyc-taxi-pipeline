# Project 1: NYC Taxi Trip Data Pipeline

## Problem Statement

The NYC Taxi & Limousine Commission (TLC) generates millions of trip records monthly across yellow taxis, green taxis, and for-hire vehicles. As a data engineer, your job is to build a batch data pipeline that ingests raw trip data, cleanses and standardizes it, and produces an analytics-ready serving layer — following the **medallion architecture** (Bronze → Silver → Gold) used at companies like Databricks, Netflix, and Uber.

Your local filesystem acts as your data lake. You will treat directories as lake zones, use Spark as your processing engine, and write SQL-based transformations.

---

## Objectives

By the end of this project, you will have:

1. Built a **three-layer data lake** (Bronze/Silver/Gold) on your local filesystem.
2. Ingested raw Parquet files into the Bronze layer with metadata tracking.
3. Performed data quality checks and cleansing using PySpark.
4. Applied business transformations using **Spark SQL** to produce Gold-layer aggregations.
5. Understood partitioning strategies for large datasets.
6. Implemented schema evolution handling (what happens when source schema changes month-to-month).
7. Produced a serving layer ready for consumption by analysts or dashboards.

---

## Dataset Sources

| Dataset | Source | Size | Format |
|---------|--------|------|--------|
| NYC Yellow Taxi Trip Records (2022-2023) | https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page | ~4-6 GB (12-18 months) | Parquet |
| Taxi Zone Lookup Table | Same page (scroll to bottom) | ~50 KB | CSV |
| Taxi Zone Shapefile (optional) | Same page | ~5 MB | SHP/GeoJSON |

**Download recommendation**: Start with **6 months** of Yellow Taxi data (Jan 2023 – Jun 2023). Each month is ~500MB-700MB in Parquet. This gives you ~3-4 GB to work with. Add more months once your pipeline works.

The data is real, messy, and has known quality issues — negative fares, trips to nowhere, impossible speeds, future timestamps. This is intentional and mirrors what you'd face in production.

---

## Architecture

```
local-data-lake/
├── bronze/
│   └── nyc_taxi/
│       └── yellow_tripdata/
│           ├── year=2023/month=01/  ← raw parquet, as-is from source
│           ├── year=2023/month=02/
│           └── ...
├── silver/
│   └── nyc_taxi/
│       └── yellow_trips_cleaned/
│           ├── year=2023/month=01/  ← cleansed, typed, deduplicated
│           └── ...
├── gold/
│   └── nyc_taxi/
│       ├── daily_trip_summary/      ← aggregations
│       ├── zone_performance/        ← zone-level metrics
│       └── revenue_analysis/        ← fare breakdowns
└── metadata/
    ├── ingestion_log.json           ← what was ingested, when, row counts
    └── quality_report.json          ← DQ check results per batch
```

---

## Technology Stack

- **Processing Engine**: Apache Spark (PySpark) — local mode
- **Environment**: Jupyter Notebook with a Python virtual environment
- **Storage**: Local filesystem (Parquet files, partitioned by date)
- **Query Language**: Spark SQL for transformations
- **Metadata**: JSON files tracking pipeline state

---

## Step-by-Step Guideline

### Phase 1: Project Setup & Data Acquisition

**Step 1.1** — Set up your project structure.
- Create the directory structure shown in the Architecture section above.
- Set up a virtual environment with PySpark, Jupyter, and any utility libraries you need.
- Create a notebook called `00_setup_and_exploration.ipynb`.

**Step 1.2** — Download and place raw data.
- Download 6 months of Yellow Taxi Parquet files from the TLC website.
- Download the Taxi Zone Lookup CSV.
- Place raw files in a `raw/` staging area (NOT directly into bronze — ingestion is a deliberate step).

**Step 1.3** — Explore the data.
- Load one month into a Spark DataFrame.
- Examine the schema, row count, column types.
- Look at basic statistics: min/max of dates, fare amounts, trip distances.
- Identify obvious data quality issues visually (nulls, outliers, impossible values).
- Document what you find. This informs your cleaning logic later.

---

### Phase 2: Bronze Layer (Raw Ingestion)

**Step 2.1** — Build the ingestion logic.
- Create a notebook `01_bronze_ingestion.ipynb`.
- Write a function that takes a raw Parquet file, adds ingestion metadata columns (`ingestion_timestamp`, `source_file_name`, `record_count`), and writes it to the Bronze zone.
- Partition the output by `year` and `month` (derived from the filename or pickup datetime).

**Step 2.2** — Handle idempotency.
- If you run ingestion twice for the same file, it should NOT create duplicates.
- Think about: how do you know a file was already ingested? (Hint: your metadata/ingestion_log.json)

**Step 2.3** — Run ingestion for all 6 months.
- Verify row counts match between source and bronze.
- Log results to `metadata/ingestion_log.json`.

---

### Phase 3: Silver Layer (Cleansing & Standardization)

**Step 3.1** — Define your data quality rules.
- Create a notebook `02_silver_transformation.ipynb`.
- Based on your Phase 1 exploration, define rules. Examples:
  - `trip_distance` must be > 0
  - `fare_amount` must be >= 0
  - `pickup_datetime` must be before `dropoff_datetime`
  - `pickup_datetime` must fall within the expected month
  - `passenger_count` must be between 1 and 9
  - `PULocationID` and `DOLocationID` must exist in the zone lookup table
- Decide: do you DROP bad rows, QUARANTINE them, or FLAG them? (Industry standard: quarantine or flag — never silently drop.)

**Step 3.2** — Implement Silver transformation.
- Read from Bronze.
- Apply data quality rules.
- Standardize column names (snake_case).
- Cast columns to correct types if needed.
- Deduplicate (think about what makes a row unique — there's no primary key in this dataset).
- Enrich with zone lookup data (join zone names to location IDs).
- Write to Silver layer, partitioned appropriately.

**Step 3.3** — Produce a quality report.
- For each batch processed, record:
  - Total rows in, rows passed, rows quarantined/flagged
  - Breakdown by rule (how many failed each check)
- Write to `metadata/quality_report.json`.

---

### Phase 4: Gold Layer (Business Aggregations via Spark SQL)

**Step 4.1** — Register Silver data as a Spark SQL table/view.
- Create a notebook `03_gold_aggregations.ipynb`.
- Read Silver data into a DataFrame and create a temporary view (or use Spark's catalog).
- This is where your SQL skills drive the logic.

**Step 4.2** — Build Gold aggregation: Daily Trip Summary.
Using **Spark SQL**, produce a table with:
- Date, total trips, total revenue, avg trip distance, avg fare, avg tip percentage
- Total trips by payment type
- Peak hour identification (hour with most pickups per day)

**Step 4.3** — Build Gold aggregation: Zone Performance.
Using **Spark SQL**, produce:
- Pickup zone, dropoff zone, total trips between them, avg fare, avg duration
- Top 10 busiest routes
- Zones ranked by total revenue generated

**Step 4.4** — Build Gold aggregation: Revenue Analysis.
Using **Spark SQL**, produce:
- Weekly revenue trends
- Revenue by payment type over time
- Tip percentage distribution by time of day
- Surcharge analysis (congestion surcharge, airport surcharge breakdown)

**Step 4.5** — Write Gold tables as Parquet.
- Partition by date or appropriate key.
- These are your "serving layer" — ready for dashboards or downstream consumers.

---

### Phase 5: Pipeline Orchestration (Manual)

**Step 5.1** — Create a master notebook `04_run_pipeline.ipynb`.
- This notebook calls the logic from notebooks 01-03 in sequence.
- It should be re-runnable (idempotent).
- It should handle: "only process new data that hasn't been processed yet."

**Step 5.2** — Test the full pipeline.
- Add 2 more months of data to `raw/`.
- Run the master notebook.
- Verify only the new months flow through Bronze → Silver → Gold.
- Verify Gold aggregations include the new data.

---

### Phase 6: Retrospective & Documentation

**Step 6.1** — Write a `README.md` for the project.
- What does the pipeline do?
- How to set it up and run it?
- What are known data quality issues?
- What would you change if this were production (orchestration, monitoring, testing)?

**Step 6.2** — Reflect on what you'd add in production:
- Automated scheduling (Airflow — your next learning topic)
- Alerting on data quality threshold breaches
- Unit tests for transformation logic
- Schema registry or contract testing
- Lineage tracking

---

## Deliverables Checklist

- [ ] Project directory structure following medallion architecture
- [ ] Bronze ingestion with idempotency and metadata logging
- [ ] Silver layer with documented DQ rules, cleansing, and enrichment
- [ ] Gold layer with 3+ Spark SQL aggregation tables
- [ ] Metadata files (ingestion log, quality report)
- [ ] Master pipeline notebook (re-runnable, incremental)
- [ ] README.md documenting the project

---

## What This Teaches You (Industry Context)

| Concept | Where You'll Use It |
|---------|-------------------|
| Medallion Architecture | Databricks, Delta Lake, any modern lakehouse |
| Idempotent Ingestion | Every production pipeline must handle re-runs |
| Data Quality Rules | Great Expectations, dbt tests, Monte Carlo — all do this |
| Partitioning Strategy | Critical for query performance in Spark/Hive/BigQuery |
| Schema Evolution | Real data sources change schemas without warning |
| Spark SQL | Standard in most data teams for transformations |
| Incremental Processing | Production pipelines never reprocess everything |
| Metadata/Lineage | Compliance, debugging, trust in data |
