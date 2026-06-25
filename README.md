# NYC Taxi Pipeline

A medallion architecture data pipeline (Bronze → Silver → Gold) that processes NYC TLC Yellow Taxi trip data using Apache Spark and Delta Lake, running on a local Docker-based Spark cluster.

---

## Architecture

```
Raw Parquet Files (TLC)
        │
        ▼
  [Bronze Layer]  — Ingestion with idempotency, partitioned by year/month
        │
        ▼
  [Silver Layer]  — DQ tagging, cleansing, imputation, quarantine
        │
        ▼
   [Gold Layer]   — Aggregations and analytical tables
```

| Layer | Location | Description |
|-------|----------|-------------|
| Raw | `/data/nyc-taxi/raw/` | Downloaded TLC parquet files, untouched |
| Bronze | `/data/nyc-taxi/bronze/` | Raw data + metadata columns, partitioned by `pickup_year/pickup_month` |
| Silver Cleaned | `/data/nyc-taxi/silver/cleaned/` | DQ-passed rows after imputation |
| Silver Quarantined | `/data/nyc-taxi/silver/quarantined/` | Rows failing hard DQ rules |
| Gold | `/data/nyc-taxi/gold/` | Aggregated analytical tables |
| Metadata | `/data/nyc-taxi/metadata/` | Ingestion log, quality reports |

---

## Dataset

**NYC TLC Yellow Taxi Trip Records** — 2024-01 to 2026-04 (28 months)

- ~104.8M rows across 28 parquet files
- Source: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- Data dictionary: `data_dictionary_trip_records_yellow.pdf`

---

## Setup

### Prerequisites

- Docker and Docker Compose
- Python 3.10+
- ~20 GB disk space for data

### Start the Spark Cluster

```bash
docker compose up -d
```

This starts:
- `spark-master` on `spark://spark-master:7077` (UI at `localhost:8080`)
- `spark-worker-1` and `spark-worker-2`
- `jupyter` notebook server at `localhost:8888`

### Install Python Dependencies

```bash
pip install -r requirements.txt
```

### Download Raw Data

Download Yellow Taxi parquet files from the TLC and place them in `/data/nyc-taxi/raw/`. Files should be named `yellow_tripdata_YYYY-MM.parquet`.

---

## Running the Pipeline

### Individual Notebooks (recommended for development)

Run notebooks in order inside JupyterLab (`localhost:8888`):

| Notebook | Purpose |
|----------|---------|
| `00_test_spark_cluster.ipynb` | Verify Spark cluster connectivity |
| `01_exploration.ipynb` | EDA — understand the raw data before building the pipeline |
| `02_bronze_ingestion.ipynb` | Ingest raw parquet files into Bronze layer |
| `03_silver_transformation.ipynb` | Apply DQ rules, cleanse, impute, write Silver |
| `04_gold_aggregations.ipynb` | Build Gold analytical tables |
| `05_run_pipeline.ipynb` | Master pipeline — runs Bronze → Silver → Gold via papermill |

### Master Pipeline

```bash
# From inside JupyterLab, run 05_run_pipeline.ipynb cell by cell
```

Bronze is idempotent — already-ingested files are skipped automatically on re-runs.

---

## Data Quality

### Silver DQ Rules

**Hard rules (quarantine)** — rows failing these go to `silver/quarantined/`:

| Rule | Condition |
|------|-----------|
| `pickup_beyond_year_range` | Pickup year < 2024 or > 2026 |
| `dropoff_beyond_year_range` | Dropoff year < 2024 or > 2026 |
| `negative_trip_duration` | Dropoff before pickup |
| `beyond_24hrs_trip_duration` | Trip > 1,440 minutes |
| `void_trips` | passenger=0, distance=0, fare=0 simultaneously |
| `trip_over_100_miles` | Trip distance > 100 miles |
| `invalid_fare_amount` | Fare outside [-$500, +$500] |
| `invalid_tip_amount` | Tip > $200 |

**Soft rules (warnings)** — rows stay in `silver/cleaned/` but are flagged in `dq_warnings`:

| Rule | Condition |
|------|-----------|
| `improvement_surcharge_invalid` | Not in `{-1.0, -0.30, 0, 0.30, 1.0}` |
| `congestion_surcharge_invalid` | Not in `{-2.50, -0.75, 0, 0.75, 2.50}` |
| `airport_fee_invalid` | Not in `{-1.75, 0, 1.75}` |
| `cbd_congestion_fee_invalid` | Not in `{-0.75, 0, 0.75}` |

Invalid surcharge values are zeroed out during imputation. Valid refunds (negatives of valid charges) are kept as-is.

### Quality Report

Each Silver run writes a timestamped JSON report to `/data/nyc-taxi/metadata/quality_report_<timestamp>.json` with row counts, quarantine breakdown, warning counts, and imputation counts per column.

---

## Gold Tables

| Table | Description |
|-------|-------------|
| `daily_trip_summary` | Trip count and revenue by date |
| `trips_by_payment_type` | Trips broken down by payment method |
| `peak_hour_trips` | Trip volume by hour of day |
| `zone_trips_summary` | Trips and revenue by pickup zone |
| `top_busiest_routes` | Top 10 pickup → dropoff zone pairs |
| `zones_by_total_revenue` | Zones ranked by total revenue |
| `weekly_revenue_trends` | Revenue trends by week |
| `revenue_by_payment_type_over_time` | Payment type revenue over time |
| `tip_pct_by_time_of_day` | Tip percentage patterns by hour |
| `total_surcharges` | Revenue breakdown across all surcharge types |
| `total_surcharges_by_zone` | Location-based surcharge revenue by pickup zone |

---

## Project Structure

```
nyc-taxi-pipeline/
├── notebooks/                  # Jupyter notebooks (pipeline stages)
├── src/                        # Shared Python modules (importable inside Docker)
│   ├── spark_utils.py          # create_spark_session() — shared SparkSession factory
│   └── dq_rules.py             # apply_dq_flags(), apply_dq_warnings()
├── tests/                      # pytest test suite (runs locally, no Docker needed)
│   ├── conftest.py             # SparkSession fixture (local[2] mode)
│   └── test_dq_rules.py        # 16 tests for DQ tagging logic
├── data/
│   └── nyc-taxi/
│       ├── raw/                # Source parquet files (not committed)
│       ├── bronze/             # Bronze layer output (not committed)
│       ├── silver/             # Silver layer output (not committed)
│       ├── gold/               # Gold layer output (not committed)
│       ├── metadata/           # Ingestion log, quality reports, silver processing log
│       ├── pipeline_runs/      # Papermill execution notebooks (persisted to host)
│       └── taxi_zone_lookup.csv
├── docker/                     # Spark cluster Dockerfile
├── docker-compose.yaml
├── discussions/
│   └── project-review.md       # Architecture review and implementation plan
├── requirements.txt
└── data_dictionary_trip_records_yellow.pdf
```

---

## Running Tests

```bash
# From project root (requires pyspark + pytest installed locally)
pip install pytest pytest-timeout
pytest tests/ -v
```

Tests use `local[2]` mode — no Docker cluster required.

---

## Known Limitations

- **Local cluster only**: Designed for a local Docker Spark cluster. Not yet adapted for cloud (AWS EMR, Glue, Databricks).
