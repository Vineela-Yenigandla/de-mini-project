# NYC Taxi Data Pipeline — PySpark Project

End-to-end PySpark ETL pipeline processing NYC Yellow Taxi trip data.

## Architecture

NYC TLC Public Data (Parquet)

↓ requests download

data/raw/yellow_tripdata_2024-01.parquet

↓ PySpark cleaning + enrichment

Clean trips + window function analytics

↓ partitioned Parquet write

output/trips/pickup_year=2024/pickup_month=1/

output/summary/

↓ Airflow DAG orchestration

Scheduled daily at 2am

## Tech Stack

Python | PySpark | Pandas | PyArrow | Apache Airflow

## Key Features

- Data quality validation with business rules
- Derived columns: trip duration, speed, fare per mile, time of day
- Window functions: zone ranking, running totals, fare vs average, LAG
- Zone-level summary aggregations
- Partitioned Parquet output for efficient querying
- Idempotent writes — safe to rerun for any date
- Dual logging — console + dated log file
- Airflow DAG with retries and email alerts

## How to Run

```bash
# Setup
rm -rf venv
/opt/homebrew/bin/python3.11 -m venv venv && source venv/bin/activate
pip install -r requirements.txt

python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Run pipeline
python -m src.pipeline

# Output
ls output/trips/     # partitioned Parquet
ls output/summary/   # zone summary
ls logs/             # pipeline logs
```

## What I Learned

Built a complete PySpark ETL pipeline from scratch including data
quality checks, business rule enforcement, window function analytics,
and partitioned output. Designed for idempotency — safe to rerun
multiple times. Orchestrated with Airflow for production scheduling.
