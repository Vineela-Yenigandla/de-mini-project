# src/load.py
"""
Write transformed data to partitioned Parquet output.
"""
import logging
from pathlib import Path
from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)

OUTPUT_BASE = Path("output")

def write_trips(df: DataFrame) -> None:
    """
    Write enriched trip data partitioned by year and month.
    Idempotent — overwrite mode replaces existing partitions.
    """
    output_path = str(OUTPUT_BASE / "trips")
    logger.info(f"Writing trips to {output_path}")

    df.write \
        .mode("overwrite") \
        .partitionBy("pickup_year", "pickup_month") \
        .parquet(output_path)

    logger.info("Trips written successfully")

def write_summary(df: DataFrame) -> None:
    """
    Write zone summary table.
    Small table — write as single file for easy reading.
    """
    output_path = str(OUTPUT_BASE / "summary")
    logger.info(f"Writing summary to {output_path}")

    df.coalesce(1) \
        .write \
        .mode("overwrite") \
        .parquet(output_path)

    logger.info("Summary written successfully")

def load_all(results: dict) -> None:
    """Write all outputs."""
    logger.info("=== Starting load ===")
    write_trips(results["trips"])
    write_summary(results["summary"])
    logger.info("=== Load complete ===")