# src/pipeline.py

import logging
import sys
from datetime import date
from pathlib import Path
from src.extract   import download_taxi_data, get_raw_data_path
from src.transform import create_spark_session, transform_all
from src.load      import load_all

Path("logs").mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s — %(name)s — %(levelname)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(f"logs/pipeline_{date.today()}.log")
    ]
)

logger = logging.getLogger("pipeline")

def run_pipeline(download: bool = True) -> bool:
    """
    Run the complete NYC taxi pipeline.
    download=False skips download if data already exists.
    """
    logger.info("=" * 60)
    logger.info("NYC TAXI PIPELINE STARTED")
    logger.info("=" * 60)

    spark = None
    try:
        # Step 1: Extract
        if download:
            logger.info("Step 1: Downloading data...")
            download_taxi_data()
        else:
            logger.info("Step 1: Skipping download (using existing data)")

        input_path = str(get_raw_data_path())
        logger.info(f"Input: {input_path}")

        # Step 2: Create Spark session
        logger.info("Step 2: Creating SparkSession...")
        spark = create_spark_session()

        # Step 3: Transform
        logger.info("Step 3: Transforming data...")
        results = transform_all(spark, input_path)

        # Step 4: Load
        logger.info("Step 4: Writing output...")
        load_all(results)

        # Step 5: Show summary
        logger.info("Step 5: Summary report")
        logger.info("\nTop 10 zones by revenue:")
        results["summary"].show(10, truncate=False)

        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETE — SUCCESS")
        logger.info("=" * 60)
        return True

    except Exception as e:
        logger.critical(f"Pipeline FAILED: {e}", exc_info=True)
        return False

    finally:
        if spark:
            spark.stop()
            logger.info("SparkSession stopped")

if __name__ == "__main__":
    success = run_pipeline(download=True)
    sys.exit(0 if success else 1)