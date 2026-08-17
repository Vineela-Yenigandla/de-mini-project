# src/transform.py
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, lit, when, hour, dayofweek, month, year,
    round as spark_round, abs as spark_abs,
    avg, count, sum as spark_sum, max as spark_max,
    dense_rank, lag, percentile_approx,
    to_timestamp, unix_timestamp, current_timestamp,
    regexp_replace, trim, upper
)
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType, IntegerType

logger = logging.getLogger(__name__)

# Business rules
MAX_TRIP_DISTANCE_MILES = 100.0
MAX_FARE_AMOUNT         = 500.0
MAX_TRIP_DURATION_HOURS = 4.0
MIN_FARE_AMOUNT         = 2.5
VALID_PASSENGER_COUNT   = range(1, 7)  

def create_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("NYCTaxiPipeline") \
        .master("local[*]") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

def clean_raw_data(df: DataFrame) -> DataFrame:
    
    logger.info(f"Raw rows: {df.count()}")

    df_clean = df \
        .filter(col("tpep_pickup_datetime").isNotNull()) \
        .filter(col("tpep_dropoff_datetime").isNotNull()) \
        .filter(col("trip_distance") > 0) \
        .filter(col("trip_distance") <= MAX_TRIP_DISTANCE_MILES) \
        .filter(col("fare_amount") >= MIN_FARE_AMOUNT) \
        .filter(col("fare_amount") <= MAX_FARE_AMOUNT) \
        .filter(col("passenger_count").between(1, 6)) \
        .filter(col("PULocationID").isNotNull()) \
        .filter(col("DOLocationID").isNotNull()) \
        .filter(col("tpep_dropoff_datetime") > col("tpep_pickup_datetime"))

    logger.info(f"After cleaning: {df_clean.count()} rows")
    return df_clean

def enrich_data(df: DataFrame) -> DataFrame:
    
    df_enriched = df \
        .withColumn("pickup_hour",
            hour(col("tpep_pickup_datetime"))) \
        .withColumn("pickup_day_of_week",
            dayofweek(col("tpep_pickup_datetime"))) \
        .withColumn("pickup_month",
            month(col("tpep_pickup_datetime"))) \
        .withColumn("pickup_year",
            year(col("tpep_pickup_datetime"))) \
        .withColumn("trip_duration_minutes",
            spark_round(
                (unix_timestamp(col("tpep_dropoff_datetime")) -
                 unix_timestamp(col("tpep_pickup_datetime"))) / 60.0,
            1)) \
        .withColumn("speed_mph",
            spark_round(
                col("trip_distance") /
                (col("trip_duration_minutes") / 60.0),
            1)) \
        .withColumn("fare_per_mile",
            spark_round(col("fare_amount") / col("trip_distance"), 2)) \
        .withColumn("is_weekend",
            when(col("pickup_day_of_week").isin([1, 7]), True).otherwise(False)) \
        .withColumn("time_of_day",
            when(col("pickup_hour").between(6,  11), "morning")
            .when(col("pickup_hour").between(12, 17), "afternoon")
            .when(col("pickup_hour").between(18, 22), "evening")
            .otherwise("night")) \
        .withColumn("trip_category",
            when(col("trip_distance") < 1,  "short")
            .when(col("trip_distance") < 5,  "medium")
            .when(col("trip_distance") < 15, "long")
            .otherwise("very_long")) \
        .withColumn("loaded_at", current_timestamp()) \
        .withColumn("source", lit("nyc_taxi_yellow_2024_01"))

    return df_enriched

def apply_window_functions(df: DataFrame) -> DataFrame:
    # Window specs
    w_zone = Window.partitionBy("PULocationID") \
                   .orderBy(col("fare_amount").desc())
    w_zone_day = Window.partitionBy("PULocationID", "pickup_month") \
                       .orderBy("tpep_pickup_datetime") \
                       .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    w_zone_total = Window.partitionBy("PULocationID")

    df_windowed = df \
        .withColumn("fare_rank_in_zone",
            dense_rank().over(w_zone)) \
        .withColumn("running_fare_in_zone",
            spark_round(spark_sum("fare_amount").over(w_zone_day), 2)) \
        .withColumn("zone_avg_fare",
            spark_round(avg("fare_amount").over(w_zone_total), 2)) \
        .withColumn("fare_vs_zone_avg_pct",
            spark_round(
                (col("fare_amount") - col("zone_avg_fare")) * 100.0 /
                col("zone_avg_fare"),
            1)) \
        .withColumn("prev_trip_duration",
            lag("trip_duration_minutes", 1).over(w_zone))

    logger.info("Window functions applied")
    return df_windowed

def create_summary(df: DataFrame) -> DataFrame:
  
    summary = df.groupBy("PULocationID", "pickup_month", "pickup_year") \
        .agg(
            count("*").alias("total_trips"),
            spark_round(spark_sum("fare_amount"), 2).alias("total_revenue"),
            spark_round(avg("fare_amount"), 2).alias("avg_fare"),
            spark_round(avg("trip_distance"), 2).alias("avg_distance"),
            spark_round(avg("trip_duration_minutes"), 1).alias("avg_duration_min"),
            spark_round(avg("speed_mph"), 1).alias("avg_speed_mph"),
            spark_max("fare_amount").alias("max_fare"),
            count(when(col("is_weekend"), True)).alias("weekend_trips")
        ) \
        .withColumn("revenue_per_trip",
            spark_round(col("total_revenue") / col("total_trips"), 2)) \
        .orderBy(col("total_revenue").desc())

    logger.info(f"Summary zones: {summary.count()}")
    return summary

def transform_all(spark: SparkSession, input_path: str) -> dict:
    logger.info("=== Starting transformation ===")

    # Read raw data
    df_raw = spark.read.parquet(input_path)
    logger.info(f"Schema: {df_raw.columns}")

    # Apply transformations in order
    df_clean    = clean_raw_data(df_raw)
    df_enriched = enrich_data(df_clean)
    df_windowed = apply_window_functions(df_enriched)
    df_summary  = create_summary(df_enriched)

    logger.info("=== Transformation complete ===")
    return {
        "trips":   df_windowed,
        "summary": df_summary
    }