import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

from spark.common.logging_utils import get_logger
from spark.common.validation import validate_events

SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("event_ts", StringType(), False),
    StructField("amount", DoubleType(), True),
    StructField("country", StringType(), True),
])

def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("scalable-batch-analytics-pipeline")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

def read_checkpoint(path: Path):
    if not path.exists():
        return None
    return json.loads(path.read_text()).get("last_event_ts")

def write_checkpoint(path: Path, value: str):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"last_event_ts": value}, indent=2))

def write_report(path: Path, report: dict):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, default=str))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/raw/events")
    parser.add_argument("--lake", default="data/lake")
    parser.add_argument("--state", default="state/events_checkpoint.json")
    parser.add_argument("--reports", default="reports")
    args = parser.parse_args()

    logger = get_logger("batch_pipeline")
    spark = build_spark()
    started = datetime.now(timezone.utc)
    logger.info("Starting batch pipeline")

    input_path = Path(args.input)
    lake = Path(args.lake)
    state_path = Path(args.state)
    reports = Path(args.reports)

    raw = spark.read.option("header", True).schema(SCHEMA).csv(str(input_path))
    bronze = (
        raw
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_year", F.year("event_ts"))
        .withColumn("event_month", F.month("event_ts"))
    )

    checkpoint = read_checkpoint(state_path)
    incremental = bronze
    if checkpoint:
        incremental = bronze.filter(F.col("event_ts") > F.to_timestamp(F.lit(checkpoint)))
        logger.info("Incremental checkpoint applied: %s", checkpoint)
    else:
        logger.info("No checkpoint found; running initial load")

    incoming_count = incremental.count()
    logger.info("Rows selected for this run: %s", incoming_count)

    if incoming_count == 0:
        report = {
            "status": "success",
            "message": "No new records",
            "input_rows": 0,
            "checkpoint": checkpoint,
        }
        write_report(reports / "latest_run.json", report)
        spark.stop()
        return

    (
        incremental.write
        .mode("append")
        .partitionBy("event_year", "event_month", "event_date")
        .parquet(str(lake / "bronze" / "events"))
    )

    silver = (
        incremental
        .dropDuplicates(["event_id"])
        .filter(F.col("event_id").isNotNull() & F.col("user_id").isNotNull())
        .filter(F.col("amount") >= 0)
        .withColumn("amount", F.round(F.coalesce(F.col("amount"), F.lit(0.0)), 2))
        .withColumn("processed_at", F.current_timestamp())
    )

    validation = validate_events(silver)
    write_report(reports / "silver_validation.json", validation)
    if not validation["passed"]:
        raise ValueError(f"Silver validation failed: {validation}")

    (
        silver.write
        .mode("append")
        .partitionBy("event_year", "event_month", "event_date")
        .parquet(str(lake / "silver" / "events"))
    )

    gold_daily = (
        silver.groupBy("event_date", "country", "event_type")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("user_id").alias("unique_users"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
        )
        .withColumn("modeled_at", F.current_timestamp())
    )

    (
        gold_daily.write
        .mode("overwrite")
        .partitionBy("event_date")
        .parquet(str(lake / "gold" / "daily_event_metrics"))
    )

    latest_ts = incremental.agg(F.max("event_ts").alias("latest")).first()["latest"]
    write_checkpoint(state_path, latest_ts.isoformat())

    ended = datetime.now(timezone.utc)
    run_report = {
        "status": "success",
        "architecture": ["bronze", "silver", "gold"],
        "input_rows": incoming_count,
        "silver_rows": silver.count(),
        "gold_rows": gold_daily.count(),
        "checkpoint_before": checkpoint,
        "checkpoint_after": latest_ts.isoformat(),
        "started_at": started.isoformat(),
        "ended_at": ended.isoformat(),
        "duration_seconds": (ended - started).total_seconds(),
        "validation": validation,
    }
    write_report(reports / "latest_run.json", run_report)
    logger.info("Pipeline completed successfully: %s", run_report)
    spark.stop()

if __name__ == "__main__":
    main()
