"""Configuration, validation and local-filesystem coordination."""
from __future__ import annotations

import csv
import json
import os
import shutil
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(os.environ.get("PIPELINE_ROOT", Path(__file__).resolve().parents[1]))
METADATA_COLUMNS = {"order_id", "user_id", "eval_set", "order_number",
                    "order_dow", "order_hour_of_day", "days_since_prior_order"}


def log_event(**values):
    print(json.dumps(values, sort_keys=True, default=str), flush=True)


def spark_session(app_name):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName(app_name)
             .master(os.environ.get("SPARK_MASTER", "local[2]"))
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.bindAddress", "0.0.0.0")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def redis_client(cache=False):
    import redis
    key = "CACHE_REDIS_URL" if cache else "REDIS_URL"
    default = "redis://redis:6379/1" if cache else "redis://redis:6379/0"
    return redis.Redis.from_url(os.environ.get(key, default), decode_responses=True,
                                socket_connect_timeout=5, socket_timeout=30)


@contextmanager
def data_lock():
    """Serialize data readers/writers on the shared local volume, even after Redis loss."""
    from filelock import FileLock
    lock_dir = ROOT / ".state"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with FileLock(str(lock_dir / "data.lock"), timeout=600):
        yield


def remove_tree(path, boundary):
    """Delete only a descendant of the explicitly supplied output boundary."""
    path, boundary = Path(path).resolve(), Path(boundary).resolve()
    if path == boundary or boundary not in path.parents:
        raise ValueError(f"Refusing to remove path outside output boundary: {path}")
    if path.exists():
        shutil.rmtree(path)


def validate_request(day, hour, category):
    if isinstance(day, bool) or int(day) != day or not 0 <= day <= 6:
        raise ValueError("day_of_week must be an integer from 0 through 6")
    if isinstance(hour, bool) or int(hour) != hour or not 0 <= hour <= 23:
        raise ValueError("hour_of_day must be an integer from 0 through 23")
    if not isinstance(category, str) or not category.strip():
        raise ValueError("category must be a nonempty string")


def processed_data_path():
    incremental = ROOT / "part2/data/incremental/processed/orders.csv"
    if incremental.exists() and any(incremental.glob("day_*/*.csv")):
        return incremental
    return ROOT / "part1/data/processed/orders.csv"


def read_processed(spark, path):
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType, LongType
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"No processed dataset: {path}. Run aggregation first.")
    if (path / "_COMMITTING").exists():
        raise RuntimeError("Incremental publication was interrupted; rerun aggregation before training")
    schema = StructType([StructField("day_of_week", IntegerType(), False),
                         StructField("hour_of_day", IntegerType(), False),
                         StructField("category", StringType(), False),
                         StructField("items_count", LongType(), False)])
    return (spark.read.schema(schema).option("header", True).option("mode", "FAILFAST")
            .option("recursiveFileLookup", True).csv(str(path)))


def raw_files(root, days):
    files = []
    for day in sorted(days):
        found = sorted((Path(root) / str(day)).glob("*.csv"))
        if not found:
            raise ValueError(f"No CSV files for day {day} under {root}")
        files.extend(found)
    return files


def aggregate_orders(spark, files):
    """Sum category item counts, not rows; no SQL query strings are needed."""
    from functools import reduce
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType

    headers = []
    for file in files:
        with Path(file).open(newline="", encoding="utf-8-sig") as stream:
            headers.append(next(csv.reader(stream)))
    if not headers or any(header != headers[0] for header in headers):
        raise ValueError("All raw CSVs must have the same header")
    header = headers[0]
    if len(header) != len(set(header)):
        raise ValueError("Duplicate raw CSV column names")
    if not {"order_dow", "order_hour_of_day"}.issubset(header):
        raise ValueError("Raw CSV requires order_dow and order_hour_of_day")
    categories = [c for c in header if c not in METADATA_COLUMNS and not c.startswith("Unnamed:")]
    if not categories:
        raise ValueError("No category count columns found")
    schema = StructType([StructField(c, StringType(), True) for c in header])
    data = (spark.read.schema(schema).option("header", True).option("mode", "FAILFAST")
            .csv([str(path) for path in files]))
    quoted = lambda name: F.col("`" + name.replace("`", "``") + "`")
    invalid = []
    for name in ["order_dow", "order_hour_of_day", *categories]:
        value = quoted(name).cast("double")
        maximum = 6 if name == "order_dow" else 23 if name == "order_hour_of_day" else 2**53 - 1
        invalid.append(value.isNull() | F.isnan(value) | (value < 0) |
                       (value > maximum) | (value != F.floor(value)))
    if data.where(reduce(lambda a, b: a | b, invalid)).limit(1).count():
        raise ValueError("Invalid day/hour/category value: expected nonnegative integer counts and valid day/hour")
    # Assert that a folder really contains its claimed day before checkpointing it.
    actual = data.select(F.input_file_name().alias("file"), quoted("order_dow").cast("double").cast("int").alias("day"))
    folder_day = F.regexp_extract(F.col("file"), r"/([0-6])/[^/]+[.]csv$", 1).cast("int")
    if actual.where(folder_day.isNull() | (folder_day != F.col("day"))).limit(1).count():
        raise ValueError("Every CSV must be under its matching 0..6 day folder")
    wide = data.select(quoted("order_dow").cast("double").cast("int").alias("day_of_week"),
                       quoted("order_hour_of_day").cast("double").cast("int").alias("hour_of_day"),
                       *[quoted(c).cast("double").cast("long").alias(c) for c in categories])
    long = wide.select("day_of_week", "hour_of_day", F.explode(F.array(*[
        F.struct(F.lit(c).alias("category"), quoted(c).alias("items_count"))
        for c in categories])).alias("item"))
    return (long.select("day_of_week", "hour_of_day", "item.*")
            .groupBy("day_of_week", "hour_of_day", "category")
            .agg(F.sum("items_count").alias("items_count")))
