"""Predict the entire day/hour/category grid in Spark and atomically refresh Redis."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import partial
import json
import os
from pathlib import Path
import sys
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from part3.processing.ml.model_utils import DEFAULT_MODELS_DIR, latest_model
from part4.processing.cache.cache_utils import (
    INDEX_KEY, LOCK_KEY, META_KEY, PUBLISH_SCRIPT, RELEASE_SCRIPT, cache_client, cache_url,
)


def write_partition(rows, *, url: str, staging_key: str, staging_ttl: int) -> None:
    """Run on Spark workers; retries overwrite identical hash fields safely."""
    import math
    import redis

    client = redis.Redis.from_url(
        url, decode_responses=True, socket_connect_timeout=5, socket_timeout=30,
    )
    batch = {}

    def flush() -> None:
        if batch:
            # HSET is batched; no per-request model invocation or Redis connection.
            with client.pipeline(transaction=True) as pipe:
                pipe.hset(staging_key, mapping=batch)
                pipe.expire(staging_key, staging_ttl)
                pipe.execute()
            batch.clear()

    try:
        for row in rows:
            value = float(row.prediction)
            if not math.isfinite(value):
                raise ValueError("Spark produced a non-finite prediction.")
            batch[row.cache_key] = repr(max(0.0, value))
            if len(batch) >= 256:
                flush()
        flush()
    finally:
        client.close()


def refresh(models_dir: Path = DEFAULT_MODELS_DIR, ttl: int = 300) -> dict:
    if ttl <= 0:
        raise ValueError("Cache TTL must be positive.")
    client = cache_client()
    token = uuid4().hex
    staging_key = f"__orders_cache__:staging:{token}"
    lease_seconds = 900
    spark = None
    acquired = False
    try:
        acquired = bool(client.set(LOCK_KEY, token, nx=True, ex=lease_seconds))
        if not acquired:
            return {"event": "cache_refresh_skipped", "reason": "another refresh is running"}

        metadata, model_path = latest_model(models_dir)
        categories = metadata["categories"]
        expected_count = 7 * 24 * len(categories)
        # Publication is O(number of predictions) and briefly blocks standalone Redis.
        # This finite prediction domain is deliberate; larger deployments should
        # publish versioned namespaces and switch a pointer instead.
        if expected_count > 100_000:
            raise ValueError("Cache grid exceeds the 100,000-key safety limit for atomic publication.")

        from pyspark.ml import PipelineModel
        from pyspark.sql import functions as F
        from pipeline.common import spark_session

        spark = spark_session("orders-cache-refresh")
        model = PipelineModel.load(str(model_path))
        days = spark.range(7).select(F.col("id").cast("double").alias("day_of_week"))
        hours = spark.range(24).select(F.col("id").cast("double").alias("hour_of_day"))
        category_frame = spark.createDataFrame([(name,) for name in categories], "category string")
        grid = days.crossJoin(hours).crossJoin(category_frame)
        predictions = model.transform(grid).select(
            F.concat_ws(
                ":", F.col("day_of_week").cast("int").cast("string"),
                F.col("hour_of_day").cast("int").cast("string"), F.col("category"),
            ).alias("cache_key"),
            F.col("prediction"),
        )
        predictions.foreachPartition(partial(
            write_partition, url=cache_url(), staging_key=staging_key, staging_ttl=lease_seconds,
        ))
        # Only key names are brought back to the driver; prediction rows were sent
        # to Redis directly by Spark workers. The exact key set guards publication.
        new_keys = sorted(client.hkeys(staging_key))
        if len(new_keys) != expected_count:
            raise RuntimeError(f"Expected {expected_count} staged predictions, got {len(new_keys)}.")
        obsolete_keys = sorted(set(client.smembers(INDEX_KEY)) - set(new_keys))
        cache_metadata = {
            "model_version": metadata["version"],
            "model_trained_at": metadata["trained_at"],
            "refreshed_at": datetime.now(timezone.utc).isoformat(),
            "prediction_count": expected_count,
            "categories": categories,
            "ttl_seconds": ttl,
        }
        keys = [staging_key, LOCK_KEY, META_KEY, INDEX_KEY, *new_keys, *obsolete_keys]
        count = client.eval(
            PUBLISH_SCRIPT, len(keys), *keys,
            token, expected_count, json.dumps(cache_metadata), ttl,
        )
        return {"event": "cache_refreshed", "published_keys": count, **cache_metadata}
    finally:
        if spark is not None:
            spark.stop()
        try:
            if acquired:
                client.delete(staging_key)
                client.eval(RELEASE_SCRIPT, 1, LOCK_KEY, token)
        finally:
            client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--models-dir", type=Path, default=DEFAULT_MODELS_DIR)
    parser.add_argument("--ttl", type=int, default=int(os.environ.get("CACHE_TTL_SECONDS", "300")))
    args = parser.parse_args()
    result = refresh(args.models_dir, args.ttl)
    if "categories" in result:
        result["category_count"] = len(result.pop("categories"))
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
