"""Retrain a Spark regression pipeline on the entire committed processed dataset."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from pipeline.common import data_lock, processed_data_path, read_processed, spark_session
from part3.processing.ml.model_utils import DEFAULT_MODELS_DIR, atomic_json


def train(input_path: Path | None = None, models_dir: Path = DEFAULT_MODELS_DIR) -> dict:
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
    from pyspark.ml.regression import RandomForestRegressor
    from pyspark.sql import functions as F

    # The same lock protects incremental commits. Hold it through the Spark actions:
    # Spark reads lazily, so locking only DataFrame construction would not suffice.
    with data_lock():
        source = Path(input_path) if input_path else processed_data_path()
        spark = spark_session("orders-train")
        data = None
        try:
            data = read_processed(spark, source).select(
                F.col("day_of_week").cast("double").alias("day_of_week"),
                F.col("hour_of_day").cast("double").alias("hour_of_day"),
                F.col("category"),
                F.col("items_count").cast("double").alias("total_count"),
            ).cache()
            count = data.count()
            if count == 0:
                raise ValueError("The processed dataset is empty; aggregate data before training.")
            invalid = data.filter(
                F.col("day_of_week").isNull()
                | ~F.col("day_of_week").between(0, 6)
                | (F.col("day_of_week") != F.floor("day_of_week"))
                | F.col("hour_of_day").isNull()
                | ~F.col("hour_of_day").between(0, 23)
                | (F.col("hour_of_day") != F.floor("hour_of_day"))
                | F.col("category").isNull()
                | (F.length(F.trim("category")) == 0)
                | F.col("total_count").isNull()
                | F.isnan("total_count")
                | (F.abs(F.col("total_count")) == float("inf"))
                | (F.col("total_count") < 0)
            ).limit(1).count()
            if invalid:
                raise ValueError("Processed data contains invalid features or item totals.")

            categories = [row.category for row in data.select("category").distinct().orderBy("category").collect()]
            pipeline = Pipeline(stages=[
                StringIndexer(
                    inputCol="category", outputCol="category_index",
                    stringOrderType="alphabetAsc", handleInvalid="error",
                ),
                OneHotEncoder(
                    inputCol="category_index", outputCol="category_vector", dropLast=False,
                ),
                VectorAssembler(
                    inputCols=["day_of_week", "hour_of_day", "category_vector"],
                    outputCol="features", handleInvalid="error",
                ),
                RandomForestRegressor(
                    featuresCol="features", labelCol="total_count", predictionCol="prediction",
                    numTrees=20, maxDepth=7, maxBins=32, seed=42,
                ),
            ])
            model = pipeline.fit(data)
            trained_at = datetime.now(timezone.utc)
            version = trained_at.strftime("%Y%m%dT%H%M%S%fZ") + "-" + uuid4().hex[:8]
            relative_path = Path("versions") / version / "model"
            destination = Path(models_dir) / relative_path
            destination.parent.mkdir(parents=True, exist_ok=False)
            model.write().save(str(destination))
            metadata = {
                "version": version,
                "model_path": relative_path.as_posix(),
                "trained_at": trained_at.isoformat(),
                "categories": categories,
                "training_rows": count,
                "training_input": str(source),
                "features": ["day_of_week", "hour_of_day", "category"],
                "source_target": "items_count",
                "label_column": "total_count",
                "algorithm": "Spark RandomForestRegressor",
            }
            atomic_json(destination.parent / "metadata.json", metadata)
            # Readers never observe a partly written model. Previous versions remain
            # valid for inference/cache refresh processes that already selected them.
            atomic_json(Path(models_dir) / "latest.json", metadata)
            return metadata
        finally:
            if data is not None:
                data.unpersist()
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, help="Processed Spark CSV directory (default: incremental, then full)")
    parser.add_argument("--models-dir", type=Path, default=DEFAULT_MODELS_DIR)
    args = parser.parse_args()
    metadata = train(args.input, args.models_dir)
    summary = {key: value for key, value in metadata.items() if key != "categories"}
    print(json.dumps({"event": "model_trained", "category_count": len(metadata["categories"]), **summary}), flush=True)


if __name__ == "__main__":
    main()
