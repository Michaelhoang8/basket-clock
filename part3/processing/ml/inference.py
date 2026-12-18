"""Predict item quantity for one day, hour and category using the saved Spark model."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from part3.processing.ml.model_utils import (
    DEFAULT_MODELS_DIR, latest_model, prediction_value, validate_request,
)


def predict(day: int, hour: int, category: str, models_dir: Path = DEFAULT_MODELS_DIR) -> dict:
    validate_request(day, hour, category)
    metadata, model_path = latest_model(models_dir)
    if category not in metadata["categories"]:
        raise ValueError(f"Unknown category {category!r}. Use an exact category from latest.json.")

    from pyspark.ml import PipelineModel
    from pipeline.common import spark_session

    spark = spark_session("orders-inference")
    try:
        model = PipelineModel.load(str(model_path))
        request = spark.createDataFrame(
            [(float(day), float(hour), category)],
            "day_of_week double, hour_of_day double, category string",
        )
        result = model.transform(request).select("prediction").first()
        return {
            "day_of_week": day,
            "hour_of_day": hour,
            "category": category,
            "predicted_items": prediction_value(result.prediction),
            "model_version": metadata["version"],
            "source": "model",
        }
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day_of_week", type=int)
    parser.add_argument("hour_of_day", type=int)
    parser.add_argument("category", help="Quote category names that contain spaces")
    parser.add_argument("--models-dir", type=Path, default=DEFAULT_MODELS_DIR)
    args = parser.parse_args()
    try:
        result = predict(args.day_of_week, args.hour_of_day, args.category, args.models_dir)
    except (ValueError, FileNotFoundError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        raise SystemExit(2) from exc
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
