"""Build docs/data/results.json from a completed local run.

Usage:
  python scripts/build_results.py --root PATH_TO_COMPLETED_RUN

PATH_TO_COMPLETED_RUN is a project folder after the full pipeline has run
(part0/data/orders.csv, part1/data/processed/orders.csv and part3/models).
The JSON feeds the static results page in docs/.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
from pathlib import Path

DAYS = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", required=True)
    ap.add_argument("--out", default="docs/data/results.json")
    args = ap.parse_args()
    root = Path(args.root)

    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("results")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    latest = json.loads((root / "part3/models/latest.json").read_text())
    model = PipelineModel.load(str(root / "part3/models" / latest["model_path"]))

    agg_files = glob.glob(str(root / "part1/data/processed/orders.csv/part-*.csv"))
    agg = spark.read.csv(agg_files, header=True, inferSchema=True)

    scored = model.transform(agg.withColumn("total_count", F.col("items_count").cast("double")))
    rows = scored.select("day_of_week", "hour_of_day", "category", "items_count", "prediction").toPandas()

    # Baselines a model has to beat: one global average, and each category's own average.
    rows["global_mean"] = rows["items_count"].mean()
    rows["category_mean"] = rows.groupby("category")["items_count"].transform("mean")

    def mae(col: str) -> float:
        return float((rows[col] - rows["items_count"]).abs().mean())

    metrics = {
        "rows": int(len(rows)),
        "mae_model": round(mae("prediction"), 3),
        "mae_category_mean": round(mae("category_mean"), 3),
        "mae_global_mean": round(mae("global_mean"), 3),
        "note": "In-sample: the saved model was trained on all 21,574 aggregate rows, so these errors describe fit, not performance on unseen weeks.",
    }

    orders = spark.read.csv(str(root / "part0/data/orders.csv"), header=True, inferSchema=True).toPandas()
    meta = {"order_id", "order_dow", "order_hour_of_day", "days_since_prior_order"}
    cats = [c for c in orders.columns if c not in meta]

    heat = rows.groupby(["day_of_week", "hour_of_day"])["items_count"].sum()
    heatmap = [[int(heat.get((d, h), 0)) for h in range(24)] for d in range(7)]
    order_counts = orders.groupby(["order_dow", "order_hour_of_day"]).size()
    orders_heat = [[int(order_counts.get((d, h), 0)) for h in range(24)] for d in range(7)]

    totals = rows.groupby("category")["items_count"].sum().sort_values(ascending=False)
    top = list(totals.index[:12])

    series = {}
    for cat in top[:6]:
        sub = rows[rows.category == cat].groupby("hour_of_day")[["items_count", "prediction"]].sum()
        series[cat] = {
            "actual": [int(sub["items_count"].get(h, 0)) for h in range(24)],
            "predicted": [round(float(sub["prediction"].get(h, 0.0)), 2) for h in range(24)],
        }

    out = {
        "source": {
            "dataset": "Orders Data (Kaggle, Karthick Veerakumar)",
            "orders": int(len(orders)),
            "categories": len(cats),
            "items": int(rows["items_count"].sum()),
            "groups": int(len(rows)),
        },
        "days": DAYS,
        "items_heatmap": heatmap,
        "orders_heatmap": orders_heat,
        "top_categories": [{"category": c, "items": int(totals[c])} for c in top],
        "hourly": series,
        "model": {
            "version": latest["version"],
            "algorithm": latest["algorithm"],
            "features": latest["features"],
            "trained_at": latest["trained_at"],
            **metrics,
        },
    }
    for name in ("run_summary.json", "aggregation_verification.json"):
        path = Path("evidence") / name
        if path.exists():
            out[name.removesuffix(".json")] = json.loads(path.read_text())

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    Path(args.out).write_text(json.dumps(out, indent=1))
    print(json.dumps(metrics, indent=1))
    spark.stop()


if __name__ == "__main__":
    main()
