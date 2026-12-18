"""Part 1: full aggregation of all seven daily input files."""
import argparse
from pathlib import Path
from uuid import uuid4

from pipeline.common import ROOT, aggregate_orders, data_lock, log_event, raw_files, remove_tree, spark_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=ROOT / "part1/data/raw")
    parser.add_argument("--output", type=Path, default=ROOT / "part1/data/processed/orders.csv")
    args = parser.parse_args()
    with data_lock():
        files = raw_files(args.raw, range(7))
        spark = spark_session("part1-full-aggregation")
        staging = args.output.parent / f"_full_{uuid4().hex}"
        try:
            totals = aggregate_orders(spark, files).cache()
            count = totals.count()
            totals.orderBy("day_of_week", "hour_of_day", "category").write.mode("error").option("header", True).csv(str(staging))
            args.output.parent.mkdir(parents=True, exist_ok=True)
            remove_tree(args.output, args.output.parent)
            staging.replace(args.output)
            log_event(event="full_complete", files=len(files), rows=count, output=args.output)
        finally:
            spark.stop()
            remove_tree(staging, args.output.parent)


if __name__ == "__main__":
    main()
