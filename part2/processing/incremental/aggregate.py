"""Part 2: append new day partitions with a retry-safe Redis checkpoint."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from uuid import uuid4

from pipeline.common import ROOT, aggregate_orders, data_lock, log_event, raw_files, redis_client, remove_tree, spark_session

STATE_KEY = "orders:incremental:state"
LAST_DAY_KEY = "orders:last_processed_day"


def high_watermark(days):
    """Last contiguous day, so an out-of-order arrival never hides a missing day."""
    last = -1
    while last + 1 in days:
        last += 1
    return last


def run(raw, output):
    client = redis_client()
    with data_lock():
        available = {int(p.name) for p in raw.iterdir()
                     if p.is_dir() and p.name in set(map(str, range(7))) and any(p.glob("*.csv"))} if raw.exists() else set()
        state_text = client.get(STATE_KEY)
        state = json.loads(state_text) if state_text else None
        done = set(state["processed_days"]) if state else set()
        if not done.issubset(range(7)):
            raise ValueError("Invalid Redis checkpoint; remove the pipeline's checkpoint to rebuild")
        if state and state.get("output") != str(output.resolve()):
            raise ValueError("Redis checkpoint belongs to a different output directory")
        # Lost/deleted output also forces a safe rebuild; no checkpoint may survive it.
        missing_output = any(not (output / f"day_{day}" / "_SUCCESS").exists() for day in done)
        reset = state is None or missing_output or (output / "_COMMITTING").exists()
        if reset:
            client.delete(STATE_KEY, LAST_DAY_KEY)
            done = set()
        new_days = sorted(available - done)
        if not new_days:
            if reset:
                remove_tree(output, output.parent)
            log_event(event="incremental_noop", processed_days=sorted(done), available_days=sorted(available))
            return {"processed_days": sorted(done), "new_days": [], "reset": reset}
        spark = spark_session("part2-incremental-aggregation")
        staging = output.parent / f"_incremental_{uuid4().hex}"
        try:
            totals = aggregate_orders(spark, raw_files(raw, new_days)).cache()
            rows = totals.count()
            # All validation/computation completes before changing committed results.
            for day in new_days:
                (totals.where(totals.day_of_week == day).orderBy("hour_of_day", "category")
                 .coalesce(1).write.mode("error").option("header", True).csv(str(staging / f"day_{day}")))
            if reset:
                remove_tree(output, output.parent)
            output.mkdir(parents=True, exist_ok=True)
            # If the process dies during multi-day publication, readers refuse this
            # incomplete snapshot and the next run rebuilds it from raw data.
            (output / "_COMMITTING").write_text("Pending Redis checkpoint\n", encoding="utf-8")
            for day in new_days:
                destination = output / f"day_{day}"
                # A crash after writing but before SET can leave this day present.
                # Replacing that day's partition makes replay idempotent.
                remove_tree(destination, output)
                (staging / f"day_{day}").replace(destination)
            done.update(new_days)
            checkpoint = {"processed_days": sorted(done), "last_processed_day": high_watermark(done),
                          "output": str(output.resolve()), "schema_version": 1}
            with client.pipeline(transaction=True) as transaction:
                transaction.set(STATE_KEY, json.dumps(checkpoint, sort_keys=True))
                transaction.set(LAST_DAY_KEY, checkpoint["last_processed_day"])
                transaction.execute()
            (output / "_COMMITTING").unlink()
            log_event(event="incremental_complete", new_days=new_days, processed_days=sorted(done),
                      reset=reset, rows=rows, last_processed_day=checkpoint["last_processed_day"])
            return {**checkpoint, "new_days": new_days, "reset": reset}
        finally:
            spark.stop()
            remove_tree(staging, output.parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=ROOT / "part2/data/incremental/raw")
    parser.add_argument("--output", type=Path, default=ROOT / "part2/data/incremental/processed/orders.csv")
    args = parser.parse_args()
    run(args.raw, args.output)


if __name__ == "__main__":
    main()
