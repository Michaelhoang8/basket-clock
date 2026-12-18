"""Compare each emitted aggregate with an independent Python sum of raw item counts."""
from collections import defaultdict
import csv
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
METADATA = {"order_id", "order_dow", "order_hour_of_day", "days_since_prior_order"}


def expected(raw):
    counts = defaultdict(int)
    orders = 0
    for file in sorted(raw.glob("[0-6]/*.csv")):
        with file.open(newline="", encoding="utf-8-sig") as stream:
            for row in csv.DictReader(stream):
                orders += 1
                for category, count in row.items():
                    if category not in METADATA:
                        counts[(int(row["order_dow"]), int(row["order_hour_of_day"]), category)] += int(count)
    return dict(counts), orders


def actual(processed):
    counts = {}
    for file in processed.rglob("*.csv"):
        with file.open(newline="", encoding="utf-8") as stream:
            for row in csv.DictReader(stream):
                key = (int(row["day_of_week"]), int(row["hour_of_day"]), row["category"])
                assert key not in counts, f"Duplicate group {key} in {processed}"
                counts[key] = int(row["items_count"])
    return counts


def main():
    results = {}
    for name, raw, processed in [
        ("full", ROOT / "part1/data/raw", ROOT / "part1/data/processed/orders.csv"),
        ("incremental", ROOT / "part2/data/incremental/raw", ROOT / "part2/data/incremental/processed/orders.csv"),
    ]:
        reference, orders = expected(raw)
        emitted = actual(processed)
        assert emitted == reference, f"{name} output differs from independent reference"
        results[name] = {"orders": orders, "groups": len(emitted), "items": sum(emitted.values()), "exact_match": True}
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
