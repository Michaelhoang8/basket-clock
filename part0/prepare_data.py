"""Download the real Orders dataset, split all days, and simulate atomic arrivals.

Uses only Python's standard library, so it also runs directly on Windows.
Existing matching files are left untouched; conflicting data is never overwritten.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import urllib.request
import zipfile

DATASET_URL = "https://www.kaggle.com/datasets/karthickveerakumar/orders-data"
DOWNLOAD_URL = "https://www.kaggle.com/api/v1/datasets/download/karthickveerakumar/orders-data"
METADATA = {"order_id", "order_dow", "order_hour_of_day", "days_since_prior_order"}
ROOT = Path(__file__).resolve().parents[1]


def sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def download(root: Path) -> Path:
    """Fetch the public archive and extract its single CSV without trusting ZIP paths."""
    data_dir = root / "part0/data"
    data_dir.mkdir(parents=True, exist_ok=True)
    source = data_dir / "orders.csv"
    if source.exists():
        return source
    archive = data_dir / "orders-data.zip"
    if not archive.exists():
        request = urllib.request.Request(DOWNLOAD_URL, headers={"User-Agent": "orders-pipeline/1.0"})
        temporary = archive.with_suffix(".download")
        try:
            with urllib.request.urlopen(request, timeout=120) as response, temporary.open("wb") as output:
                shutil.copyfileobj(response, output)
            if not zipfile.is_zipfile(temporary):
                raise ValueError("Kaggle did not return a ZIP. Download the CSV manually and use --source PATH.")
            os.replace(temporary, archive)
        finally:
            temporary.unlink(missing_ok=True)
    with zipfile.ZipFile(archive) as zipped:
        names = [name for name in zipped.namelist() if name.lower().endswith(".csv")]
        if len(names) != 1:
            raise ValueError(f"Expected one CSV in the dataset archive, found: {names}")
        temporary = source.with_suffix(".download")
        try:
            with zipped.open(names[0]) as input_file, temporary.open("wb") as output:
                shutil.copyfileobj(input_file, output)
            os.replace(temporary, source)
        finally:
            temporary.unlink(missing_ok=True)
    return source


def publish_day(source: Path, raw_root: Path, day: int) -> bool:
    """Expose the complete folder with one rename, never a half-written CSV."""
    target_dir = raw_root / str(day)
    target = target_dir / f"orders_{day}.csv"
    if target_dir.exists():
        if target.is_file() and sha256(target) == sha256(source):
            return False
        raise FileExistsError(f"Refusing to replace conflicting data in {target_dir}")
    raw_root.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=f".arrival-{day}-", dir=raw_root))
    try:
        shutil.copyfile(source, temporary / target.name)
        try:
            temporary.rename(target_dir)
        except FileExistsError:
            if target.is_file() and sha256(target) == sha256(source):
                return False
            raise
    finally:
        if temporary.exists():
            # temporary was created above inside raw_root; never remove an arrival folder.
            shutil.rmtree(temporary)
    return True


def split_dataset(source: Path, root: Path) -> dict:
    """Validate and split all seven weekdays while preserving item quantities."""
    raw_root = root / "part1/data/raw"
    raw_root.parent.mkdir(parents=True, exist_ok=True)
    counts = {str(day): 0 for day in range(7)}
    total_items = 0
    order_ids: set[str] = set()
    with tempfile.TemporaryDirectory(prefix=".split-", dir=raw_root.parent) as staging:
        stage = Path(staging)
        with source.open(encoding="utf-8-sig", newline="") as input_file:
            reader = csv.DictReader(input_file)
            columns = reader.fieldnames or []
            if len(columns) != len(set(columns)):
                raise ValueError("CSV header contains duplicate names")
            if not {"order_dow", "order_hour_of_day"}.issubset(columns):
                raise ValueError("Dataset must contain order_dow and order_hour_of_day")
            categories = [column for column in columns if column not in METADATA]
            if not categories:
                raise ValueError("Dataset has no category columns")
            handles = [(stage / f"orders_{day}.csv").open("w", encoding="utf-8", newline="") for day in range(7)]
            try:
                writers = [csv.DictWriter(handle, fieldnames=columns) for handle in handles]
                for writer in writers:
                    writer.writeheader()
                for line_number, row in enumerate(reader, start=2):
                    try:
                        day = int(row["order_dow"])
                        hour = int(row["order_hour_of_day"])
                        if not 0 <= day <= 6 or not 0 <= hour <= 23:
                            raise ValueError("day/hour outside valid ranges")
                        values = [int(row[category]) for category in categories]
                        if any(value < 0 for value in values):
                            raise ValueError("negative item count")
                        if "order_id" in row:
                            if not row["order_id"] or row["order_id"] in order_ids:
                                raise ValueError("missing or duplicate order_id")
                            order_ids.add(row["order_id"])
                        writers[day].writerow(row)
                    except (TypeError, ValueError, KeyError) as exc:
                        raise ValueError(f"Invalid source CSV row {line_number}: {exc}") from exc
                    counts[str(day)] += 1
                    total_items += sum(values)
            finally:
                for handle in handles:
                    handle.close()
        if not all(counts.values()):
            raise ValueError(f"The source must contain every weekday; counts: {counts}")
        # Check all destinations before publishing any changed day.
        for day in range(7):
            target_dir = raw_root / str(day)
            target = target_dir / f"orders_{day}.csv"
            if target_dir.exists() and (not target.is_file() or sha256(target) != sha256(stage / target.name)):
                raise FileExistsError(f"Refusing to overwrite {target_dir}; use a fresh --root for a different dataset")
        for day in range(7):
            publish_day(stage / f"orders_{day}.csv", raw_root, day)
    manifest = {
        "dataset_url": DATASET_URL,
        "download_url": DOWNLOAD_URL,
        "source_sha256": sha256(source),
        "orders": sum(counts.values()),
        "orders_per_day": counts,
        "category_count": len(categories),
        "categories": categories,
        "total_items": total_items,
    }
    manifest_path = root / "part0/data/manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def arrive(root: Path, days: list[int]) -> list[int]:
    added = []
    for day in sorted(set(days)):
        source = root / f"part1/data/raw/{day}/orders_{day}.csv"
        if not source.is_file():
            raise FileNotFoundError(f"Split the source data first: missing {source}")
        if publish_day(source, root / "part2/data/incremental/raw", day):
            added.append(day)
    return added


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT, help="Project root (default: this repository)")
    parser.add_argument("--source", type=Path, help="Use an existing Orders CSV instead of downloading")
    parser.add_argument("--download", action="store_true", help="Download the public dataset if missing")
    parser.add_argument("--arrive", type=int, nargs="+", choices=range(7), help="Atomically add these already-split days to incremental input")
    args = parser.parse_args()
    root = args.root.resolve()
    if args.arrive is not None:
        if args.source or args.download:
            parser.error("--arrive cannot be combined with --source or --download")
        print(json.dumps({"new_days": arrive(root, args.arrive)}))
        return
    source = args.source.resolve() if args.source else root / "part0/data/orders.csv"
    if args.download or (args.source is None and not source.exists()):
        source = download(root)
    manifest = split_dataset(source, root)
    new_days = arrive(root, [0, 1, 2])
    print(json.dumps({key: value for key, value in manifest.items() if key != "categories"}, indent=2))
    print(json.dumps({"initial_new_days": new_days, "note": "Existing later arrivals are preserved on repeated setup."}))


if __name__ == "__main__":
    main()
