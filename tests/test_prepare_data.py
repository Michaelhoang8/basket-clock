import csv
from pathlib import Path

import pytest

from part0.prepare_data import arrive, split_dataset


@pytest.fixture
def prepared(tmp_path):
    source = tmp_path / "source.csv"
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["order_id", "order_dow", "order_hour_of_day", "days_since_prior_order", "fresh fruit", "milk"])
        for day in range(7):
            writer.writerow([day + 1, day, 10, "", day + 1, 2])
    manifest = split_dataset(source, tmp_path)
    return tmp_path, source, manifest


def test_split_preserves_quantities_and_category_names(prepared):
    root, source, manifest = prepared
    assert manifest["orders"] == 7
    assert manifest["total_items"] == 42
    assert manifest["categories"] == ["fresh fruit", "milk"]
    assert manifest["orders_per_day"] == {str(day): 1 for day in range(7)}
    for day in range(7):
        target = root / f"part1/data/raw/{day}/orders_{day}.csv"
        with target.open(newline="", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        assert len(rows) == 1
        assert rows[0]["order_dow"] == str(day)
        assert rows[0]["fresh fruit"] == str(day + 1)
    assert split_dataset(source, root) == manifest


def test_arrivals_are_idempotent_complete_and_support_multiple_days(prepared):
    root, _, _ = prepared
    assert arrive(root, [0, 1, 2]) == [0, 1, 2]
    assert arrive(root, [0, 1, 2]) == []
    assert arrive(root, [4, 3, 3]) == [3, 4]
    arrivals = root / "part2/data/incremental/raw"
    assert sorted(path.name for path in arrivals.iterdir()) == ["0", "1", "2", "3", "4"]
    for day in range(5):
        assert (arrivals / f"{day}/orders_{day}.csv").read_bytes() == (root / f"part1/data/raw/{day}/orders_{day}.csv").read_bytes()
    assert not list(root.rglob(".arrival-*"))


def test_conflicting_arrival_is_preserved(prepared):
    root, _, _ = prepared
    arrive(root, [3])
    target = root / "part2/data/incremental/raw/3/orders_3.csv"
    target.write_text("user data", encoding="utf-8")
    with pytest.raises(FileExistsError, match="Refusing to replace"):
        arrive(root, [3])
    assert target.read_text(encoding="utf-8") == "user data"


def test_invalid_input_never_publishes_split(prepared):
    root, source, _ = prepared
    other_root = root / "invalid_case"
    source.write_text(source.read_text(encoding="utf-8").replace("1,0,10,,1,2", "1,0,10,,-1,2"), encoding="utf-8")
    with pytest.raises(ValueError, match="negative item count"):
        split_dataset(source, other_root)
    assert not (other_root / "part1/data/raw").exists()


def test_conflicting_split_is_preserved(prepared):
    root, source, _ = prepared
    target = root / "part1/data/raw/6/orders_6.csv"
    target.write_text("user data", encoding="utf-8")
    with pytest.raises(FileExistsError, match="Refusing to overwrite"):
        split_dataset(source, root)
    assert target.read_text(encoding="utf-8") == "user data"
