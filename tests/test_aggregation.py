import csv

import pytest

from pipeline.common import aggregate_orders, spark_session


@pytest.fixture(scope="module")
def spark():
    session = spark_session("test-aggregation")
    yield session
    session.stop()


def write_csv(root, day, rows, *, name="orders.csv", header=None):
    path = root / str(day) / name
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header or ["order_id", "order_dow", "order_hour_of_day", "days_since_prior_order", "fresh fruit", "milk"])
        writer.writerows(rows)
    return path


def test_aggregation_sums_items_across_orders_and_files(spark, tmp_path):
    files = [
        write_csv(tmp_path, 0, [[1, 0, 10, "", 3, 2], [2, 0, 10, 4, 4, 0]]),
        write_csv(tmp_path, 0, [[3, 0, 10, 5, 2, 1], [4, 0, 11, 6, 0, 5]], name="more.csv"),
        write_csv(tmp_path, 1, [[5, 1, 10, 7, 8, 0]]),
    ]
    output = aggregate_orders(spark, files)
    assert output.columns == ["day_of_week", "hour_of_day", "category", "items_count"]
    result = {(row.day_of_week, row.hour_of_day, row.category): row.items_count for row in output.collect()}
    assert result == {
        (0, 10, "fresh fruit"): 9,
        (0, 10, "milk"): 3,
        (0, 11, "fresh fruit"): 0,
        (0, 11, "milk"): 5,
        (1, 10, "fresh fruit"): 8,
        (1, 10, "milk"): 0,
    }
    assert sum(result.values()) == 25


def test_metadata_columns_are_not_categories(spark, tmp_path):
    header = ["order_id", "user_id", "eval_set", "order_number", "order_dow", "order_hour_of_day", "days_since_prior_order", "Unnamed: 0", "bread"]
    file = write_csv(tmp_path, 2, [[999, 100, "prior", 12, 2, 8, "", 0, 6]], header=header)
    rows = aggregate_orders(spark, [file]).collect()
    assert [row.asDict() for row in rows] == [{"day_of_week": 2, "hour_of_day": 8, "category": "bread", "items_count": 6}]


def test_valid_integer_numeric_notation_is_not_lost_during_cast(spark, tmp_path):
    file = write_csv(tmp_path, 0, [[1, "0.0", "1e1", "", "1e2", "3.0"]])
    result = {row.category: row.items_count for row in aggregate_orders(spark, [file]).collect()}
    assert result == {"fresh fruit": 100, "milk": 3}


@pytest.mark.parametrize("day,hour,count", [(0, 10, -1), (0, 10, "1.5"), (0, 10, "bad"), (0, 10, ""), (0, 24, 1), (7, 10, 1)])
def test_malformed_counts_and_time_are_rejected(spark, tmp_path, day, hour, count):
    file = write_csv(tmp_path, 0, [[1, day, hour, "", count, 2]])
    with pytest.raises(ValueError, match="Invalid day/hour/category"):
        aggregate_orders(spark, [file])


def test_misfiled_day_is_rejected(spark, tmp_path):
    file = write_csv(tmp_path, 0, [[1, 1, 10, "", 3, 2]])
    with pytest.raises(ValueError, match="matching 0..6 day folder"):
        aggregate_orders(spark, [file])


def test_incompatible_headers_are_rejected_before_spark_read(spark, tmp_path):
    first = write_csv(tmp_path, 0, [[1, 0, 10, "", 3, 2]])
    second = write_csv(tmp_path, 1, [[1, 10, 2]], header=["order_dow", "order_hour_of_day", "bread"])
    with pytest.raises(ValueError, match="same header"):
        aggregate_orders(spark, [first, second])
