"""Exercise real Spark/Redis replay behavior against isolated fixture data."""
import csv
from part2.processing.incremental import aggregate


def write_day(raw, day, milk):
    folder = raw / str(day)
    folder.mkdir(parents=True)
    with (folder / f"orders_{day}.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["order_id", "order_dow", "order_hour_of_day", "milk", "fresh fruit"])
        writer.writerow([day + 1, day, 12, milk, 2])


def totals(output):
    result = {}
    for file in output.glob("day_*/*.csv"):
        with file.open(newline="") as stream:
            for row in csv.DictReader(stream):
                key = (int(row["day_of_week"]), int(row["hour_of_day"]), row["category"])
                assert key not in result, f"Duplicate aggregate: {key}"
                result[key] = int(row["items_count"])
    return result


def test_incremental_batch_noop_replay_and_redis_loss(tmp_path, monkeypatch):
    from pipeline.common import redis_client

    client = redis_client()
    # Unique key namespace makes the test safe alongside the demonstration DB.
    prefix = "test:" + tmp_path.name
    monkeypatch.setattr(aggregate, "STATE_KEY", prefix + ":state")
    monkeypatch.setattr(aggregate, "LAST_DAY_KEY", prefix + ":last")
    raw, output = tmp_path / "raw", tmp_path / "processed/orders.csv"
    try:
        for day in [0, 1, 2]:
            write_day(raw, day, day + 3)
        first = aggregate.run(raw, output)
        assert first["new_days"] == [0, 1, 2]
        assert client.get(aggregate.LAST_DAY_KEY) == "2"
        before = {str(p): p.stat().st_mtime_ns for p in output.rglob("*.csv")}
        assert aggregate.run(raw, output)["new_days"] == []
        assert before == {str(p): p.stat().st_mtime_ns for p in output.rglob("*.csv")}

        # Two arrivals are processed together. A gap must not be skipped forever.
        write_day(raw, 4, 7)
        write_day(raw, 5, 8)
        original_checkpoint = client.get(aggregate.STATE_KEY)
        assert aggregate.run(raw, output)["new_days"] == [4, 5]
        assert client.get(aggregate.LAST_DAY_KEY) == "2"
        expected = totals(output)

        # Simulate a crash after output publication but before the Redis commit.
        client.set(aggregate.STATE_KEY, original_checkpoint)
        aggregate.run(raw, output)
        assert totals(output) == expected

        write_day(raw, 3, 6)
        assert aggregate.run(raw, output)["new_days"] == [3]
        assert client.get(aggregate.LAST_DAY_KEY) == "5"
        expected = totals(output)
        # Redis loss must rebuild, rather than append duplicates to old results.
        client.delete(aggregate.STATE_KEY, aggregate.LAST_DAY_KEY)
        rebuilt = aggregate.run(raw, output)
        assert rebuilt["reset"] is True
        assert totals(output) == expected
        assert sum(totals(output).values()) == sum(day + 5 for day in range(6))
        (output / "_COMMITTING").write_text("simulated interrupted publication")
        assert aggregate.run(raw, output)["reset"] is True
        assert not (output / "_COMMITTING").exists()
        assert totals(output) == expected
    finally:
        client.delete(aggregate.STATE_KEY, aggregate.LAST_DAY_KEY)


def test_high_watermark_does_not_skip_gaps():
    assert aggregate.high_watermark(set()) == -1
    assert aggregate.high_watermark({1, 2, 6}) == -1
    assert aggregate.high_watermark({0, 1, 3}) == 1
    assert aggregate.high_watermark(set(range(7))) == 6
