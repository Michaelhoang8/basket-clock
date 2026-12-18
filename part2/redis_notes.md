# Redis tracking and durability

## Tracking logic

The incremental job stores two keys in Redis database 0:

| Key | Meaning |
| --- | --- |
| `orders:incremental:state` | JSON containing `processed_days`, `last_processed_day`, the output path, and a schema version |
| `orders:last_processed_day` | The last contiguous processed day, for easy inspection |

After processing the initial input folders, `processed_days` is `[0, 1, 2]` and the last contiguous day is `2`. The job discovers valid day folders and subtracts the processed-day set. It processes all newly available days in one Spark aggregation, then adds their output partitions under `data/incremental/processed/orders.csv/day_N/`. If there are no new folders, it logs a successful no-op without starting Spark. The explicit processed-day set also handles arrivals out of order: processing day 5 before day 4 does not incorrectly mark day 4 complete. The high-water mark advances only across contiguous days.

The two Redis keys are updated together in a transaction after all new output partitions are published. A local file lock serializes full aggregation, incremental aggregation, and model-training reads on the shared Docker volume. The lock is independent of Redis, so clearing Redis does not remove the protection against simultaneous local writers. This coordination assumes the single-machine, shared-filesystem environment this pipeline runs in; it is not a distributed lock for independent cluster hosts.

## Does losing Redis state hurt consistency?

Yes, a naive append-only implementation can become inconsistent. If output is appended and the job crashes before saving its checkpoint, a retry appends the same totals twice. If it saves the checkpoint first and then crashes before writing output, the next run can skip data that was never committed. Losing the checkpoint can cause all old input to be appended again. Redis persistence alone does not close the gap between a filesystem write and a Redis write because those are separate systems.

This implementation makes replays safe for this pipeline. It computes and validates all new results in a staging location before publication. Each day has a deterministic output partition; retrying an uncheckpointed day replaces that partition rather than appending a duplicate. Before publishing any partition, the job writes an `_COMMITTING` marker. It saves the Redis checkpoint after publication succeeds, then removes the marker. If the Redis state is missing, the job rebuilds from every currently available raw day and replaces the prior incremental output. A leftover `_COMMITTING` marker or a missing `_SUCCESS` marker for a checkpointed day also forces this rebuild. Thus, a Redis clear causes extra computation and recovery time but does not intentionally double-count the preserved raw data. Raw inputs must remain available and immutable to make reconstruction possible.

There is no cross-system transaction, and replacing multiple day directories is not a single atomic filesystem transaction. A process crash can leave a partially published batch until the next successful retry repairs it. The shared lock protects readers during a live write; after an interrupted write, the processed-data reader refuses a snapshot bearing `_COMMITTING`, so training does not silently consume partially published rows. The next aggregation rebuilds the snapshot before making it readable again. This lock-and-marker protocol is for the local shared filesystem and does not provide a distributed database transaction or protect against arbitrary disk corruption. A production design should commit output and durable batch metadata through a transactional table or database, retain immutable raw events, use unique batch identifiers, and support idempotent replay. Periodic reconciliation of stored aggregates against raw input can detect unexpected manual edits or storage corruption.

## Mitigation and demo

Redis supports RDB snapshots and append-only files. Snapshots can lose changes after the last snapshot; an AOF using an every-second fsync policy can still lose recent writes. The provided Compose service enables AOF and stores it in a named Docker volume, reducing ordinary restart losses. Backups and replication can further improve recovery, but replay-safe writes and a durable source of truth remain necessary. [Redis persistence documentation](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

Inspect the checkpoint after a successful run:

```powershell
docker compose exec redis redis-cli -n 0 GET orders:incremental:state
docker compose exec redis redis-cli -n 0 GET orders:last_processed_day
```

For a deliberate recovery demo, first pause the incremental DAG and let its active run finish. Remove only this pipeline's tracking keys, then resume the DAG or run the job manually:

```powershell
docker compose exec redis redis-cli -n 0 DEL orders:incremental:state orders:last_processed_day
docker compose run --rm spark python part2/processing/incremental/aggregate.py
```

The run should report `reset: true` and reconstruct all available days. Compare its totals and unique grouping keys with the previous result. Removing these keys is sufficient to simulate lost tracking state without clearing unrelated Redis data.
