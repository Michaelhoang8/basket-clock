# Running Basket Clock

## Run it yourself

Install and start Docker Desktop with Linux containers. Run these commands from this project folder; the first build downloads Airflow, Java, Spark, Redis, and PostgreSQL images or dependencies.

```powershell
docker compose up -d --build
docker compose ps
docker compose run --rm spark python part0/prepare_data.py --download
docker compose run --rm spark python part1/processing/full/aggregate.py
docker compose run --rm spark python part2/processing/incremental/aggregate.py
docker compose run --rm spark python part3/processing/ml/train.py
docker compose run --rm spark python part4/processing/cache/refresh_cache.py
```

On a fresh clone, this creates all seven day files, seeds only days 0, 1, and 2 for the incremental stage, and trains the first model on those available incremental results. Follow the arrival demo below to add the remaining days. The source data and generated model are recreated locally; they are not downloaded from this Git repository.

Open [Airflow](http://localhost:8080) and sign in with username `airflow` and password `airflow`. These are local demo credentials. The Compose services bind the UI and Redis to the local machine. PostgreSQL stores Airflow metadata; Redis database 0 stores incremental state and database 1 stores cached predictions.

The real dataset is [Karthick Veerakumar's Orders Data on Kaggle](https://www.kaggle.com/datasets/karthickveerakumar/orders-data). The download used for the recorded validation contained 5,000 orders, 134 category columns, and 53,107 items. The metadata columns `order_id`, `order_dow`, `order_hour_of_day`, and `days_since_prior_order` are excluded from categories. `prepare_data.py` splits the source into the seven required files and initially publishes only days 0, 1, and 2 to the incremental input. Repeating preparation preserves any later arrivals instead of resetting your demo. It also accepts a locally downloaded source with `--source PATH`; run it with `--help` for options. Preparation generates download provenance, source checksum, and counts in `part0/data/manifest.json`.

## Demonstrate incremental arrival

A fresh clone starts this demo with days 0, 1, and 2 after preparation; no reset is needed. A completed run already contains all seven incremental days and their verified results. To replay it from the three-day starting point, keep all DAGs paused and wait for active runs to finish. Archive the entire `part2/data/incremental` folder outside the active input path (for example, move it to a new `part2/data/incremental-demo-backup` folder), then rerun `part0/prepare_data.py`. It recreates only days 0, 1, and 2. The absent processed output makes the next incremental job discard its old checkpoint and rebuild, even if Redis still contains the prior state. Preserve the archive and existing screenshots until the new demo is complete.

On a fresh or reset input, unpause `orders_incremental` in Airflow to process days 0, 1, and 2. If you run the manual incremental command first, those days are already processed and the next scheduled run is a no-op. Subsequent runs do no work until new day folders arrive. Add one day and inspect the next successful run before adding the next:

```powershell
docker compose run --rm spark python part0/prepare_data.py --arrive 3
docker compose run --rm spark python part0/prepare_data.py --arrive 4
docker compose run --rm spark python part0/prepare_data.py --arrive 5
docker compose run --rm spark python part0/prepare_data.py --arrive 6
```

To demonstrate multiple days arriving before a run, use `--arrive 3 4`. Delivery copies into a temporary folder and then publishes the complete day folder so Spark cannot ingest a half-written file. Input days are immutable after delivery. The dataset only has day-of-week as a batch identifier, so this demonstration covers a single seven-day dataset; a real repeating weekly stream needs a date or other unique batch identifier.

Unpause `orders_train` and `orders_cache` after the first aggregate and model exist. The three DAG intervals are four seconds for aggregation and 20 seconds each for training and cache refresh. `catchup=False` prevents a historical scheduling backlog, and `max_active_runs=1` prevents overlapping runs of the same DAG. A one-slot Spark pool limits local resource contention. These are scheduling intervals, not guaranteed completion rates; Spark startup and execution can take longer. [Airflow scheduling documentation](https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/dag-run.html)

## Query a prediction

Use an exact category name from the CSV header or saved model metadata. Quote names containing spaces. `milk` is present in the provided dataset:

```powershell
docker compose run --rm spark python part3/processing/ml/inference.py 0 12 milk
docker compose run --rm spark python part4/processing/cache/inference_cached.py 0 12 milk
docker compose exec redis redis-cli -n 1 GET 0:12:milk
```

Direct inference loads the saved model. Cached inference needs only Redis and performs no Spark work; a missing or expired prediction exits with code 2. Refresh the cache or call direct inference when that occurs. Training uses the full available incremental output when present, otherwise the full-aggregation output, and publishes a complete versioned model before updating `latest.json`.

## Verify

Run the tests in the same Docker environment as the jobs, then independently compare every aggregate against Python sums of the raw CSV quantities:

```powershell
docker compose run --rm spark pytest -q tests
python scripts/verify_outputs.py
```

The second command uses only Python's standard library. If Python is not installed on the host, use `docker compose run --rm spark python scripts/verify_outputs.py`. Run verification while the aggregation DAG is paused and idle so its files are stable. The comparison checks exact counts and rejects duplicate grouping keys for both full and incremental outputs. Before all seven days arrive, the incremental comparison covers only the currently delivered days.

Recorded validation on November 18, 2026 passed all 27 tests, and both completed outputs exactly matched the independent reference: 5,000 orders, 21,574 groups, and 53,107 items. Airflow completed 37 incremental, three training, and two cache-refresh runs successfully. The tracked `evidence/` files and screenshots indexed in `evidence/CHECKLIST.md` document that run; a new clone creates its own execution history and model versions.

New DAGs start paused, and the original validation environment was left paused afterward so this small demo does not continually consume resources. Unpause them in Airflow to enable scheduling. Cached entries expire after 300 seconds without a refresh; rerun `refresh_cache.py` or resume `orders_cache` before testing cached inference again. Saved model versions are retained to protect concurrent readers; for a long-running deployment, add retention management instead of allowing versions to accumulate indefinitely.

## Stop

Pause the three DAGs after the demo to stop continual retraining, then stop the stack with:

```powershell
docker compose down
```

The project files and named database volumes are retained. Do not add `--volumes` unless you intend to erase the demo database state. Design notes are in `part2/redis_notes.md`, `part4/cache_notes.md` and `part5/comparison.md`; `evidence/CHECKLIST.md` indexes the recorded screenshots and verification steps.
