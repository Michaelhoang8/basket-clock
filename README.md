# Basket Clock

**When do people fill their grocery baskets?** This pipeline takes 5,000 real grocery orders (53,107 items across 134 aisles), counts them by hour and day with Apache Spark, and keeps those counts up to date as each new day of orders arrives, using Apache Airflow. A machine-learning model learns the pattern, and Redis holds every one of its 22,512 predictions so a question like "how much fresh fruit sells at noon on day 0?" is answered instantly, without starting Spark.

**[See the results page](https://michaelhoang8.github.io/basket-clock/)**: an interactive heatmap, the recorded pipeline runs, and an honest check of the model against simple baselines.

![Heatmap of 53,107 grocery items by day and hour](docs/media/hero.png)

## Buy for Christmas

You're the buyer for a real British gift shop. It's 1 September, and you decide how many of each Christmas
item to order. Then the season plays out with the sales that really happened.

**[Play it here](https://michaelhoang8.github.io/basket-clock/christmas/)**

![Ordering six Christmas items, seeing four weeks of sales, then finding out what sold out and what was left over](docs/media/christmas.webp)

- **Last year's best sellers mostly slip.** 16 of the top 20 items of 2010 sold less in 2011.
- **Copying last year goes wrong both ways.** It misses 28% of the sales and still leaves 30% of the stock unsold.
- **Ordering half and then looking works better.** Four weeks of sales, then a second order, makes about 11% more
  profit on the same 97 items. If that second order takes eight weeks to arrive, it does worse than copying last year.

<details>
<summary>How it works and where it falls short</summary>

- The season runs from 1 September to 9 December, because the records stop on 9 December 2011. An item counts as
  Christmas if its name says so. The 97 items sold at least 200 units in 2010 and were still on sale in 2011.
- The second order averages two guesses for the rest of the season: the same as last year, and this year's first
  four weeks scaled up by how the whole range sold last year. The even split was the best of three mixes I tried (£98,118,
  against £95,450 for this year only and £94,792 for last year only), and there is only one Christmas to test it on.
- The records show prices, not what the shop paid. Profit assumes each item costs half its price and leftovers fetch
  a quarter of it. Both can be changed on the page.
- Records show what sold, not what people wanted. If an item ran out in 2011, its real demand was higher.
- Orders that were cancelled in full are left out. The two yearly files repeat the first nine days of December 2010,
  which are counted once.
- The tests rebuild the item figures from the sales file and run all three rules in a separate Python version.

Rebuild the page with `python -m christmas.build`. `christmas/prepare.py` makes the sales file from the originals.

Data: Chen, D. (2012). [Online Retail II](https://doi.org/10.24432/C5CG6D). UCI Machine Learning Repository,
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Cut down to Christmas items and added up by day.
Typefaces: Kalnia and Albert Sans (SIL Open Font License).

</details>

## What it does

| Stage | What happens | Where |
| --- | --- | --- |
| Arrive | Each day of orders is copied in whole, so Spark never reads a half-written file. | `part0/prepare_data.py` |
| Aggregate | Spark sums items per day, hour and category. A full run and an incremental run must give identical totals. | `part1/`, `part2/` |
| Remember | Redis records which days are already done, so each Airflow run only processes what is new and can recover if Redis is wiped. | `part2/redis_notes.md` |
| Train | A Spark random forest predicts items for any day, hour and category. Every model is saved as a new version before it goes live. | `part3/` |
| Cache | All 22,512 predictions are written to Redis and published in one atomic step, so readers never see half a refresh. | `part4/` |

Airflow runs the three jobs on a schedule (`dags/`), with PostgreSQL holding Airflow's own records. Everything runs locally in Docker Compose.

![Recorded Airflow runs: days 0 to 2, then 3, then 4 and 5, then 6, then nothing new](docs/media/runs.png)

## Results

![Top categories and fresh-fruit items per hour, actual versus predicted](docs/media/categories.png)

The model misses by 2.12 items per group on average. That is about a third better than one flat guess (3.10), but slightly worse than using each category's own average (2.06). The pipeline's strength is fresh, instantly served numbers. A better model would need more than one week of orders.

![Model error compared with two simple baselines](docs/media/model-check.png)

Every aggregate was recounted independently in plain Python and matched exactly, and 27 automated tests cover replays, out-of-order arrivals, lost Redis state, interrupted publishes and cache misses.

## Honest scope

- It began as a university data-engineering course project and was then cleaned up and documented as a portfolio piece.
- The dataset is one week of 5,000 orders. Its days are numbered 0 to 6 with no weekday names, so the page does not guess which day is Sunday.
- The model errors above are in-sample (measured on the data it was trained on), because the dataset is too small to hold back a week for testing.
- It runs on one machine. The Redis lock and atomic publish are designed for a single Redis server, not Redis Cluster.
- `scripts/build_results.py` rebuilds the results page data from a completed local run; the generated data, models and Docker volumes are not committed.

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
