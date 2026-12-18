# Evidence index

These screenshots were captured from the running Airflow 2.10.5 interface on November 18, 2026 (UTC). They show actual scheduled executions. At the end of validation there were 37 successful incremental runs, three training runs, and two cache-refresh runs, with no running or failed runs. The DAGs were paused afterward to stop continual local processing.

| Evidence | File | What it demonstrates |
| --- | --- | --- |
| All three DAGs | [Airflow overview](airflow_all_success.jpg) | Four-second aggregation and 20-second training/cache schedules, successful runs, all three DAGs paused after the demo |
| Part 2 running DAG (required) | [Incremental DAG](../part2/screenshots/01_incremental_dag_running.jpg) | Enabled incremental DAG, four-second schedule, and 12 successful runs at capture time |
| Part 2 initial three days | [Initial batch log](../part2/screenshots/02_days_0_1_2.jpg) | Days `[0,1,2]`, checkpoint `2`, 9,112 aggregate rows, and process return code 0 |
| Part 2 new arrivals | [New-day batch log](../part2/screenshots/03_new_day_arrival.jpg) | Days `[4,5]` processed together, checkpoint advancing to `5`, and process return code 0 |
| Part 2 no new days | [No-op log](../part2/screenshots/04_no_new_days.jpg) | Successful no-op after all available days were processed |
| Part 3 successful DAG (required) | [Training DAG](../part3/screenshots/01_training_dag_success.jpg) | Three successful scheduled training runs and the 20-second interval |
| Part 4 successful refresh | [Cache DAG](../part4/screenshots/01_cache_dag_success.jpg) | Two successful scheduled cache-refresh runs and the 20-second interval |

## Saved verification evidence

| File | Contents |
| --- | --- |
| [Aggregate verification](aggregation_verification.json) | Independent Python comparison: both outputs exactly match all 5,000 raw orders, 21,574 groups, and 53,107 items |
| [Run summary](run_summary.json) | Selected successful run IDs, emitted job events, and paths to the full logs |
| [Airflow run records](airflow_runs.json) | API-exported DAG execution records |
| `part2/logs/` | Initial batch, single-day arrival, two-day arrival, final day, and no-new-data logs |
| [Training log](../part3/logs/model_trained.log) | Training from all 21,574 incremental groups with 134 categories |
| [Cache-refresh log](../part4/logs/cache_refreshed.log) | Publication of 22,512 predictions (`7 x 24 x 134`) |
| [Direct inference](../part3/logs/inference.json) and [cached inference](../part4/logs/cached_inference.json) | Matching prediction `57.50970360555901` for day 0, hour 12, `fresh fruits`, from the same model version |
| [Verification record](verification.txt) | Recorded test outcome and final prediction comparison |
| [Service status](services.jsonl) | Docker service status exported after validation |

All 27 tests passed in 12.80 seconds using `docker compose exec -T airflow-scheduler python -m pytest -q tests`. The independent aggregate comparison checks every group and rejects duplicates. The aggregate contains only observed day/hour bins; the cache predicts every valid combination, so it correctly contains more predictions than observed aggregate rows. Cache entries expire after 300 seconds without a refresh: saved evidence records a successful refresh, not a guarantee that keys remain live after pausing.

## Reproduce the demo

1. Start the Compose stack. The delivered snapshot already contains all seven days. To replay initial arrival, follow the archive-and-prepare instructions in `README.md`; keep the existing evidence.
2. Run full aggregation and retain its output as the reference. Unpause `orders_incremental` and show its initial three-day run, Redis checkpoint, and a later no-op.
3. Publish day 3, then days 4 and 5 together, then day 6 using `part0/prepare_data.py --arrive`. Wait for a successful aggregation between deliveries.
4. Pause the aggregation DAG, let its active run finish, and run `python scripts/verify_outputs.py`. It checks exact counts and duplicate grouping keys against independent raw-data sums.
5. Run or unpause `orders_train`, then `orders_cache`. Show successful runs and compare direct and cached inference using the same day, hour, category, and model version.
6. Explain how losing Redis tracking state differs from losing derived prediction keys, using `part2/redis_notes.md` and `part4/cache_notes.md`.
7. Pause the DAGs when finished.
