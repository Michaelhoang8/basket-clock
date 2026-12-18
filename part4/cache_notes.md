# Prediction caching and Redis durability

## How the implementation works

`processing/cache/refresh_cache.py` loads one complete saved Spark ML model and constructs all `7 x 24 x number_of_categories` requests as a Spark DataFrame. Spark cross joins generate the combinations and `PipelineModel.transform` performs batch inference. `foreachPartition` sends batches to a temporary Redis hash using pipelined writes, rather than starting a model inference for each request. A final Lua operation checks that the generation is complete and that the writer still holds its lock, then publishes all predictions and metadata atomically. The public keys are exactly `day_of_week:hour_of_day:category`, for example `0:12:milk`. The cache uses Redis database 1; incremental-processing state uses database 0.

`processing/cache/inference_cached.py DAY HOUR CATEGORY` reads Redis without importing or starting Spark. It returns the saved prediction and model metadata. Entries expire after 300 seconds by default, so an indefinitely stalled refresh does not serve stale values forever. A missing entry is reported as a cache miss with exit code 2, not converted into a false prediction of zero. Direct inference remains available through `part3/processing/ml/inference.py`. The refresh DAG is scheduled every 20 seconds, but scheduling and job execution introduce additional latency.

The staging hash and lock prevent a partially completed Spark write from replacing the previous complete cache. Atomic publication is designed for this small, bounded category/day/hour domain on a standalone Redis server. It performs work proportional to the number of combinations and briefly blocks Redis while publishing; a large domain would need a different design, such as immutable generation keys and a small atomic generation pointer. This is not a Redis Cluster implementation.

## Advantages and disadvantages compared with direct inference

Caching avoids loading a Spark model and executing its feature transformations for every request. Many clients can reuse the same result with much lower per-request computation and predictable lookup work. It is particularly useful here because the input domain is finite: only seven days, 24 hours, and the known categories need predictions.

The costs are memory for every combination, periodic refresh computation, another service to operate, and predictions that may lag behind the latest model. A 20-second schedule does not promise predictions are at most 20 seconds old: training, queuing, refresh duration, and failures all add delay. New categories require a retrained model and another refresh. Cached predictions are as good as the underlying model; caching does not improve accuracy. Expiration or Redis outages cause misses that clients must handle.

## What happens if Redis is cleared?

The loss is recoverable because Redis contains derived predictions, while the trained model and its metadata remain on disk. A clear causes cache misses and temporarily reduces availability or increases latency if callers switch to direct inference. It does not destroy the model or the raw and processed datasets. The next successful refresh reconstructs all prediction keys. The caller can retry after warmup or explicitly use direct model inference; automatic fallback would need rate limits to prevent a burst of misses from overwhelming the model service.

For production, monitor cache age and misses, prewarm before directing traffic to a new model, retain a complete prior generation until the new generation is ready, and use replication or persistence when recovery time matters. Redis supports RDB snapshots and append-only files; these reduce restart losses but do not make a cache the authoritative source of the model. AOF with an every-second fsync policy can still lose recent writes. [Redis persistence documentation](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
