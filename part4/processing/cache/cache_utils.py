"""Redis cache protocol; importing this module never imports or starts Spark."""

from __future__ import annotations

import json
import os

from part3.processing.ml.model_utils import prediction_key, prediction_value


META_KEY = "__orders_cache__:metadata"
INDEX_KEY = "__orders_cache__:keys"
LOCK_KEY = "__orders_cache__:refresh_lock"

# All Redis keys touched by the script are supplied explicitly in KEYS.
# This demo targets standalone Redis (multiple logical databases), not Redis Cluster.
# Validate the entire staged snapshot BEFORE mutating any live prediction keys.
PUBLISH_SCRIPT = """
if redis.call('GET', KEYS[2]) ~= ARGV[1] then
    return redis.error_reply('Cache refresh lock was lost; snapshot was not published')
end
local count = tonumber(ARGV[2])
if redis.call('HLEN', KEYS[1]) ~= count then
    return redis.error_reply('Incomplete cache snapshot; live predictions are unchanged')
end
local values = {}
for i = 1, count do
    values[i] = redis.call('HGET', KEYS[1], KEYS[4 + i])
    if not values[i] then
        return redis.error_reply('Missing staged prediction; live predictions are unchanged')
    end
end
local ttl = tonumber(ARGV[4])
for i = 5 + count, #KEYS do
    redis.call('DEL', KEYS[i])
end
redis.call('DEL', KEYS[4])
for i = 1, count do
    redis.call('SET', KEYS[4 + i], values[i], 'EX', ttl)
    redis.call('SADD', KEYS[4], KEYS[4 + i])
end
redis.call('EXPIRE', KEYS[4], ttl)
redis.call('SET', KEYS[3], ARGV[3], 'EX', ttl)
redis.call('DEL', KEYS[1])
return count
"""

RELEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class CacheMiss(LookupError):
    """The requested prediction is unavailable; it is never replaced with zero."""


def cache_url() -> str:
    return os.environ.get("CACHE_REDIS_URL", "redis://redis:6379/1")


def cache_client():
    import redis

    return redis.Redis.from_url(
        cache_url(), decode_responses=True,
        socket_connect_timeout=5, socket_timeout=30,
    )


def cached_predict(day: int, hour: int, category: str, client=None) -> dict:
    key = prediction_key(day, hour, category)
    owns_client = client is None
    if owns_client:
        client = cache_client()
    try:
        # MGET is one atomic command, so the value and generation metadata cannot
        # come from different refreshes, unlike two consecutive GET commands.
        value, metadata_json = client.mget([key, META_KEY])
        if value is None or metadata_json is None:
            raise CacheMiss(
                f"No cached prediction for {key!r}. Run refresh_cache.py, or use inference.py."
            )
        metadata = json.loads(metadata_json)
        return {
            "day_of_week": day,
            "hour_of_day": hour,
            "category": category,
            "predicted_items": prediction_value(value),
            "model_version": metadata["model_version"],
            "cache_refreshed_at": metadata["refreshed_at"],
            "source": "redis",
        }
    finally:
        if owns_client:
            client.close()
