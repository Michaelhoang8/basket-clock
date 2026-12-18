"""Return a cached item-count prediction without importing or starting Spark."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from part4.processing.cache.cache_utils import CacheMiss, cached_predict


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day_of_week", type=int)
    parser.add_argument("hour_of_day", type=int)
    parser.add_argument("category", help="Quote category names that contain spaces")
    args = parser.parse_args()
    try:
        result = cached_predict(args.day_of_week, args.hour_of_day, args.category)
    except CacheMiss as exc:
        print(json.dumps({"error": "cache_miss", "message": str(exc)}), file=sys.stderr)
        raise SystemExit(2) from exc
    except ValueError as exc:
        print(json.dumps({"error": "invalid_request_or_cache", "message": str(exc)}), file=sys.stderr)
        raise SystemExit(2) from exc
    except Exception as exc:
        # Redis outages are reported explicitly rather than as a misleading zero.
        import redis
        if not isinstance(exc, redis.RedisError):
            raise
        print(json.dumps({"error": "redis_unavailable", "message": str(exc)}), file=sys.stderr)
        raise SystemExit(3) from exc
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
