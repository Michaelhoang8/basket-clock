"""Cache invariants; live Redis cases use only UUID keys in dedicated test DB14."""

import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from uuid import uuid4

from part3.processing.ml.model_utils import prediction_key, prediction_value, validate_request
from part4.processing.cache.cache_utils import (
    CacheMiss, PUBLISH_SCRIPT, RELEASE_SCRIPT, cached_predict,
)


class InferenceContractTests(unittest.TestCase):
    def test_invalid_requests_fail_before_lookup(self):
        for day, hour, category in [(-1, 0, "fruit"), (7, 0, "fruit"), (0, 24, "fruit"),
                                    (True, 0, "fruit"), (0.5, 0, "fruit"), (0, 0, " ")]:
            with self.subTest(request=(day, hour, category)), self.assertRaises(ValueError):
                validate_request(day, hour, category)
        self.assertEqual(prediction_key(6, 23, "fresh fruit"), "6:23:fresh fruit")

    def test_non_finite_values_are_not_served(self):
        for value in ["NaN", "inf", "-inf"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                prediction_value(value)
        self.assertEqual(prediction_value(-0.1), 0.0)

    def test_missing_prediction_is_not_zero(self):
        class EmptyCache:
            def mget(self, keys):
                return [None, None]
        with self.assertRaises(CacheMiss):
            cached_predict(0, 0, "fruit", EmptyCache())

    def test_lookup_uses_one_command_for_prediction_and_version(self):
        class Cache:
            def mget(self, keys):
                self.keys = keys
                return ["12.5", json.dumps({"model_version": "v1", "refreshed_at": "now"})]
        cache = Cache()
        result = cached_predict(0, 0, "fruit", cache)
        self.assertEqual(result["predicted_items"], 12.5)
        self.assertEqual(result["model_version"], "v1")
        self.assertEqual(len(cache.keys), 2)

    def test_cached_inference_does_not_import_spark(self):
        subprocess.run(
            [sys.executable, "-c", "import sys; import part4.processing.cache.inference_cached; "
             "assert not any(x == 'pyspark' or x.startswith('pyspark.') for x in sys.modules)"],
            cwd=Path(__file__).resolve().parents[1], check=True,
        )


class RedisPublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import redis
        cls.redis_module = redis
        cls.client = redis.Redis.from_url(
            os.environ.get("TEST_REDIS_URL", "redis://redis:6379/14"),
            decode_responses=True, socket_connect_timeout=3, socket_timeout=10,
        )
        cls.client.ping()

    @classmethod
    def tearDownClass(cls):
        cls.client.close()

    def setUp(self):
        prefix = "cache-test:" + uuid4().hex + ":"
        self.keys = [prefix + name for name in ["stage", "lock", "meta", "index", "new", "obsolete"]]
        self.stage, self.lock, self.meta, self.index, self.new, self.obsolete = self.keys
        self.client.set(self.lock, "owned", ex=60)
        self.client.set(self.new, "old", ex=60)
        self.client.set(self.obsolete, "obsolete-value", ex=60)
        self.client.sadd(self.index, self.new, self.obsolete)
        self.client.expire(self.index, 60)

    def tearDown(self):
        self.client.delete(*self.keys)

    def publish(self, count=1, token="owned"):
        return self.client.eval(PUBLISH_SCRIPT, len(self.keys), *self.keys, token, count, '{"version":"v2"}', 60)

    def test_complete_snapshot_replaces_keys_and_metadata(self):
        self.client.hset(self.stage, mapping={self.new: "4.25"})
        self.assertEqual(self.publish(), 1)
        self.assertEqual(self.client.get(self.new), "4.25")
        self.assertIsNone(self.client.get(self.obsolete))
        self.assertEqual(json.loads(self.client.get(self.meta))["version"], "v2")
        self.assertEqual(self.client.smembers(self.index), {self.new})
        self.assertFalse(self.client.exists(self.stage))
        self.assertGreater(self.client.ttl(self.new), 0)

    def test_incomplete_snapshot_leaves_live_values_untouched(self):
        with self.assertRaises(self.redis_module.ResponseError):
            self.publish()
        self.assertEqual(self.client.get(self.new), "old")
        self.assertEqual(self.client.get(self.obsolete), "obsolete-value")
        self.assertIsNone(self.client.get(self.meta))

    def test_lost_lock_cannot_publish_or_release_another_owner(self):
        self.client.hset(self.stage, mapping={self.new: "4.25"})
        with self.assertRaises(self.redis_module.ResponseError):
            self.publish(token="wrong")
        self.assertEqual(self.client.get(self.new), "old")
        self.assertEqual(self.client.eval(RELEASE_SCRIPT, 1, self.lock, "wrong"), 0)
        self.assertEqual(self.client.get(self.lock), "owned")

    def test_matching_count_with_wrong_fields_is_rejected(self):
        self.client.hset(self.stage, mapping={self.obsolete: "4.25"})
        with self.assertRaises(self.redis_module.ResponseError):
            self.publish()
        self.assertEqual(self.client.get(self.new), "old")
        self.assertEqual(self.client.get(self.obsolete), "obsolete-value")


if __name__ == "__main__":
    unittest.main()
