from pipeline.dag_factory import make_dag

dag = make_dag("orders_cache", 20, "part4/processing/cache/refresh_cache.py",
               "Refresh every day/hour/category prediction in Redis every twenty seconds")
