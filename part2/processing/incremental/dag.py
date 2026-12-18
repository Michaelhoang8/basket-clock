from pipeline.dag_factory import make_dag

dag = make_dag("orders_incremental", 4, "part2/processing/incremental/aggregate.py",
               "Detect and aggregate newly arrived daily CSV folders every four seconds")
