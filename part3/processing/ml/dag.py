from pipeline.dag_factory import make_dag

dag = make_dag("orders_train", 20, "part3/processing/ml/train.py",
               "Retrain a Spark model on the entire processed dataset every twenty seconds")
