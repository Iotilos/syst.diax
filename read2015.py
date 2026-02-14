from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"

df = spark.read.option("header","true").csv(f"{BASE}/yellow_tripdata_2015.csv")
df.show(5, truncate=False)

spark.stop()
