from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

path = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024"

df = spark.read.parquet(path)

print("Rows:", df.count())
df.printSchema()
df.select("pickup_date","pickup_hour").show(5, False)

spark.stop()
