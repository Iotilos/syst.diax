from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, hour

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"

df = (
    spark.read.option("header", "true")
    .csv(f"{BASE}/yellow_tripdata_2015.csv")
    .withColumn("pickup_ts", to_timestamp(col("tpep_pickup_datetime"), "yyyy-MM-dd HH:mm:ss"))
    .withColumn("dropoff_ts", to_timestamp(col("tpep_dropoff_datetime"), "yyyy-MM-dd HH:mm:ss"))
    .withColumn("pickup_hour", hour(col("pickup_ts")))
    .filter((col("pickup_hour") >= 16) & (col("pickup_hour") < 20))
)

df.select("VendorID", "pickup_ts", "pickup_hour").show(5, truncate=False)

spark.stop()
