from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, to_date
import time

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

CSV_2015 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/yellow_tripdata_2015.csv"
OUT_2015 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2015"

t0 = time.time()

df = (
    spark.read.option("header", "true").csv(CSV_2015)
    .withColumn("tpep_pickup_datetime", to_timestamp(col("tpep_pickup_datetime")))
    .withColumn("tpep_dropoff_datetime", to_timestamp(col("tpep_dropoff_datetime")))
    .withColumn("pickup_date", to_date(col("tpep_pickup_datetime")))
    .withColumn("VendorID", col("VendorID").cast("int"))
    .withColumn("passenger_count", col("passenger_count").cast("int"))
    .withColumn("trip_distance", col("trip_distance").cast("double"))
    .withColumn("pickup_longitude", col("pickup_longitude").cast("double"))
    .withColumn("pickup_latitude", col("pickup_latitude").cast("double"))
    .withColumn("RateCodeID", col("RateCodeID").cast("int"))
    .withColumn("dropoff_longitude", col("dropoff_longitude").cast("double"))
    .withColumn("dropoff_latitude", col("dropoff_latitude").cast("double"))
    .withColumn("payment_type", col("payment_type").cast("int"))
    .withColumn("fare_amount", col("fare_amount").cast("double"))
    .withColumn("extra", col("extra").cast("double"))
    .withColumn("mta_tax", col("mta_tax").cast("double"))
    .withColumn("tip_amount", col("tip_amount").cast("double"))
    .withColumn("tolls_amount", col("tolls_amount").cast("double"))
    .withColumn("improvement_surcharge", col("improvement_surcharge").cast("double"))
    .withColumn("total_amount", col("total_amount").cast("double"))
)

df.write.mode("overwrite").partitionBy("pickup_date").parquet(OUT_2015)

t1 = time.time()
print("PARQUET 2015 WRITE COMPLETED")
print("Conversion time (seconds):", t1 - t0)

spark.stop()
