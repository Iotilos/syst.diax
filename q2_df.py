from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, hour, avg, row_number
from pyspark.sql.window import Window
import time

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

CSV_2015 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/yellow_tripdata_2015.csv"

h_start = 16
h_end = 20
K = 15

t0 = time.time()

df = (
    spark.read.option("header", "true").csv(CSV_2015)
    .withColumn("tpep_pickup_datetime", col("tpep_pickup_datetime").cast("timestamp"))
    .withColumn("pickup_date", to_date(col("tpep_pickup_datetime")))
    .withColumn("pickup_hour", hour(col("tpep_pickup_datetime")))
    .withColumn("VendorID", col("VendorID").cast("int"))
    .withColumn("trip_distance", col("trip_distance").cast("double"))
    .withColumn("fare_amount", col("fare_amount").cast("double"))
    .withColumn("tip_amount", col("tip_amount").cast("double"))
)

df2 = (
    df
    .filter((col("pickup_hour") >= h_start) & (col("pickup_hour") < h_end))
    .filter(col("trip_distance") > 0)
    .filter(col("fare_amount") > 0)
    .withColumn("tip_per_mile", col("tip_amount") / col("trip_distance"))
)

g = (
    df2.groupBy("VendorID", "pickup_date")
    .agg(avg("tip_per_mile").alias("avg_tip_per_mile"))
)

w = Window.partitionBy("VendorID").orderBy(col("avg_tip_per_mile").desc())

res = (
    g
    .withColumn("rn", row_number().over(w))
    .filter(col("rn") <= K)
    .select(col("VendorID"), col("pickup_date").alias("date"), col("avg_tip_per_mile"))
    .orderBy(col("VendorID").asc(), col("avg_tip_per_mile").desc())
)

print("\n===== EXPLAIN FORMATTED =====\n")
res.explain("formatted")

res.show(60, truncate=False)

t1 = time.time()
print("\nQ2 DF elapsed (seconds):", t1 - t0)

spark.stop()
