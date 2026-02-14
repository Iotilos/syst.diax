from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, hour, unix_timestamp, avg, count, percentile_approx,
    radians, sin, cos, atan2, sqrt
)
import time

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PARQ_2015 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2015"

h_start = 16
h_end = 20

t0 = time.time()

df = spark.read.parquet(PARQ_2015)

df2 = (
    df
    .withColumn("pickup_hour", hour(col("tpep_pickup_datetime")))
    .withColumn("duration_minutes",
                (unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))) / 60.0)
    .filter((col("pickup_hour") >= h_start) & (col("pickup_hour") < h_end))
    .filter(col("duration_minutes") > 0)
    .filter(col("pickup_latitude").isNotNull() & col("pickup_longitude").isNotNull() &
            col("dropoff_latitude").isNotNull() & col("dropoff_longitude").isNotNull())
    .filter((col("pickup_latitude") != 0) & (col("pickup_longitude") != 0) &
            (col("dropoff_latitude") != 0) & (col("dropoff_longitude") != 0))
    .filter((col("pickup_latitude") >= -90) & (col("pickup_latitude") <= 90) &
            (col("dropoff_latitude") >= -90) & (col("dropoff_latitude") <= 90))
    .filter((col("pickup_longitude") >= -180) & (col("pickup_longitude") <= 180) &
            (col("dropoff_longitude") >= -180) & (col("dropoff_longitude") <= 180))
)

R = 6371.0
lat1 = radians(col("pickup_latitude"))
lon1 = radians(col("pickup_longitude"))
lat2 = radians(col("dropoff_latitude"))
lon2 = radians(col("dropoff_longitude"))

dlat = lat2 - lat1
dlon = lon2 - lon1

a = (sin(dlat/2) * sin(dlat/2)) + (cos(lat1) * cos(lat2) * (sin(dlon/2) * sin(dlon/2)))
c = 2 * atan2(sqrt(a), sqrt(1 - a))
haversine_km = R * c

res = (
    df2
    .withColumn("haversine_km", haversine_km)
    .filter(col("haversine_km") > 0)
    .groupBy("pickup_hour")
    .agg(
        count("*").alias("Trips"),
        avg("duration_minutes").alias("AvgDurationMin"),
        percentile_approx(col("haversine_km"), 0.90).alias("P90HaversineKm")
    )
    .orderBy("pickup_hour")
)

res.show(50, truncate=False)

t1 = time.time()
print("Q1 PARQUET elapsed (seconds):", t1 - t0)

spark.stop()
