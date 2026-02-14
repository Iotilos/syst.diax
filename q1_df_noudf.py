from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, hour, unix_timestamp, radians, sin, cos, atan2, sqrt,
    avg, count, percentile_approx
)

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
    .withColumn("pickup_lat", col("pickup_latitude").cast("double"))
    .withColumn("pickup_lon", col("pickup_longitude").cast("double"))
    .withColumn("dropoff_lat", col("dropoff_latitude").cast("double"))
    .withColumn("dropoff_lon", col("dropoff_longitude").cast("double"))
)

# duration in minutes
df = df.withColumn(
    "duration_minutes",
    (unix_timestamp(col("dropoff_ts")) - unix_timestamp(col("pickup_ts"))) / 60.0
)

# filters: duration > 0, coords non-zero and within bounds
df = df.filter(
    (col("duration_minutes") > 0) &
    (col("pickup_lat").isNotNull()) & (col("pickup_lon").isNotNull()) &
    (col("dropoff_lat").isNotNull()) & (col("dropoff_lon").isNotNull()) &
    (col("pickup_lat") != 0) & (col("pickup_lon") != 0) &
    (col("dropoff_lat") != 0) & (col("dropoff_lon") != 0) &
    (col("pickup_lat").between(-90.0, 90.0)) &
    (col("dropoff_lat").between(-90.0, 90.0)) &
    (col("pickup_lon").between(-180.0, 180.0)) &
    (col("dropoff_lon").between(-180.0, 180.0))
)

# Haversine (km)
R = 6371.0
dlat = radians(col("dropoff_lat") - col("pickup_lat"))
dlon = radians(col("dropoff_lon") - col("pickup_lon"))
lat1 = radians(col("pickup_lat"))
lat2 = radians(col("dropoff_lat"))

a = sin(dlat / 2) * sin(dlat / 2) + cos(lat1) * cos(lat2) * sin(dlon / 2) * sin(dlon / 2)
c = 2 * atan2(sqrt(a), sqrt(1 - a))

df = df.withColumn("haversine_km", R * c)

res = (
    df.groupBy("pickup_hour")
      .agg(
          count("*").alias("Trips"),
          avg(col("duration_minutes")).alias("AvgDurationMin"),
          percentile_approx(col("haversine_km"), 0.9).alias("P90HaversineKm"),
      )
      .orderBy(col("pickup_hour").asc())
)

res.show(24, truncate=False)

spark.stop()
