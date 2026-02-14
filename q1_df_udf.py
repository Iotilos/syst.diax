from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, hour, unix_timestamp,
    avg, count, percentile_approx, udf
)
from pyspark.sql.types import DoubleType
import math

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"

@udf(DoubleType())
def haversine_km(lat1, lon1, lat2, lon2):
    if lat1 is None or lon1 is None or lat2 is None or lon2 is None:
        return None
    R = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi/2.0)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dlmb/2.0)**2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return R * c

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

df = df.withColumn(
    "duration_minutes",
    (unix_timestamp(col("dropoff_ts")) - unix_timestamp(col("pickup_ts"))) / 60.0
)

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

df = df.withColumn("haversine_km", haversine_km(col("pickup_lat"), col("pickup_lon"), col("dropoff_lat"), col("dropoff_lon")))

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
