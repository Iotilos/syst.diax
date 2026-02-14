from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import time

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PARQ_2024 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024"
ZONE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/taxi_zone_lookup.csv"

# Βάλε εδώ τις 3 μέρες του εξατομικευμένου φίλτρου σου (ίδιες με DF run)
D1 = "2024-01-01"
D2 = "2024-01-03"

h_start = 16
h_end = 20
K = 15

t0 = time.time()

trips = spark.read.parquet(PARQ_2024)
zones = spark.read.option("header","true").csv(ZONE).select(
    col("LocationID").cast("int").alias("LocationID"),
    col("Borough").alias("Borough")
)

trips.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")

query = f"""
SELECT
  pu.Borough AS PickupBorough,
  do.Borough AS DropoffBorough,
  COUNT(*) AS Trips
FROM trips t
JOIN zones pu ON t.PULocationID = pu.LocationID
JOIN zones do ON t.DOLocationID = do.LocationID
WHERE t.pickup_date >= DATE('{D1}') AND t.pickup_date <= DATE('{D2}')
  AND hour(t.tpep_pickup_datetime) >= {h_start}
  AND hour(t.tpep_pickup_datetime) < {h_end}
  AND pu.Borough <> do.Borough
GROUP BY pu.Borough, do.Borough
ORDER BY Trips DESC
LIMIT {K}
"""

res = spark.sql(query)

print("\n===== EXPLAIN FORMATTED (Q3 PARQUET SQL) =====\n")
res.explain("formatted")

res.show(50, truncate=False)

t1 = time.time()
print("\nQ3 PARQUET SQL elapsed (seconds):", t1 - t0)

spark.stop()
