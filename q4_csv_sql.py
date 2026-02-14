from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, to_date
import time

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

CSV_2024 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/yellow_tripdata_2024.csv"
ZONE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/taxi_zone_lookup.csv"

# ίδιο εξατομικευμένο φίλτρο με πριν
D1 = "2024-01-01"
D2 = "2024-01-03"
h_start = 16
h_end = 20

t0 = time.time()

trips = (
    spark.read.option("header","true").csv(CSV_2024)
    .withColumn("tpep_pickup_datetime", to_timestamp(col("tpep_pickup_datetime")))
    .withColumn("pickup_date", to_date(col("tpep_pickup_datetime")))
    .withColumn("PULocationID", col("PULocationID").cast("int"))
    .withColumn("payment_type", col("payment_type").cast("int"))
    .withColumn("fare_amount", col("fare_amount").cast("double"))
    .withColumn("tip_amount", col("tip_amount").cast("double"))
)

zones = spark.read.option("header","true").csv(ZONE).select(
    col("LocationID").cast("int").alias("LocationID"),
    col("Borough").alias("Borough")
)

trips.createOrReplaceTempView("trips_csv")
zones.createOrReplaceTempView("zones")

query = f"""
SELECT
  z.Borough AS PickupBorough,
  COUNT(*) AS Trips,
  AVG(CASE WHEN t.payment_type = 1 THEN 1.0 ELSE 0.0 END) AS card_share,
  AVG(CASE WHEN t.payment_type = 1 AND t.fare_amount > 0 THEN (t.tip_amount / t.fare_amount) ELSE NULL END) AS avg_tip_rate_card
FROM trips_csv t
JOIN zones z ON t.PULocationID = z.LocationID
WHERE t.pickup_date >= DATE('{D1}') AND t.pickup_date <= DATE('{D2}')
  AND hour(t.tpep_pickup_datetime) >= {h_start}
  AND hour(t.tpep_pickup_datetime) < {h_end}
GROUP BY z.Borough
ORDER BY avg_tip_rate_card DESC
"""

res = spark.sql(query)

print("\n===== EXPLAIN FORMATTED (Q4 CSV SQL) =====\n")
res.explain("formatted")

res.show(50, truncate=False)

t1 = time.time()
print("\nQ4 CSV SQL elapsed (seconds):", t1 - t0)

spark.stop()
