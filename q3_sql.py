from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, hour, to_date

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"
K = 15  # αν η εκφώνηση ορίζει άλλο K για Q3, άλλαξέ το εδώ

trips = (
    spark.read.option("header", "true")
    .csv(f"{BASE}/yellow_tripdata_2024.csv")
    .withColumn("pickup_ts", to_timestamp(col("tpep_pickup_datetime")))
    .withColumn("pickup_date", to_date(col("pickup_ts")))
    .withColumn("pickup_hour", hour(col("pickup_ts")))
    .filter(
        (col("pickup_date") >= "2024-09-01") &
        (col("pickup_date") <= "2024-09-03") &
        (col("pickup_hour") >= 16) &
        (col("pickup_hour") < 20)
    )
    .withColumn("PULocationID", col("PULocationID").cast("int"))
    .withColumn("DOLocationID", col("DOLocationID").cast("int"))
)

zones = (
    spark.read.option("header", "true")
    .csv(f"{BASE}/taxi_zone_lookup.csv")
    .select(
        col("LocationID").cast("int").alias("LocationID"),
        col("Borough").alias("Borough")
    )
)

trips.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")

query = f"""
WITH pu AS (
  SELECT LocationID AS PULocationID, Borough AS PickupBorough
  FROM zones
),
do AS (
  SELECT LocationID AS DOLocationID, Borough AS DropoffBorough
  FROM zones
),
j AS (
  SELECT t.PULocationID, t.DOLocationID, pu.PickupBorough, do.DropoffBorough
  FROM trips t
  LEFT JOIN pu ON t.PULocationID = pu.PULocationID
  LEFT JOIN do ON t.DOLocationID = do.DOLocationID
)
SELECT
  PickupBorough,
  DropoffBorough,
  COUNT(*) AS Trips
FROM j
WHERE PickupBorough IS NOT NULL
  AND DropoffBorough IS NOT NULL
  AND PickupBorough <> DropoffBorough
GROUP BY PickupBorough, DropoffBorough
ORDER BY Trips DESC
LIMIT {K}
"""

res = spark.sql(query)
res.show(200, truncate=False)

spark.stop()
