from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, hour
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

df_filtered = (
    df
    .filter((col("pickup_hour") >= h_start) & (col("pickup_hour") < h_end))
    .filter(col("trip_distance") > 0)
    .filter(col("fare_amount") > 0)
)

df_filtered.createOrReplaceTempView("taxi")

query = f"""
SELECT VendorID, pickup_date AS date, avg_tip_per_mile
FROM (
    SELECT
        VendorID,
        pickup_date,
        AVG(tip_amount / trip_distance) AS avg_tip_per_mile,
        ROW_NUMBER() OVER (
            PARTITION BY VendorID
            ORDER BY AVG(tip_amount / trip_distance) DESC
        ) AS rn
    FROM taxi
    GROUP BY VendorID, pickup_date
) t
WHERE rn <= {K}
ORDER BY VendorID, avg_tip_per_mile DESC
"""

result = spark.sql(query)

print("\n===== EXPLAIN FORMATTED =====\n")
result.explain("formatted")

result.show(50, truncate=False)

t1 = time.time()
print("\nQ2 SQL elapsed (seconds):", t1 - t0)

spark.stop()
