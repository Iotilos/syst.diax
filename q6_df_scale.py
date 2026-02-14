from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PARQ_2024 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024"
ZONE_CSV  = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/taxi_zone_lookup.csv"

D1 = "2024-01-01"
D2 = "2024-01-03"
h_start = 16
h_end   = 20

t0 = time.time()

trips = (spark.read.parquet(PARQ_2024)
    .select(
        "VendorID",
        "tpep_pickup_datetime",
        "pickup_date",
        "PULocationID",
        "total_amount",
        "congestion_surcharge",
        "airport_fee",
    )
)

zones = (spark.read.option("header", "true").csv(ZONE_CSV)
    .select(
        F.col("LocationID").cast("int").alias("LocationID"),
        F.col("service_zone").alias("service_zone")
    )
    .filter(F.col("LocationID").isNotNull())
)

filtered = (trips
    .filter((F.col("pickup_date") >= F.lit(D1)) & (F.col("pickup_date") <= F.lit(D2)))
    .filter((F.hour("tpep_pickup_datetime") >= F.lit(h_start)) & (F.hour("tpep_pickup_datetime") < F.lit(h_end)))
    .filter(F.col("PULocationID").isNotNull())
    .filter(F.col("VendorID").isNotNull())
)

enriched = (filtered
    .join(zones, filtered.PULocationID == zones.LocationID, "inner")
    .select(
        F.col("VendorID").cast("int").alias("VendorID"),
        F.col("service_zone").alias("service_zone"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
        F.col("airport_fee").cast("double").alias("airport_fee"),
    )
)

enriched2 = enriched.withColumn(
    "ca_component",
    F.coalesce(F.col("congestion_surcharge"), F.lit(0.0)) + F.coalesce(F.col("airport_fee"), F.lit(0.0))
)

res = (enriched2
    .groupBy("VendorID", "service_zone")
    .agg(
        F.count("*").alias("Trips"),
        F.sum("total_amount").alias("TotalRevenue"),
        F.sum("ca_component").alias("CongestionAirport"),
    )
    .withColumn(
        "Share",
        F.when(F.col("TotalRevenue") > 0, F.col("CongestionAirport") / F.col("TotalRevenue")).otherwise(F.lit(None))
    )
    .withColumn(
        "AvgRevenuePerTrip",
        F.when(F.col("Trips") > 0, F.col("TotalRevenue") / F.col("Trips")).otherwise(F.lit(None))
    )
)

print("\n===== EXPLAIN FORMATTED (Q6 DF) =====\n")
res.orderBy(F.col("Trips").desc()).explain("formatted")

print("\n===== Q6 RESULT (top 30 by Trips) =====")
res.orderBy(F.col("Trips").desc()).show(30, truncate=False)

t1 = time.time()
print("\nQ6 DF elapsed (seconds):", t1 - t0)

spark.stop()
