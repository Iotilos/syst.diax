from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

spark = (SparkSession.builder
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

PARQ_2024 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024"
ZONE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/taxi_zone_lookup.csv"

D1 = "2024-01-01"
D2 = "2024-01-03"
h_start = 16
h_end = 20
TOPK = 15

t0 = time.time()

trips = spark.read.parquet(PARQ_2024).select(
    "tpep_pickup_datetime", "PULocationID", "DOLocationID", "pickup_date"
)

zones = (spark.read.option("header","true").csv(ZONE)
         .select(
             F.col("LocationID").cast("int").alias("LocationID"),
             F.col("Borough").alias("Borough"),
             F.col("Zone").alias("Zone")
         )
         .filter(F.col("LocationID").isNotNull())
)

filtered = (trips
    .filter((F.col("pickup_date") >= F.lit(D1)) & (F.col("pickup_date") <= F.lit(D2)))
    .filter((F.hour("tpep_pickup_datetime") >= F.lit(h_start)) & (F.hour("tpep_pickup_datetime") < F.lit(h_end)))
    .filter(F.col("PULocationID").isNotNull() & F.col("DOLocationID").isNotNull())
)

pu_counts = filtered.groupBy("PULocationID").agg(F.count("*").alias("pickups"))
do_counts = filtered.groupBy("DOLocationID").agg(F.count("*").alias("dropoffs"))

pu_enriched = (pu_counts
    .join(zones, pu_counts.PULocationID == zones.LocationID, "inner")
    .select(
        F.col("Borough").alias("Borough"),
        F.col("Zone").alias("Zone"),
        F.col("pickups").alias("pickups")
    )
)

do_enriched = (do_counts
    .join(zones, do_counts.DOLocationID == zones.LocationID, "inner")
    .select(
        F.col("Borough").alias("Borough"),
        F.col("Zone").alias("Zone"),
        F.col("dropoffs").alias("dropoffs")
    )
)

combined = (pu_enriched
    .join(do_enriched, on=["Borough","Zone"], how="full_outer")
    .withColumn("pickups", F.coalesce(F.col("pickups"), F.lit(0)))
    .withColumn("dropoffs", F.coalesce(F.col("dropoffs"), F.lit(0)))
)

res = (combined
    .withColumn("mx", F.greatest(F.col("pickups"), F.col("dropoffs")))
    .withColumn("mn", F.least(F.col("pickups"), F.col("dropoffs")))
    .withColumn("imbalance", F.col("mx") / F.greatest(F.lit(1), F.col("mn")))
    .select("Borough","Zone","pickups","dropoffs","imbalance")
    .orderBy(F.col("imbalance").desc(), F.greatest(F.col("pickups"), F.col("dropoffs")).desc())
    .limit(TOPK)
)

print("\n===== EXPLAIN FORMATTED (Q5 DF NO-BROADCAST) =====\n")
res.explain("formatted")

res.show(TOPK, truncate=False)

t1 = time.time()
print("\nQ5 DF NO-BROADCAST elapsed (seconds):", t1 - t0)

spark.stop()
