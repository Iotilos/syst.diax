from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, count as Fcount
import time

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PARQ_2024 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024"
ZONE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/taxi_zone_lookup.csv"

# Βάλε εδώ τις 3 μέρες του εξατομικευμένου φίλτρου σου
D1 = "2024-01-01"
D2 = "2024-01-03"

h_start = 16
h_end = 20
K = 15

t0 = time.time()

trips = spark.read.parquet(PARQ_2024)

zones = (
    spark.read.option("header","true").csv(ZONE)
    .select(col("LocationID").cast("int").alias("LocationID"),
            col("Borough").alias("Borough"))
)

pu = zones.withColumnRenamed("LocationID","PULocationID").withColumnRenamed("Borough","PickupBorough")
do = zones.withColumnRenamed("LocationID","DOLocationID").withColumnRenamed("Borough","DropoffBorough")

trips_f = (
    trips
    .filter((col("pickup_date") >= D1) & (col("pickup_date") <= D2))
    .filter((hour(col("tpep_pickup_datetime")) >= h_start) & (hour(col("tpep_pickup_datetime")) < h_end))
)

res = (
    trips_f.join(pu, on="PULocationID")
           .join(do, on="DOLocationID")
           .filter(col("PickupBorough") != col("DropoffBorough"))
           .groupBy("PickupBorough","DropoffBorough")
           .agg(Fcount("*").alias("Trips"))
           .orderBy(col("Trips").desc())
           .limit(K)
)

print("\n===== EXPLAIN FORMATTED (Q3 PARQUET DF) =====\n")
res.explain("formatted")

res.show(50, truncate=False)

t1 = time.time()
print("\nQ3 PARQUET DF elapsed (seconds):", t1 - t0)

spark.stop()
