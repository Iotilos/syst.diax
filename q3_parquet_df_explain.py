from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour, count as Fcount

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PARQ_2024 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024"
ZONE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/taxi_zone_lookup.csv"

h_start = 16
h_end = 20
K = 15

trips = spark.read.parquet(PARQ_2024)

zone = (
    spark.read.option("header","true").csv(ZONE)
    .select(col("LocationID").cast("int").alias("LocationID"),
            col("Borough"))
)

trips2 = (
    trips
    .withColumn("pickup_hour", hour(col("tpep_pickup_datetime")))
    .filter((col("pickup_hour") >= h_start) & (col("pickup_hour") < h_end))
)

pu = zone.withColumnRenamed("LocationID", "PULocationID") \
         .withColumnRenamed("Borough", "PickupBorough")

do = zone.withColumnRenamed("LocationID", "DOLocationID") \
         .withColumnRenamed("Borough", "DropoffBorough")

res = (
    trips2.join(pu, on="PULocationID")
          .join(do, on="DOLocationID")
          .filter(col("PickupBorough") != col("DropoffBorough"))
          .groupBy("PickupBorough", "DropoffBorough")
          .agg(Fcount("*").alias("Trips"))
          .orderBy(col("Trips").desc())
          .limit(K)
)

print("\n===== EXPLAIN FORMATTED (Q3 PARQUET DF) =====\n")
res.explain("formatted")

spark.stop()
