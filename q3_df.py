from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, hour, to_date, count, desc

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"
K = 15  # αν η εκφώνηση ορίζει άλλο K για Q3, το αλλάζεις εδώ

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

joined = (
    trips
    .join(zones.select(col("LocationID").alias("PULocationID"), col("Borough").alias("PickupBorough")),
          on="PULocationID", how="left")
    .join(zones.select(col("LocationID").alias("DOLocationID"), col("Borough").alias("DropoffBorough")),
          on="DOLocationID", how="left")
)

flows = (
    joined
    .filter(col("PickupBorough").isNotNull() & col("DropoffBorough").isNotNull())
    .filter(col("PickupBorough") != col("DropoffBorough"))
    .groupBy("PickupBorough", "DropoffBorough")
    .agg(count("*").alias("Trips"))
    .orderBy(desc("Trips"))
    .limit(K)
)

flows.show(200, truncate=False)

spark.stop()
