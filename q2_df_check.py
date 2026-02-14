from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, hour, to_date, avg, desc, row_number, count
from pyspark.sql.window import Window

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"
K = 15

df = (
    spark.read.option("header", "true")
    .csv(f"{BASE}/yellow_tripdata_2015.csv")
    .withColumn("pickup_ts", to_timestamp(col("tpep_pickup_datetime"), "yyyy-MM-dd HH:mm:ss"))
    .withColumn("pickup_hour", hour(col("pickup_ts")))
    .filter((col("pickup_hour") >= 16) & (col("pickup_hour") < 20))
    .withColumn("VendorID", col("VendorID").cast("int"))
    .withColumn("trip_distance", col("trip_distance").cast("double"))
    .withColumn("tip_amount", col("tip_amount").cast("double"))
    .withColumn("fare_amount", col("fare_amount").cast("double"))
    .withColumn("date", to_date(col("pickup_ts")))
    .filter((col("trip_distance") > 0) & (col("fare_amount") > 0))
    .withColumn("tip_per_mile", col("tip_amount") / col("trip_distance"))
)

daily = df.groupBy("VendorID", "date").agg(avg(col("tip_per_mile")).alias("avg_tip_per_mile"))

w = Window.partitionBy("VendorID").orderBy(desc("avg_tip_per_mile"))

res = (
    daily.withColumn("rn", row_number().over(w))
         .filter(col("rn") <= K)
         .select("VendorID", col("date").cast("string").alias("date"), "avg_tip_per_mile")
)

res.groupBy("VendorID").agg(count("*").alias("rows")).orderBy("VendorID").show()

spark.stop()
