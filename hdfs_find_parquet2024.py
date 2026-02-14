from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

jsc = spark.sparkContext._jsc
hconf = jsc.hadoopConfiguration()

# Force HDFS defaultFS so FileSystem points to HDFS and όχι file:///
hconf.set("fs.defaultFS", "hdfs://hdfs-namenode.default.svc.cluster.local:9000")

fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(hconf)
Path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path

def ls(path):
    p = Path(path)
    try:
        if not fs.exists(p):
            print(f"NOT EXISTS: {path}")
            return
        stats = fs.listStatus(p)
        print(f"\nLS {path}")
        for s in stats:
            print(" ", s.getPath().toString())
    except Exception as e:
        print(f"LS FAILED {path}: {str(e).splitlines()[0]}")

# κοίτα στα “λογικά” σημεία
ls("hdfs:///user/tgogoulas")
ls("hdfs:///user/tgogoulas/data")
ls("hdfs:///user/tgogoulas/data/parquet_v2")
ls("hdfs:///user/tgogoulas/data/parquet_v2/yellow_tripdata_2015")
ls("hdfs:///user/tgogoulas/data/parquet_v2/yellow_tripdata_2024")

spark.stop()
