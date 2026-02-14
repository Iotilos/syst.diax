from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
jsc = spark.sparkContext._jsc
hconf = jsc.hadoopConfiguration()

print("fs.defaultFS =", hconf.get("fs.defaultFS"))

jvm = spark.sparkContext._jvm
Path = jvm.org.apache.hadoop.fs.Path
FileSystem = jvm.org.apache.hadoop.fs.FileSystem
fs = FileSystem.get(hconf)

def exists(p):
    try:
        return fs.exists(Path(p))
    except Exception as e:
        return f"ERR: {str(e).splitlines()[0]}"

def ls(p, limit=50):
    try:
        sts = fs.listStatus(Path(p))
        out = []
        for s in sts[:limit]:
            out.append(s.getPath().toString())
        return out
    except Exception as e:
        return [f"LS_ERR: {str(e).splitlines()[0]}"]

candidates = [
    "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/",
    "hdfs://hdfs-namenode.default.svc.cluster.local:8020/user/tgogoulas/data/parquet_v2/",
    "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024",
    "hdfs://hdfs-namenode.default.svc.cluster.local:8020/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024",
    "file:/user/tgogoulas/data/parquet_v2/",
    "file:/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024",
    "file:/opt/spark/work-dir/user/tgogoulas/data/parquet_v2/yellow_tripdata_2024",
]

for p in candidates:
    ex = exists(p)
    print("\nEXISTS", p, "=>", ex)
    if ex is True:
        print("LS", p)
        for x in ls(p):
            print(" ", x)

spark.stop()
