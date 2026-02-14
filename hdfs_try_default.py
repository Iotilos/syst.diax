from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

jvm = spark.sparkContext._jvm
hconf = spark.sparkContext._jsc.hadoopConfiguration()

HOST = "hdfs-namenode.default.svc.cluster.local"
URI = jvm.java.net.URI
Path = jvm.org.apache.hadoop.fs.Path
FileSystem = jvm.org.apache.hadoop.fs.FileSystem

def try_port(port: int):
    print("\n=== TRY", f"hdfs://{HOST}:{port}", "===")
    try:
        fs = FileSystem.get(URI(f"hdfs://{HOST}:{port}"), hconf)
        ok_root = fs.exists(Path("/"))
        ok_data = fs.exists(Path("/data"))
        print("exists / =", ok_root)
        print("exists /data =", ok_data)
        if ok_data:
            st = fs.listStatus(Path("/data"))
            print("LS /data:")
            for s in st[:20]:
                print(" ", s.getPath().toString())
    except Exception as e:
        print("FAILED:", str(e).splitlines()[0])

print("dns", HOST, "->", jvm.java.net.InetAddress.getByName(HOST).getHostAddress())

for p in [8020, 9000]:
    try_port(p)

spark.stop()
