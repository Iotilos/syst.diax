from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

jvm = spark.sparkContext._jvm
jsc = spark.sparkContext._jsc
hconf = jsc.hadoopConfiguration()

print("pod DNS hdfs-namenode ->", jvm.java.net.InetAddress.getByName("hdfs-namenode").getHostAddress())

URI = jvm.java.net.URI
Path = jvm.org.apache.hadoop.fs.Path
FileSystem = jvm.org.apache.hadoop.fs.FileSystem

fs = FileSystem.get(URI("hdfs://hdfs-namenode:8020"), hconf)

def exists(p):
    try:
        return fs.exists(Path(p))
    except Exception as e:
        print("exists failed for", p, ":", str(e).splitlines()[0])
        return False

def ls(p):
    try:
        st = fs.listStatus(Path(p))
        print("\nHDFS LS", p)
        for s in st:
            print(" ", s.getPath().toString())
    except Exception as e:
        print("\nHDFS LS", p, "FAILED:", str(e).splitlines()[0])

for p in ["/", "/data", "/user", "/datasets", "/tmp"]:
    print("exists", p, "=", exists(p))

ls("/")
if exists("/data"):
    ls("/data")

spark.stop()
