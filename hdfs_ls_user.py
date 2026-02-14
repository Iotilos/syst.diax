from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

jvm = spark.sparkContext._jvm
hconf = spark.sparkContext._jsc.hadoopConfiguration()
URI = jvm.java.net.URI
Path = jvm.org.apache.hadoop.fs.Path
FileSystem = jvm.org.apache.hadoop.fs.FileSystem

fs = FileSystem.get(URI("hdfs://hdfs-namenode:8020"), hconf)

def ls(p):
    st = fs.listStatus(Path(p))
    print("\nHDFS LS", p)
    for s in st:
        print(" ", s.getPath().toString())

ls("/user")
spark.stop()
