from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

jsc = spark.sparkContext._jsc
hconf = jsc.hadoopConfiguration()
default_fs = hconf.get("fs.defaultFS")
print("fs.defaultFS =", default_fs)

fs = jsc.hadoopConfiguration()
spark_fs = spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.get(hconf)

def ls(path):
    try:
        p = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(path)
        statuses = spark_fs.listStatus(p)
        print(f"\nLS {path}")
        for s in statuses:
            print("  ", s.getPath().toString())
    except Exception as e:
        print(f"\nLS {path} FAILED:", str(e).splitlines()[0])

# δοκίμασε μερικές συνηθισμένες ρίζες
ls("/")
ls("/data")
ls("/datasets")
ls("/user")
ls("/tmp")

spark.stop()
