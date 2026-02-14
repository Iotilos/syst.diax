from pyspark.sql import SparkSession
from datetime import datetime

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"
path = f"{BASE}/yellow_tripdata_2015.csv"
K = 15  # ΑΜ 2121256

def parse(line):
    try:
        f = line.split(",")

        vendor = int(f[0])

        pickup_ts = datetime.strptime(f[1], "%Y-%m-%d %H:%M:%S")
        hour_ = pickup_ts.hour
        if hour_ < 16 or hour_ >= 20:
            return None

        date = pickup_ts.strftime("%Y-%m-%d")

        trip_distance = float(f[4])
        fare_amount = float(f[12])
        tip_amount = float(f[15])

        if trip_distance <= 0 or fare_amount <= 0:
            return None

        tip_per_mile = tip_amount / trip_distance
        return ((vendor, date), (tip_per_mile, 1))
    except:
        return None

rdd = (
    sc.textFile(path)
      .zipWithIndex()
      .filter(lambda x: x[1] > 0)   # skip header
      .map(lambda x: x[0])
      .map(parse)
      .filter(lambda x: x is not None)
)

# avg per (VendorID, date)
agg = rdd.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
daily_avg = agg.mapValues(lambda x: x[0] / x[1])  # ((vendor,date), avg)

# group by vendor and keep top-K dates by avg
by_vendor = daily_avg.map(lambda x: (x[0][0], (x[0][1], x[1])))  # (vendor, (date, avg))

def topk(seq):
    # seq is iterable of (date, avg)
    return sorted(seq, key=lambda t: t[1], reverse=True)[:K]

res = by_vendor.groupByKey().mapValues(topk).sortByKey()

# print in same style as DF/SQL outputs
for vendor, items in res.collect():
    for date, avgval in items:
        print(vendor, date, avgval)

spark.stop()
