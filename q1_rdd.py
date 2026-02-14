from pyspark.sql import SparkSession
import math
from datetime import datetime

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext

BASE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data"
path = f"{BASE}/yellow_tripdata_2015.csv"

def haversine_km(lat1, lon1, lat2, lon2):
    R = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi/2.0)**2 + math.cos(phi1)*math.cos(phi2)*math.sin(dlmb/2.0)**2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return R * c

def parse(line):
    try:
        f = line.split(",")

        pickup_ts = datetime.strptime(f[1], "%Y-%m-%d %H:%M:%S")
        dropoff_ts = datetime.strptime(f[2], "%Y-%m-%d %H:%M:%S")
        pickup_hour = pickup_ts.hour

        if pickup_hour < 16 or pickup_hour >= 20:
            return None

        duration_min = (dropoff_ts - pickup_ts).total_seconds() / 60.0
        if duration_min <= 0:
            return None

        plat = float(f[6])
        plon = float(f[5])
        dlat = float(f[10])
        dlon = float(f[9])

        if plat == 0 or plon == 0 or dlat == 0 or dlon == 0:
            return None
        if not (-90 <= plat <= 90 and -90 <= dlat <= 90 and -180 <= plon <= 180 and -180 <= dlon <= 180):
            return None

        dist = haversine_km(plat, plon, dlat, dlon)
        return (pickup_hour, (1, duration_min, dist))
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

def comb(a, b):
    return (
        a[0] + b[0],
        a[1] + b[1],
        a[2] + b[2],
    )

agg = rdd.reduceByKey(comb)

res = agg.mapValues(lambda x: (
    x[0],
    x[1] / x[0],
    x[2] / x[0]   # proxy: mean haversine (θα σχολιαστεί ότι το P90 δεν βγαίνει ακριβώς σε RDD)
)).sortByKey()

for h, (trips, avgdur, meandist) in res.collect():
    print(h, trips, avgdur, meandist)

spark.stop()
