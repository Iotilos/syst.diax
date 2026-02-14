from pyspark.sql import SparkSession
import time

spark = SparkSession.builder.getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")

CSV_2024 = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/data/yellow_tripdata_2024.csv"
ZONE = "hdfs://hdfs-namenode.default.svc.cluster.local:9000/user/tgogoulas/data/taxi_zone_lookup.csv"

# Βάλε το ίδιο εξατομικευμένο φίλτρο που χρησιμοποίησες στο Q4 SQL
D1 = "2024-01-01"
D2 = "2024-01-03"
h_start = 16
h_end = 20

t0 = time.time()

def split_csv_line(line: str):
    # Απλό split. Για NYC taxi CSV συνήθως αρκεί.
    # Αν έσκαγε από commas μέσα σε quotes, θα θέλαμε csv module, αλλά κατά κανόνα δεν έχει τέτοια στα numeric fields.
    return line.split(",")

# 1) Load + broadcast lookup LocationID -> Borough
zone_lines = sc.textFile(ZONE)
zone_header = zone_lines.first()
zone_rdd = zone_lines.filter(lambda x: x != zone_header).map(split_csv_line)

# taxi_zone_lookup columns: LocationID,Borough,Zone,service_zone
# κρατάμε LocationID και Borough
zone_map = (
    zone_rdd
    .filter(lambda f: len(f) >= 2 and f[0].strip() != "")
    .map(lambda f: (int(f[0].strip()), f[1].strip()))
    .collectAsMap()
)
b_zone = sc.broadcast(zone_map)

# 2) Read trips CSV as text (MR πάνω σε csv)
lines = sc.textFile(CSV_2024)
header = lines.first()
data = lines.filter(lambda x: x != header).map(split_csv_line)

# Βρες indices από το header για να μην βασιζόμαστε σε “μαγικούς” αριθμούς
cols = header.split(",")
idx = {c: i for i, c in enumerate(cols)}

need = ["tpep_pickup_datetime", "PULocationID", "payment_type", "fare_amount", "tip_amount"]
for c in need:
    if c not in idx:
        raise RuntimeError(f"Missing column in CSV header: {c}")

i_dt = idx["tpep_pickup_datetime"]
i_pu = idx["PULocationID"]
i_pay = idx["payment_type"]
i_fare = idx["fare_amount"]
i_tip = idx["tip_amount"]

def in_window(fields):
    if len(fields) <= max(i_dt, i_pu, i_pay, i_fare, i_tip):
        return False

    dt = fields[i_dt].strip()
    pu = fields[i_pu].strip()

    if not dt or not pu:
        return False

    # dt format expected: YYYY-MM-DD HH:MM:SS
    d = dt[0:10]
    hh_str = dt[11:13]
    if len(d) != 10 or len(hh_str) != 2:
        return False

    # date filter (lexicographic works for YYYY-MM-DD)
    if d < D1 or d > D2:
        return False

    try:
        hh = int(hh_str)
    except:
        return False

    if hh < h_start or hh >= h_end:
        return False

    return True

def map_to_stats(fields):
    # key: PickupBorough
    # values: (Trips=1, CardTrips, TipRateSumCard, TipRateCountCard)
    pu = fields[i_pu].strip()
    pay = fields[i_pay].strip()
    fare = fields[i_fare].strip()
    tip = fields[i_tip].strip()

    try:
        pu_id = int(float(pu))  # μερικές φορές έρχονται σαν "142.0"
    except:
        return None

    borough = b_zone.value.get(pu_id)
    if borough is None or borough == "":
        return None

    trips = 1

    card = 0
    tip_rate_sum = 0.0
    tip_rate_cnt = 0

    try:
        pay_i = int(float(pay)) if pay != "" else None
    except:
        pay_i = None

    if pay_i == 1:
        card = 1
        try:
            fare_f = float(fare)
            tip_f = float(tip)
            if fare_f > 0:
                tip_rate_sum = tip_f / fare_f
                tip_rate_cnt = 1
        except:
            pass

    return (borough, (trips, card, tip_rate_sum, tip_rate_cnt))

def reduce_stats(a, b):
    return (a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3])

agg = (
    data
    .filter(in_window)
    .map(map_to_stats)
    .filter(lambda x: x is not None)
    .reduceByKey(reduce_stats)
)

# compute final metrics
final = agg.map(lambda kv: (
    kv[0],  # Borough
    kv[1][0],  # Trips
    (kv[1][1] / kv[1][0]) if kv[1][0] > 0 else 0.0,  # card_share
    (kv[1][2] / kv[1][3]) if kv[1][3] > 0 else None  # avg_tip_rate_card
))

# sort desc by avg_tip_rate_card (None last)
sorted_res = final.sortBy(lambda x: (x[3] is None, -(x[3] if x[3] is not None else -1.0)), ascending=True)

out = sorted_res.collect()

t1 = time.time()
print("\n===== Q4 RDD RESULT (sorted by avg_tip_rate_card DESC) =====\n")
print(f"{'PickupBorough':<15} {'Trips':>8} {'card_share':>12} {'avg_tip_rate_card':>18}")
for b, trips, card_share, avg_tip_rate in out:
    avg_str = "NULL" if avg_tip_rate is None else f"{avg_tip_rate:.12f}"
    print(f"{b:<15} {trips:>8} {card_share:>12.5f} {avg_str:>18}")

print("\nQ4 RDD elapsed (seconds):", (t1 - t0))

spark.stop()
