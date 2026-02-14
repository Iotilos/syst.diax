NYC Taxi Analytics with Spark (Q1–Q6)

Περιγραφή
Το project υλοποιεί τα ερωτήματα Q1–Q6 της εργασίας πάνω στα NYC Yellow Taxi δεδομένα.
Χρησιμοποιούνται διαφορετικά APIs του Spark (RDD / DataFrame / SparkSQL) και συγκρίνονται χρόνοι
εκτέλεσης σε CSV vs Parquet (partitioned όπου εφαρμόζεται), καθώς και επιλογές join στρατηγικής μέσω EXPLAIN.

Datasets (HDFS paths όπως χρησιμοποιήθηκαν στα scripts)
2015 (CSV): /user/tgogoulas/data/yellow_tripdata_2015-01.csv
2024 (CSV): /user/tgogoulas/data/yellow_tripdata_2024-01.csv
Taxi zones (CSV): /user/tgogoulas/data/taxi_zone_lookup.csv
2024 Parquet (partitioned by pickup_date): /user/tgogoulas/data/parquet_v2/yellow_tripdata_2024

Προαπαιτούμενα
- Spark 3.5.x
- Πρόσβαση σε HDFS (fs.defaultFS στο cluster)
- spark-submit διαθέσιμο

Εκτέλεση (ενδεικτικά)
Τα scripts τρέχουν με spark-submit και fs.defaultFS προς το HDFS namenode.

Q1
- RDD: q1_rdd.py
- DF χωρίς UDF: q1_df_noudf.py
- DF με UDF: q1_df_udf.py
- Parquet DF: q1_parquet_df.py

Q2
- RDD: q2_rdd.py
- DF: q2_df.py
- SQL: q2_sql.py

Q3
- DF (CSV): q3_df.py
- SQL (CSV): q3_sql.py
- DF (Parquet): q3_parquet_df.py / q3_parquet_df_explain.py
- SQL (Parquet): q3_parquet_sql.py

Q4
- RDD: q4_rdd.py
- SQL (CSV): q4_csv_sql.py
- SQL (Parquet): q4_parquet_sql.py

Q5
- DF default (broadcast/AQE): q5_df_default.py
- DF no-broadcast (threshold -1, AQE off): q5_df_nobroadcast.py

Q6
- DF scaling: q6_df_scale.py

Παράδειγμα εκτέλεσης
HADOOP_USER_NAME=tgogoulas /opt/spark/bin/spark-submit \
  --conf spark.hadoop.fs.defaultFS=hdfs://hdfs-namenode.default.svc.cluster.local:9000 \
  q3_parquet_sql.py

Scaling (Q6)
Τα configs για (2x4 cores/8GB), (4x2 cores/4GB), (8x1 core/2GB) δίνονται/ρυθμίζονται στο q6_df_scale.py
και στα αντίστοιχα spark-submit flags.
