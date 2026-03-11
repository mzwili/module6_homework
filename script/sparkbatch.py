#!/usr/bin/env python
import os
import subprocess
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# 1. Initialize Spark
spark = SparkSession.builder \
    .appName("zoomcamp-batch") \
    .master("local[*]") \
    .getOrCreate()

print(f"Spark Version: {spark.version}")

# 2. Setup Directories
os.makedirs("../data", exist_ok=True)
os.makedirs("../output", exist_ok=True)

# 3. Download Files (Replacing get_ipython().system)
def download_file(url, path):
    if not os.path.exists(path):
        print(f"Downloading {url}...")
        subprocess.run(["wget", "-P", "../data", url])
    else:
        print(f"File {path} already exists.")

download_file("https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-11.parquet", "../data/yellow_tripdata_2025-11.parquet")
download_file("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv", "../data/taxi_zone_lookup.csv")

# 4. Process Yellow Trip Data
df = spark.read.parquet("../data/yellow_tripdata_2025-11.parquet")

# Repartition and Save
df.repartition(4).write.mode("overwrite").parquet("../output/yellow_2025_11_repartitioned")

# 5. Count records for Nov 15th
count_nov_15 = df.filter(F.to_date(F.col("tpep_pickup_datetime")) == "2025-11-15").count()
print(f"Trips on Nov 15th: {count_nov_15}")

# 6. Longest Trip in Hours
df = df.withColumn(
    "trip_hours",
    (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 3600
)
print("Longest Trip (Hours):")
df.selectExpr("max(trip_hours)").show()

# 7. Least Frequent Pickup Zone
zones = spark.read.option("header", True).csv("../data/taxi_zone_lookup.csv")

df_join = df.join(zones, df.PULocationID == zones.LocationID)

print("Least Frequent Pickup Zones:")
df_join.groupBy("Zone") \
    .agg(F.count("*").alias("total")) \
    .orderBy("total") \
    .limit(5).show()

# 8. Cleanup
spark.stop()
