from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("WeatherAnalysis_Task1") \
    .master("local[*]") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("=" * 65)
print("  TASK 1 — LOAD, CLEAN & PROFILE")
print("=" * 65)


df_raw = spark.read.csv(
    "weatherHistory_2.csv",   
    header=True,
    inferSchema=True
)

print(f"\n[LOAD] Raw rows loaded : {df_raw.count():,}")
print(f"[LOAD] Columns         : {len(df_raw.columns)}")

print("\n--- Raw Schema ---")
df_raw.printSchema()

df = df_raw \
    .withColumnRenamed("Formatted Date",           "timestamp") \
    .withColumnRenamed("Summary",                  "summary") \
    .withColumnRenamed("Precip Type",              "precip_type") \
    .withColumnRenamed("Temperature (C)",          "temp_c") \
    .withColumnRenamed("Apparent Temperature (C)", "apparent_temp_c") \
    .withColumnRenamed("Humidity",                 "humidity") \
    .withColumnRenamed("Wind Speed (km/h)",        "wind_speed_kmh") \
    .withColumnRenamed("Wind Bearing (degrees)",   "wind_bearing_deg") \
    .withColumnRenamed("Visibility (km)",          "visibility_km") \
    .withColumnRenamed("Loud Cover",               "loud_cover") \
    .withColumnRenamed("Pressure (millibars)",     "pressure_mb") \
    .withColumnRenamed("Daily Summary",            "daily_summary")


df = df.withColumn("timestamp", F.col("timestamp").cast(TimestampType()))

df = df.withColumn(
    "heat_index_diff",
    F.round(F.col("apparent_temp_c") - F.col("temp_c"), 4)
)

df = df \
    .withColumn("year",  F.year("timestamp")) \
    .withColumn("month", F.month("timestamp")) \
    .withColumn("hour",  F.hour("timestamp"))

print("\n--- Cleaned Schema ---")
df.printSchema()

print("\n--- Null Counts per Column ---")
null_counts = df.select([
    F.count(F.when(F.col(c).isNull(), c)).alias(c)
    for c in df.columns
])
null_counts.show(vertical=True)

rows_before = df.count()

df_clean = df.filter(
    F.col("temp_c").isNotNull() &
    F.col("humidity").isNotNull() &
    F.col("pressure_mb").isNotNull() &
    F.col("wind_speed_kmh").isNotNull() &
    F.col("precip_type").isNotNull() &        
    (F.col("pressure_mb") > 0) &            
    (F.col("humidity").between(0, 1)) &       
    (F.col("wind_speed_kmh") >= 0)            
)

rows_after = df_clean.count()
print(f"\n[CLEAN] Rows before cleaning : {rows_before:,}")
print(f"[CLEAN] Rows removed         : {rows_before - rows_after:,}")
print(f"[CLEAN] Rows after cleaning  : {rows_after:,}")

print("\n--- Numeric Column Statistics ---")
df_clean.select(
    "temp_c", "apparent_temp_c", "humidity",
    "wind_speed_kmh", "visibility_km", "pressure_mb", "heat_index_diff"
).describe().show()

print("--- Precip Type Distribution ---")
df_clean.groupBy("precip_type") \
    .agg(F.count("*").alias("count")) \
    .orderBy(F.desc("count")) \
    .show()

print("--- Year Distribution ---")
df_clean.groupBy("year") \
    .agg(F.count("*").alias("count")) \
    .orderBy("year") \
    .show()

print("--- Sample Cleaned Rows (with derived column) ---")
df_clean.select(
    "timestamp", "summary", "precip_type",
    "temp_c", "apparent_temp_c", "heat_index_diff",
    "humidity", "wind_speed_kmh"
).show(5, truncate=False)

df_clean.write.mode("overwrite").parquet("weather_cleaned.parquet")
