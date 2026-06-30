from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("WeatherAnalysis_Task2") \
    .master("local[*]") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("=" * 65)
print("  TASK 2 — AGGREGATIONS & SPARK SQL")
print("=" * 65)

df = spark.read.parquet("weather_cleaned.parquet")

df.createOrReplaceTempView("weather")

print("\n" + "─" * 65)
print("Q1 [DataFrame API] — Average weather conditions by month")
print("─" * 65)

q1 = df.groupBy("month") \
    .agg(
        F.round(F.avg("temp_c"),          2).alias("avg_temp_c"),
        F.round(F.avg("humidity"),        2).alias("avg_humidity"),
        F.round(F.avg("wind_speed_kmh"),  2).alias("avg_wind_kmh"),
        F.round(F.avg("visibility_km"),   2).alias("avg_visibility_km")
    ) \
    .orderBy("month")

q1.show(12)

print("\n" + "─" * 65)
print("Q2 [DataFrame API] — Yearly temperature statistics")
print("─" * 65)

q2 = df.groupBy("year") \
    .agg(
        F.round(F.avg("temp_c"), 2).alias("avg_temp_c"),
        F.round(F.max("temp_c"), 2).alias("max_temp_c"),
        F.round(F.min("temp_c"), 2).alias("min_temp_c"),
        F.round(F.avg("humidity"), 2).alias("avg_humidity")
    ) \
    .orderBy("year")

q2.show()

print("\n" + "─" * 65)
print("Q3 [Spark SQL] — Wind speed and frequency by weather condition")
print("─" * 65)

q3 = spark.sql("""
    SELECT
        summary,
        COUNT(*)                          AS hours_occurred,
        ROUND(AVG(wind_speed_kmh), 2)     AS avg_wind_kmh,
        ROUND(MAX(wind_speed_kmh), 2)     AS max_wind_kmh,
        ROUND(AVG(visibility_km), 2)      AS avg_visibility_km
    FROM weather
    GROUP BY summary
    HAVING COUNT(*) > 100
    ORDER BY avg_wind_kmh DESC
    LIMIT 10
""")

q3.show(truncate=False)

print("\n" + "─" * 65)
print("Q4 [Spark SQL] — Rain vs Snow: weather profile comparison")
print("─" * 65)

q4 = spark.sql("""
    SELECT
        precip_type,
        COUNT(*)                               AS total_hours,
        ROUND(AVG(temp_c), 2)                  AS avg_temp_c,
        ROUND(AVG(apparent_temp_c), 2)         AS avg_apparent_temp_c,
        ROUND(AVG(heat_index_diff), 2)         AS avg_heat_index_diff,
        ROUND(AVG(humidity), 2)                AS avg_humidity,
        ROUND(AVG(wind_speed_kmh), 2)          AS avg_wind_kmh,
        ROUND(AVG(visibility_km), 2)           AS avg_visibility_km,
        ROUND(AVG(pressure_mb), 2)             AS avg_pressure_mb
    FROM weather
    WHERE precip_type IN ('rain', 'snow')
    GROUP BY precip_type
    ORDER BY precip_type
""")

q4.show(truncate=False)

q1.write.mode("overwrite").parquet("agg_monthly_weather.parquet")
q2.write.mode("overwrite").parquet("agg_yearly_temp.parquet")
q3.write.mode("overwrite").parquet("agg_wind_by_condition.parquet")
q4.write.mode("overwrite").parquet("agg_rain_vs_snow.parquet")

print("\n[SAVE] All 4 aggregation results saved as parquet files.")
print("       (Used as input for Task 4 — Snowflake upload)\n")

spark.stop()
print("✓ Task 2 complete.")