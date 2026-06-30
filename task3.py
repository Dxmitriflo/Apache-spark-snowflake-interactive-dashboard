from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("WeatherAnalysis_Task3") \
    .master("local[*]") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

print("=" * 65)
print("  TASK 3 — WINDOW FUNCTIONS")
print("=" * 65)

df = spark.read.parquet("weather_cleaned.parquet")

print("\n" + "─" * 65)
print("WINDOW 1 — Rank months by avg temperature within each year")
print("─" * 65)

monthly_avg = df.groupBy("year", "month") \
    .agg(
        F.round(F.avg("temp_c"),         2).alias("avg_temp_c"),
        F.round(F.avg("wind_speed_kmh"), 2).alias("avg_wind_kmh"),
        F.round(F.avg("humidity"),       2).alias("avg_humidity")
    )

window_rank = Window.partitionBy("year").orderBy(F.desc("avg_temp_c"))

ranked = monthly_avg.withColumn("temp_rank", F.rank().over(window_rank)) \
    .orderBy("year", "temp_rank")

print("Top 3 hottest months per year:")
ranked.filter(F.col("temp_rank") <= 3) \
    .select("year", "month", "avg_temp_c", "avg_wind_kmh", "temp_rank") \
    .show(36)

print("\n" + "─" * 65)
print("WINDOW 2 — Cumulative hourly count by precip type per year")
print("─" * 65)

precip_monthly = df.filter(F.col("precip_type").isin("rain", "snow")) \
    .groupBy("year", "month", "precip_type") \
    .agg(F.count("*").alias("hours_this_month"))

window_cumul = Window \
    .partitionBy("year", "precip_type") \
    .orderBy("month") \
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)

cumulative = precip_monthly \
    .withColumn("cumulative_hours", F.sum("hours_this_month").over(window_cumul)) \
    .orderBy("year", "precip_type", "month")

print("Cumulative precipitation hours (year=2016 sample):")
cumulative.filter(F.col("year") == 2016) \
    .select("year", "month", "precip_type", "hours_this_month", "cumulative_hours") \
    .show(24)

print("\n" + "─" * 65)
print("WINDOW 3 — Month-over-month temperature change per year")
print("─" * 65)


window_lag = Window.partitionBy("year").orderBy("month")

mom_change = monthly_avg \
    .withColumn("prev_month_temp", F.lag("avg_temp_c", 1).over(window_lag)) \
    .withColumn(
        "temp_change_c",
        F.round(F.col("avg_temp_c") - F.col("prev_month_temp"), 2)
    ) \
    .withColumn(
        "pct_change",
        F.round(
            (F.col("avg_temp_c") - F.col("prev_month_temp")) /
            F.abs(F.col("prev_month_temp")) * 100, 2
        )
    ) \
    .orderBy("year", "month")

print("Month-over-month temperature change (year=2015 sample):")
mom_change.filter(F.col("year") == 2015) \
    .select("year", "month", "avg_temp_c", "prev_month_temp", "temp_change_c", "pct_change") \
    .show(12)

print("Largest single-month temperature jumps across all years:")
mom_change.filter(F.col("temp_change_c").isNotNull()) \
    .orderBy(F.desc("temp_change_c")) \
    .select("year", "month", "avg_temp_c", "prev_month_temp", "temp_change_c") \
    .show(10)

ranked.write.mode("overwrite").parquet("window_monthly_rank.parquet")
cumulative.write.mode("overwrite").parquet("window_cumulative_precip.parquet")
mom_change.write.mode("overwrite").parquet("window_mom_temp_change.parquet")

print("\n[SAVE] All 3 window function results saved as parquet files.")
print("       (Used as input for Task 4 — Snowflake upload)\n")

spark.stop()
print("✓ Task 3 complete.")