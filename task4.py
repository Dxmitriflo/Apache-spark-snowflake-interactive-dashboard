import snowflake.connector
import pandas as pd
from pyspark.sql import SparkSession

SNOWFLAKE_ACCOUNT  = "taawdin-pt83341"
SNOWFLAKE_USER     = "DXMITRIFLO"
SNOWFLAKE_PASSWORD = "Flofloflo041203"
SNOWFLAKE_DATABASE = "WEATHER_DB"
SNOWFLAKE_SCHEMA   = "WEATHER_SCHEMA"
SNOWFLAKE_WH       = "COMPUTE_WH"

print("=" * 65)
print("  TASK 4 — LOAD DATA INTO SNOWFLAKE")
print("=" * 65)

print("\n[SPARK] Loading parquet files...")

spark = SparkSession.builder \
    .appName("WeatherAnalysis_Task4") \
    .master("local[*]") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df_monthly   = spark.read.parquet("agg_monthly_weather.parquet").toPandas()
df_yearly    = spark.read.parquet("agg_yearly_temp.parquet").toPandas()
df_wind      = spark.read.parquet("agg_wind_by_condition.parquet").toPandas()
df_precip    = spark.read.parquet("agg_rain_vs_snow.parquet").toPandas()
df_rank      = spark.read.parquet("window_monthly_rank.parquet").toPandas()
df_cumul     = spark.read.parquet("window_cumulative_precip.parquet").toPandas()
df_mom       = spark.read.parquet("window_mom_temp_change.parquet").toPandas()

spark.stop()
print("[SPARK] All parquet files loaded.")

print("\n[SNOWFLAKE] Connecting...")
conn = snowflake.connector.connect(
    account  = SNOWFLAKE_ACCOUNT,
    user     = SNOWFLAKE_USER,
    password = SNOWFLAKE_PASSWORD,
    warehouse= SNOWFLAKE_WH
)
cur = conn.cursor()
print("[SNOWFLAKE] Connected successfully.")

print("\n[SNOWFLAKE] Setting up database and schema...")
cur.execute(f"CREATE DATABASE IF NOT EXISTS {SNOWFLAKE_DATABASE}")
cur.execute(f"USE DATABASE {SNOWFLAKE_DATABASE}")
cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_SCHEMA}")
cur.execute(f"USE SCHEMA {SNOWFLAKE_SCHEMA}")
print(f"[SNOWFLAKE] Using {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}")

# ── Step 4: Helper — upload a pandas dataframe to Snowflake ───────────────────
def upload_df(df, table_name, create_sql):
    print(f"\n[UPLOAD] Creating table: {table_name}")
    cur.execute(f"DROP TABLE IF EXISTS {table_name}")
    cur.execute(create_sql)
  
    cols = ", ".join(df.columns)
    placeholders = ", ".join(["%s"] * len(df.columns))
    rows = [tuple(row) for row in df.itertuples(index=False, name=None)]
    cur.executemany(
        f"INSERT INTO {table_name} ({cols}) VALUES ({placeholders})", rows
    )
    print(f"[UPLOAD] {len(rows):,} rows inserted into {table_name}")

upload_df(df_monthly, "AGG_MONTHLY_WEATHER", """
    CREATE TABLE AGG_MONTHLY_WEATHER (
        month              INT,
        avg_temp_c         FLOAT,
        avg_humidity       FLOAT,
        avg_wind_kmh       FLOAT,
        avg_visibility_km  FLOAT
    )
""")

upload_df(df_yearly, "AGG_YEARLY_TEMP", """
    CREATE TABLE AGG_YEARLY_TEMP (
        year          INT,
        avg_temp_c    FLOAT,
        max_temp_c    FLOAT,
        min_temp_c    FLOAT,
        avg_humidity  FLOAT
    )
""")

upload_df(df_wind, "AGG_WIND_BY_CONDITION", """
    CREATE TABLE AGG_WIND_BY_CONDITION (
        summary            VARCHAR(100),
        hours_occurred     INT,
        avg_wind_kmh       FLOAT,
        max_wind_kmh       FLOAT,
        avg_visibility_km  FLOAT
    )
""")

upload_df(df_precip, "AGG_RAIN_VS_SNOW", """
    CREATE TABLE AGG_RAIN_VS_SNOW (
        precip_type         VARCHAR(10),
        total_hours         INT,
        avg_temp_c          FLOAT,
        avg_apparent_temp_c FLOAT,
        avg_heat_index_diff FLOAT,
        avg_humidity        FLOAT,
        avg_wind_kmh        FLOAT,
        avg_visibility_km   FLOAT,
        avg_pressure_mb     FLOAT
    )
""")

upload_df(df_rank, "WINDOW_MONTHLY_RANK", """
    CREATE TABLE WINDOW_MONTHLY_RANK (
        year          INT,
        month         INT,
        avg_temp_c    FLOAT,
        avg_wind_kmh  FLOAT,
        avg_humidity  FLOAT,
        temp_rank     INT
    )
""")

upload_df(df_cumul, "WINDOW_CUMULATIVE_PRECIP", """
    CREATE TABLE WINDOW_CUMULATIVE_PRECIP (
        year              INT,
        month             INT,
        precip_type       VARCHAR(10),
        hours_this_month  INT,
        cumulative_hours  INT
    )
""")

df_mom_clean = df_mom.dropna(subset=["temp_change_c"])
upload_df(df_mom_clean, "WINDOW_MOM_TEMP_CHANGE", """
    CREATE TABLE WINDOW_MOM_TEMP_CHANGE (
        year             INT,
        month            INT,
        avg_temp_c       FLOAT,
        avg_wind_kmh     FLOAT,
        avg_humidity     FLOAT,
        prev_month_temp  FLOAT,
        temp_change_c    FLOAT,
        pct_change       FLOAT
    )
""")

print("\n" + "─" * 65)
print("VALIDATION QUERY 1 — Which year had the most extreme temperature swings?")
print("─" * 65)

cur.execute("""
    SELECT
        year,
        ROUND(MAX(avg_temp_c) - MIN(avg_temp_c), 2) AS temp_swing_c,
        ROUND(MAX(avg_temp_c), 2)                   AS hottest_month_avg,
        ROUND(MIN(avg_temp_c), 2)                   AS coldest_month_avg
    FROM WINDOW_MONTHLY_RANK
    GROUP BY year
    ORDER BY temp_swing_c DESC
    LIMIT 10
""")
rows = cur.fetchall()
print(f"{'Year':<8} {'Temp Swing (C)':<18} {'Hottest Month Avg':<20} {'Coldest Month Avg'}")
print("-" * 65)
for r in rows:
    print(f"{r[0]:<8} {r[1]:<18} {r[2]:<20} {r[3]}")

print("\n" + "─" * 65)
print("VALIDATION QUERY 2 — Months where temp dropped most sharply (autumn onset)")
print("─" * 65)

cur.execute("""
    SELECT
        year,
        month,
        avg_temp_c,
        prev_month_temp,
        temp_change_c
    FROM WINDOW_MOM_TEMP_CHANGE
    WHERE temp_change_c < 0
    ORDER BY temp_change_c ASC
    LIMIT 10
""")
rows = cur.fetchall()
print(f"{'Year':<8} {'Month':<8} {'Avg Temp':<12} {'Prev Month':<14} {'Drop (C)'}")
print("-" * 55)
for r in rows:
    print(f"{r[0]:<8} {r[1]:<8} {r[2]:<12} {r[3]:<14} {r[4]}")

cur.close()
conn.close()
