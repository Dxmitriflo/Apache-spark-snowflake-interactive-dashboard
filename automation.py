-- ============================================================
--  SNOWFLAKE AUTOMATION — SCHEDULED TASKS
--  Paste into a Snowflake Worksheet and run all at once
--  Tasks run automatically on a schedule, using credits
-- ============================================================

USE DATABASE WEATHER_DB;
USE SCHEMA WEATHER_SCHEMA;

-- ============================================================
-- STEP 1: CREATE TABLES TO STORE AUTOMATED RESULTS
-- ============================================================

-- Stores daily snapshot of weather stats
CREATE TABLE IF NOT EXISTS AUTO_DAILY_STATS (
    RUN_TIMESTAMP     TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    HOTTEST_YEAR      INT,
    COLDEST_YEAR      INT,
    BEST_MONTH        VARCHAR(20),
    WORST_MONTH       VARCHAR(20),
    TOTAL_RAIN_HOURS  INT,
    TOTAL_SNOW_HOURS  INT,
    AVG_TEMP_ALL_TIME FLOAT
);

-- Stores anomaly alerts (months that are unusually hot/cold)
CREATE TABLE IF NOT EXISTS AUTO_ANOMALY_LOG (
    DETECTED_AT   TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    YEAR          INT,
    MONTH         INT,
    MONTH_NAME    VARCHAR(20),
    AVG_TEMP_C    FLOAT,
    OVERALL_AVG   FLOAT,
    DEVIATION_C   FLOAT,
    ANOMALY_TYPE  VARCHAR(20)
);

-- Stores weekly wind report
CREATE TABLE IF NOT EXISTS AUTO_WIND_REPORT (
    RUN_TIMESTAMP     TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    TOP_CONDITION     VARCHAR(100),
    TOP_WIND_KMH      FLOAT,
    CALM_CONDITION    VARCHAR(100),
    CALM_WIND_KMH     FLOAT,
    AVG_WIND_ALL      FLOAT
);

SELECT 'Tables created' AS STATUS;

-- ============================================================
-- STEP 2: CREATE STORED PROCEDURES (the logic each task runs)
-- ============================================================

-- Procedure 1: Refresh daily stats snapshot
CREATE OR REPLACE PROCEDURE SP_REFRESH_DAILY_STATS()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    INSERT INTO AUTO_DAILY_STATS (
        HOTTEST_YEAR, COLDEST_YEAR,
        BEST_MONTH, WORST_MONTH,
        TOTAL_RAIN_HOURS, TOTAL_SNOW_HOURS,
        AVG_TEMP_ALL_TIME
    )
    SELECT
        (SELECT YEAR FROM AGG_YEARLY_TEMP ORDER BY AVG_TEMP_C DESC LIMIT 1),
        (SELECT YEAR FROM AGG_YEARLY_TEMP ORDER BY AVG_TEMP_C ASC  LIMIT 1),
        (SELECT MONTH_NAME FROM V_MONTHLY_COMFORT ORDER BY COMFORT_RANK ASC  LIMIT 1),
        (SELECT MONTH_NAME FROM V_MONTHLY_COMFORT ORDER BY COMFORT_RANK DESC LIMIT 1),
        (SELECT TOTAL_HOURS FROM AGG_RAIN_VS_SNOW WHERE PRECIP_TYPE = 'rain'),
        (SELECT TOTAL_HOURS FROM AGG_RAIN_VS_SNOW WHERE PRECIP_TYPE = 'snow'),
        (SELECT ROUND(AVG(AVG_TEMP_C), 2) FROM AGG_YEARLY_TEMP);

    RETURN 'Daily stats refreshed at ' || CURRENT_TIMESTAMP()::VARCHAR;
END;
$$;

-- Procedure 2: Detect temperature anomalies
CREATE OR REPLACE PROCEDURE SP_DETECT_ANOMALIES()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    overall_avg FLOAT;
    rows_inserted INT DEFAULT 0;
BEGIN
    -- Get the overall average temperature across all months/years
    SELECT AVG(AVG_TEMP_C) INTO :overall_avg FROM WINDOW_MONTHLY_RANK;

    -- Insert anomalies: months deviating more than 5°C from overall average
    INSERT INTO AUTO_ANOMALY_LOG (
        YEAR, MONTH, MONTH_NAME, AVG_TEMP_C,
        OVERALL_AVG, DEVIATION_C, ANOMALY_TYPE
    )
    SELECT
        YEAR,
        MONTH,
        CASE MONTH
            WHEN 1  THEN 'January'   WHEN 2  THEN 'February'
            WHEN 3  THEN 'March'     WHEN 4  THEN 'April'
            WHEN 5  THEN 'May'       WHEN 6  THEN 'June'
            WHEN 7  THEN 'July'      WHEN 8  THEN 'August'
            WHEN 9  THEN 'September' WHEN 10 THEN 'October'
            WHEN 11 THEN 'November'  WHEN 12 THEN 'December'
        END,
        AVG_TEMP_C,
        ROUND(:overall_avg, 2),
        ROUND(AVG_TEMP_C - :overall_avg, 2),
        CASE
            WHEN AVG_TEMP_C - :overall_avg > 5  THEN 'HOT ANOMALY'
            WHEN AVG_TEMP_C - :overall_avg < -5 THEN 'COLD ANOMALY'
        END
    FROM WINDOW_MONTHLY_RANK
    WHERE ABS(AVG_TEMP_C - :overall_avg) > 5
      AND (YEAR, MONTH) NOT IN (
          SELECT YEAR, MONTH FROM AUTO_ANOMALY_LOG
      );

    RETURN 'Anomaly detection complete at ' || CURRENT_TIMESTAMP()::VARCHAR;
END;
$$;

-- Procedure 3: Refresh wind report
CREATE OR REPLACE PROCEDURE SP_REFRESH_WIND_REPORT()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    INSERT INTO AUTO_WIND_REPORT (
        TOP_CONDITION, TOP_WIND_KMH,
        CALM_CONDITION, CALM_WIND_KMH,
        AVG_WIND_ALL
    )
    SELECT
        (SELECT WEATHER_CONDITION FROM V_WIND_LEADERBOARD WHERE WIND_RANK = 1),
        (SELECT AVG_WIND_KMH      FROM V_WIND_LEADERBOARD WHERE WIND_RANK = 1),
        (SELECT WEATHER_CONDITION FROM V_WIND_LEADERBOARD ORDER BY AVG_WIND_KMH ASC LIMIT 1),
        (SELECT AVG_WIND_KMH      FROM V_WIND_LEADERBOARD ORDER BY AVG_WIND_KMH ASC LIMIT 1),
        (SELECT ROUND(AVG(AVG_WIND_KMH), 2) FROM AGG_WIND_BY_CONDITION);

    RETURN 'Wind report refreshed at ' || CURRENT_TIMESTAMP()::VARCHAR;
END;
$$;

SELECT 'Stored procedures created' AS STATUS;

-- ============================================================
-- STEP 3: CREATE SCHEDULED TASKS
-- ============================================================

-- Task 1: Refresh daily stats every hour
CREATE OR REPLACE TASK TASK_DAILY_STATS
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = 'USING CRON 0 * * * * UTC'   -- every hour
AS
    CALL SP_REFRESH_DAILY_STATS();

-- Task 2: Detect anomalies every 2 hours
CREATE OR REPLACE TASK TASK_ANOMALY_DETECTION
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = 'USING CRON 0 */2 * * * UTC'  -- every 2 hours
AS
    CALL SP_DETECT_ANOMALIES();

-- Task 3: Refresh wind report every 3 hours
CREATE OR REPLACE TASK TASK_WIND_REPORT
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = 'USING CRON 0 */3 * * * UTC'  -- every 3 hours
AS
    CALL SP_REFRESH_WIND_REPORT();

SELECT 'Tasks created (not yet running)' AS STATUS;

-- ============================================================
-- STEP 4: START THE TASKS (this activates them)
-- ============================================================
ALTER TASK TASK_DAILY_STATS       RESUME;
ALTER TASK TASK_ANOMALY_DETECTION RESUME;
ALTER TASK TASK_WIND_REPORT       RESUME;

SELECT 'All tasks are now RUNNING' AS STATUS;

-- ============================================================
-- STEP 5: RUN PROCEDURES MANUALLY ONCE TO POPULATE TABLES NOW
-- ============================================================
CALL SP_REFRESH_DAILY_STATS();
CALL SP_DETECT_ANOMALIES();
CALL SP_REFRESH_WIND_REPORT();

-- ============================================================
-- STEP 6: CHECK RESULTS IMMEDIATELY
-- ============================================================

-- Daily stats results
SELECT '--- DAILY STATS ---' AS INFO;
SELECT * FROM AUTO_DAILY_STATS ORDER BY RUN_TIMESTAMP DESC LIMIT 5;

-- Anomaly log results
SELECT '--- ANOMALY LOG ---' AS INFO;
SELECT * FROM AUTO_ANOMALY_LOG ORDER BY ABS(DEVIATION_C) DESC LIMIT 20;

-- Wind report results
SELECT '--- WIND REPORT ---' AS INFO;
SELECT * FROM AUTO_WIND_REPORT ORDER BY RUN_TIMESTAMP DESC LIMIT 5;

-- ============================================================
-- STEP 7: MONITOR TASK HISTORY
-- ============================================================
SELECT
    NAME,
    STATE,
    SCHEDULED_TIME,
    COMPLETED_TIME,
    ERROR_MESSAGE
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('hour', -1, CURRENT_TIMESTAMP())
))
ORDER BY SCHEDULED_TIME DESC;

-- ============================================================
-- TO STOP TASKS (run when done with assignment)
-- ============================================================
-- ALTER TASK TASK_DAILY_STATS       SUSPEND;
-- ALTER TASK TASK_ANOMALY_DETECTION SUSPEND;
-- ALTER TASK TASK_WIND_REPORT       SUSPEND;