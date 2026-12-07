-- Calendar dimension
-- Recursive date series for order reporting


-- Select the project role, warehouse, and database.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA CONSUMPTION_SCH;


-- Inspect the earliest and latest order dates in Clean.

SELECT
    MIN(ORDER_DATE) AS EARLIEST_ORDER,
    MAX(ORDER_DATE) AS LATEST_ORDER
FROM CLEAN_SCH.ORDERS;


-- Create or replace the reporting calendar. Run this as a deliberate rebuild.

CREATE OR REPLACE TABLE CONSUMPTION_SCH.DATE_DIM (
    DATE_DIM_HK NUMBER PRIMARY KEY,
    CALENDAR_DATE DATE UNIQUE,
    YEAR NUMBER,
    QUARTER NUMBER,
    MONTH NUMBER,
    WEEK NUMBER,
    DAY_OF_YEAR NUMBER,
    DAY_OF_WEEK NUMBER,
    DAY_OF_THE_MONTH NUMBER,
    DAY_NAME STRING
);


-- Generate one row per day from the current date back to the earliest order date.

INSERT INTO CONSUMPTION_SCH.DATE_DIM

WITH RECURSIVE my_date_dim_cte AS (

    -- Anchor the series on the current date.

    SELECT
        CURRENT_DATE() AS today,
        YEAR(today) AS year,
        QUARTER(today) AS quarter,
        MONTH(today) AS month,
        WEEK(today) AS week,
        DAYOFYEAR(today) AS day_of_year,
        DAYOFWEEK(today) AS day_of_week,
        DAY(today) AS day_of_the_month,
        DAYNAME(today) AS day_name

    UNION ALL

    -- Derive attributes for the preceding calendar day.

    SELECT
        DATEADD('day', -1, today) AS today_r,
        YEAR(today_r) AS year,
        QUARTER(today_r) AS quarter,
        MONTH(today_r) AS month,
        WEEK(today_r) AS week,
        DAYOFYEAR(today_r) AS day_of_year,
        DAYOFWEEK(today_r) AS day_of_week,
        DAY(today_r) AS day_of_the_month,
        DAYNAME(today_r) AS day_name

    FROM my_date_dim_cte

    -- Continue while the current row is later than the minimum order date.

    WHERE today_r >= (
        SELECT DATE(MIN(ORDER_DATE))
        FROM CLEAN_SCH.ORDERS
    )
)

-- Hash each calendar date and insert its reporting attributes.

SELECT
    HASH(SHA1_HEX(today::VARCHAR)) AS DATE_DIM_HK,
    today,
    YEAR,
    QUARTER,
    MONTH,
    WEEK,
    DAY_OF_YEAR,
    DAY_OF_WEEK,
    DAY_OF_THE_MONTH,
    DAY_NAME

FROM my_date_dim_cte;


-- Calendar validation


-- Sample the generated calendar rows.

SELECT *
FROM CONSUMPTION_SCH.DATE_DIM
ORDER BY CALENDAR_DATE
LIMIT 10;


-- Check the stored date bounds.

SELECT
    MIN(CALENDAR_DATE) AS START_DATE,
    MAX(CALENDAR_DATE) AS END_DATE,
    COUNT(*) AS TOTAL_DATES
FROM CONSUMPTION_SCH.DATE_DIM;


-- Find orders whose date is absent from the calendar.

SELECT
    O.ORDER_ID,
    O.ORDER_DATE
FROM CLEAN_SCH.ORDERS O
LEFT JOIN CONSUMPTION_SCH.DATE_DIM D
    ON DATE(O.ORDER_DATE) = D.CALENDAR_DATE
WHERE D.CALENDAR_DATE IS NULL;


-- Find calendar dates that occur more than once.

SELECT
    CALENDAR_DATE,
    COUNT(*) AS RECORD_COUNT
FROM CONSUMPTION_SCH.DATE_DIM
GROUP BY CALENDAR_DATE
HAVING COUNT(*) > 1;
