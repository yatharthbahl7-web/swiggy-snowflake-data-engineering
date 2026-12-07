-- Restaurant location
-- Raw ingestion, geographic enrichment, and dimension history


-- Select the project role, warehouse, and database.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;


-- List staged CSVs for the initial location load.

LIST @STAGE_SCH.CSV_STG/initial/location/;


-- Store source fields as text alongside file and ingestion metadata.

CREATE TABLE IF NOT EXISTS STAGE_SCH.LOCATION (
    locationid TEXT,
    city TEXT,
    state TEXT,
    zipcode TEXT,
    activeflag TEXT,
    createddate TEXT,
    modifieddate TEXT,

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);


-- Create the append-only stream before loading the initial batch so it captures those rows.

CREATE STREAM IF NOT EXISTS STAGE_SCH.LOCATION_STM
    ON TABLE STAGE_SCH.LOCATION
    APPEND_ONLY = TRUE;


-- Copy initial location rows and their file metadata from the internal stage.

COPY INTO STAGE_SCH.LOCATION (
    locationid,
    city,
    state,
    zipcode,
    activeflag,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        $7,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/location/
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect the raw table and the pending stream rows.

SELECT COUNT(*) AS TOTAL_RECORDS
FROM STAGE_SCH.LOCATION;

SELECT *
FROM STAGE_SCH.LOCATION
LIMIT 10;

SELECT *
FROM STAGE_SCH.LOCATION_STM
LIMIT 10;

-- Clean transformations and dimensional modeling


-- Define a typed location record with a surrogate key and derived geographic attributes.

CREATE TABLE IF NOT EXISTS CLEAN_SCH.RESTAURANT_LOCATION (
    restaurant_location_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    location_id NUMBER NOT NULL UNIQUE,
    city STRING(100) NOT NULL,
    state STRING(100) NOT NULL,
    state_code STRING(2) NOT NULL,
    is_union_territory BOOLEAN NOT NULL DEFAULT FALSE,
    capital_city_flag BOOLEAN NOT NULL DEFAULT FALSE,
    city_tier TEXT(6),
    zip_code STRING(10) NOT NULL,
    active_flag STRING(10) NOT NULL,
    created_ts TIMESTAMP_TZ NOT NULL,
    modified_ts TIMESTAMP_TZ,

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- Track Clean inserts, updates, and deletes for downstream processing.

CREATE STREAM IF NOT EXISTS CLEAN_SCH.RESTAURANT_LOCATION_STM
    ON TABLE CLEAN_SCH.RESTAURANT_LOCATION;


-- Merge the raw stream by location ID and keep the latest Clean attributes.

MERGE INTO CLEAN_SCH.RESTAURANT_LOCATION AS T
USING (
    SELECT
        locationid::NUMBER AS location_id,
        city::STRING AS city,

        -- Normalize Delhi to the project’s reporting label.

        IFF(L.state = 'Delhi', 'New Delhi', L.state)
            AS state,

        -- Map source state names to reporting codes.

        DECODE(
            L.state,
            'Delhi', 'DL',
            'Maharashtra', 'MH',
            'Uttar Pradesh', 'UP',
            'Gujarat', 'GJ',
            'Rajasthan', 'RJ',
            'Kerala', 'KL',
            'Punjab', 'PB',
            'Karnataka', 'KA',
            'Madhya Pradesh', 'MP',
            'Odisha', 'OR',
            'Chandigarh', 'CH',
            'West Bengal', 'WB',
            'Sikkim', 'SK',
            'Andhra Pradesh', 'AP',
            'Assam', 'AS',
            'Jammu and Kashmir', 'JK',
            'Puducherry', 'PY',
            'Uttarakhand', 'UK',
            'Himachal Pradesh', 'HP',
            'Tamil Nadu', 'TN',
            'Goa', 'GA',
            'Telangana', 'TG',
            'Chhattisgarh', 'CG',
            'Jharkhand', 'JH',
            'Bihar', 'BR',
            NULL
        ) AS state_code,

        -- Flag union territories using the project’s state mapping.

        L.state IN (
            'Delhi',
            'Chandigarh',
            'Puducherry',
            'Jammu and Kashmir'
        ) AS is_union_territory,

        -- Flag capital cities using the configured city and state pairs.

        (
            (L.state = 'Delhi' AND L.city = 'New Delhi')
            OR
            (L.state = 'Maharashtra' AND L.city = 'Mumbai')
        ) AS capital_city_flag,

        -- Assign reporting tiers from the configured city lists.

        CASE
            WHEN L.city IN (
                'Mumbai', 'Delhi', 'Bengaluru',
                'Hyderabad', 'Chennai', 'Kolkata',
                'Pune', 'Ahmedabad'
            ) THEN 'Tier-1'

            WHEN L.city IN (
                'Jaipur', 'Lucknow', 'Kanpur',
                'Nagpur', 'Indore', 'Bhopal',
                'Patna', 'Vadodara', 'Coimbatore',
                'Ludhiana', 'Agra', 'Nashik',
                'Ranchi', 'Meerut', 'Raipur',
                'Guwahati', 'Chandigarh'
            ) THEN 'Tier-2'

            ELSE 'Tier-3'
        END AS city_tier,

        -- Cast source fields to their Clean types.

        zipcode::STRING AS zip_code,
        activeflag::STRING AS active_flag,

        TO_TIMESTAMP_TZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS created_ts,

        TO_TIMESTAMP_TZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS modified_ts,

        -- Carry file lineage into Clean.

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        CURRENT_TIMESTAMP() AS _copy_data_ts

    FROM STAGE_SCH.LOCATION_STM AS L

) AS S

ON T.location_id = S.location_id


-- Update matched locations when tracked attributes differ.

WHEN MATCHED AND (
    T.city IS DISTINCT FROM S.city
    OR T.state IS DISTINCT FROM S.state
    OR T.state_code IS DISTINCT FROM S.state_code
    OR T.is_union_territory IS DISTINCT FROM S.is_union_territory
    OR T.capital_city_flag IS DISTINCT FROM S.capital_city_flag
    OR T.city_tier IS DISTINCT FROM S.city_tier
    OR T.zip_code IS DISTINCT FROM S.zip_code
    OR T.active_flag IS DISTINCT FROM S.active_flag
    OR T.modified_ts IS DISTINCT FROM S.modified_ts
)

THEN UPDATE SET
    T.city = S.city,
    T.state = S.state,
    T.state_code = S.state_code,
    T.is_union_territory = S.is_union_territory,
    T.capital_city_flag = S.capital_city_flag,
    T.city_tier = S.city_tier,
    T.zip_code = S.zip_code,
    T.active_flag = S.active_flag,
    T.modified_ts = S.modified_ts,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts


-- Insert new location IDs into Clean.

WHEN NOT MATCHED THEN INSERT (
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    created_ts,
    modified_ts,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
VALUES (
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    S.created_ts,
    S.modified_ts,
    S._stg_file_name,
    S._stg_file_load_ts,
    S._stg_file_md5,
    S._copy_data_ts
);


-- Define the reporting dimension with effective dates and a current-version flag.

CREATE TABLE IF NOT EXISTS
CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM (
    restaurant_location_hk NUMBER PRIMARY KEY,
    location_id NUMBER(38,0) NOT NULL,
    city VARCHAR(100) NOT NULL,
    state VARCHAR(100) NOT NULL,
    state_code VARCHAR(2) NOT NULL,
    is_union_territory BOOLEAN NOT NULL DEFAULT FALSE,
    capital_city_flag BOOLEAN NOT NULL DEFAULT FALSE,
    city_tier VARCHAR(6),
    zip_code VARCHAR(10) NOT NULL,
    active_flag VARCHAR(10) NOT NULL,

    eff_start_dt TIMESTAMP_TZ(9) NOT NULL,
    eff_end_dt TIMESTAMP_TZ(9),
    current_flag BOOLEAN NOT NULL DEFAULT TRUE
);


-- Seed the dimension with hash keys and mark the initial versions as current. Run this insert once.

MERGE INTO CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM AS T

USING CLEAN_SCH.RESTAURANT_LOCATION_STM AS S

ON T.location_id = S.location_id
AND T.active_flag = S.active_flag

WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE

THEN INSERT (
    restaurant_location_hk,
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    eff_start_dt,
    eff_end_dt,
    current_flag
)
VALUES (
    HASH(
        SHA1_HEX(
            CONCAT(
                S.city,
                S.state,
                S.state_code,
                S.zip_code
            )
        )
    ),
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);


-- Compare Stage, Clean, and dimension row counts.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.LOCATION

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.RESTAURANT_LOCATION

UNION ALL

SELECT 'CONSUMPTION', COUNT(*)
FROM CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM;


-- Sample typed and enriched Clean records.

SELECT *
FROM CLEAN_SCH.RESTAURANT_LOCATION
LIMIT 10;


-- Sample the location attributes available to reports.

SELECT *
FROM CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM
LIMIT 10;


-- Check the backlog in the raw and Clean streams.

SELECT
    SYSTEM$STREAM_HAS_DATA(
        'SWIGGY_DB.STAGE_SCH.LOCATION_STM'
    ) AS RAW_STREAM_HAS_DATA,

    SYSTEM$STREAM_HAS_DATA(
        'SWIGGY_DB.CLEAN_SCH.RESTAURANT_LOCATION_STM'
    ) AS CLEAN_STREAM_HAS_DATA;


-- Find location IDs with more than one current dimension version.

SELECT location_id, COUNT(*) AS RECORD_COUNT
FROM CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM
WHERE current_flag = TRUE
GROUP BY location_id
HAVING COUNT(*) > 1;

-- Incremental location ingestion


-- List available location delta files.

LIST @STAGE_SCH.CSV_STG/delta/location/;


-- Preview staged fields before copying the delta.

SELECT $1, $2, $3, $4, $5, $6, $7
FROM @STAGE_SCH.CSV_STG/delta/location/delta-day02-2rows-update.csv
(FILE_FORMAT => 'STAGE_SCH.CSV_FILE_FORMAT');


-- Append the selected CSV batch to the raw location table.

COPY INTO STAGE_SCH.LOCATION (
    locationid,
    city,
    state,
    zipcode,
    activeflag,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        $7,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/location/delta-day02-2rows-update.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect the raw changes available to the Clean merge.

SELECT *
FROM STAGE_SCH.LOCATION_STM;

-- Check whether the raw stream still holds unprocessed rows.

SELECT *
FROM STAGE_SCH.LOCATION_STM;


-- Review Clean changes available for dimension processing.

SELECT
    location_id,
    city,
    zip_code,
    active_flag,
    METADATA$ACTION,
    METADATA$ISUPDATE
FROM CLEAN_SCH.RESTAURANT_LOCATION_STM
ORDER BY location_id, METADATA$ACTION;
