-- Restaurant dimension
-- Raw ingestion, latest Clean records, and Type 2 history


-- Select the project role, warehouse, and database.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;


-- Stage ingestion

-- List the staged inputs for the initial restaurant batch.

LIST @STAGE_SCH.CSV_STG/initial/restraunt/;


-- Store source fields and file metadata. Tag restaurant phone numbers as sensitive.

CREATE TABLE IF NOT EXISTS STAGE_SCH.RESTAURANT (
    restaurantid TEXT,
    name TEXT,
    cuisinetype TEXT,
    pricing_for_2 TEXT,
    restaurant_phone TEXT
        WITH TAG (COMMON.PII_POLICY_TAG = 'SENSITIVE'),
    operatinghours TEXT,
    locationid TEXT,
    activeflag TEXT,
    openstatus TEXT,
    locality TEXT,
    restaurant_address TEXT,
    latitude TEXT,
    longitude TEXT,
    createddate TEXT,
    modifieddate TEXT,

    -- File provenance and ingestion timestamp.

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);


-- Track newly copied rows for the Clean merge.

CREATE STREAM IF NOT EXISTS STAGE_SCH.RESTAURANT_STM
    ON TABLE STAGE_SCH.RESTAURANT
    APPEND_ONLY = TRUE;


-- Copy the initial restaurant CSV and record its file metadata.

COPY INTO STAGE_SCH.RESTAURANT (
    restaurantid,
    name,
    cuisinetype,
    pricing_for_2,
    restaurant_phone,
    operatinghours,
    locationid,
    activeflag,
    openstatus,
    locality,
    restaurant_address,
    latitude,
    longitude,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT,
        $2::TEXT,
        $3::TEXT,
        $4::TEXT,
        $5::TEXT,
        $6::TEXT,
        $7::TEXT,
        $8::TEXT,
        $9::TEXT,
        $10::TEXT,
        $11::TEXT,
        $12::TEXT,
        $13::TEXT,
        $14::TEXT,
        $15::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/restraunt/restaurant-delhi+NCR.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Sample rows from the raw restaurant table.

SELECT *
FROM STAGE_SCH.RESTAURANT
LIMIT 10;


-- Inspect raw changes available to the Clean merge.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.RESTAURANT_STM;


-- Clean transformation


-- Define typed fields for prices, coordinates, and timestamps, with a surrogate key.

CREATE TABLE IF NOT EXISTS CLEAN_SCH.RESTAURANT (
    restaurant_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    restaurant_id NUMBER UNIQUE,
    name STRING(100) NOT NULL,
    cuisine_type STRING,
    pricing_for_two NUMBER(10,2),
    restaurant_phone STRING(15)
        WITH TAG (COMMON.PII_POLICY_TAG = 'SENSITIVE'),
    operating_hours STRING(100),
    location_id_fk NUMBER,
    active_flag STRING(10),
    open_status STRING(10),
    locality STRING(100),
    restaurant_address STRING,
    latitude NUMBER(9,6),
    longitude NUMBER(9,6),
    created_dt TIMESTAMP_TZ,
    modified_dt TIMESTAMP_TZ,

    -- Keep file provenance with the typed record.

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- Track Clean row changes for the dimension merge.

CREATE STREAM IF NOT EXISTS CLEAN_SCH.RESTAURANT_STM
    ON TABLE CLEAN_SCH.RESTAURANT;


-- Reusable Clean merge
-- Run after each initial or delta COPY


-- Cast raw fields and merge by restaurant ID to maintain the latest attributes.

MERGE INTO CLEAN_SCH.RESTAURANT AS target

USING (
    SELECT
        TRY_CAST(restaurantid AS NUMBER)
            AS restaurant_id,

        TRY_CAST(name AS STRING)
            AS name,

        TRY_CAST(cuisinetype AS STRING)
            AS cuisine_type,

        TRY_CAST(pricing_for_2 AS NUMBER(10,2))
            AS pricing_for_two,

        TRY_CAST(restaurant_phone AS STRING)
            AS restaurant_phone,

        TRY_CAST(operatinghours AS STRING)
            AS operating_hours,

        TRY_CAST(locationid AS NUMBER)
            AS location_id_fk,

        TRY_CAST(activeflag AS STRING)
            AS active_flag,

        TRY_CAST(openstatus AS STRING)
            AS open_status,

        TRY_CAST(locality AS STRING)
            AS locality,

        TRY_CAST(restaurant_address AS STRING)
            AS restaurant_address,

        TRY_CAST(latitude AS NUMBER(9,6))
            AS latitude,

        TRY_CAST(longitude AS NUMBER(9,6))
            AS longitude,

        TRY_TO_TIMESTAMP_NTZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS created_dt,

        TRY_TO_TIMESTAMP_NTZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS modified_dt,

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5

    FROM STAGE_SCH.RESTAURANT_STM

) AS source

ON target.restaurant_id = source.restaurant_id


-- Replace the attributes and lineage of a matched restaurant.

WHEN MATCHED THEN UPDATE SET

    target.name = source.name,
    target.cuisine_type = source.cuisine_type,
    target.pricing_for_two = source.pricing_for_two,
    target.restaurant_phone = source.restaurant_phone,
    target.operating_hours = source.operating_hours,
    target.location_id_fk = source.location_id_fk,
    target.active_flag = source.active_flag,
    target.open_status = source.open_status,
    target.locality = source.locality,
    target.restaurant_address = source.restaurant_address,
    target.latitude = source.latitude,
    target.longitude = source.longitude,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5


-- Insert a Clean row for a new restaurant ID.

WHEN NOT MATCHED THEN INSERT (
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5
)
VALUES (
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    source.created_dt,
    source.modified_dt,
    source._stg_file_name,
    source._stg_file_load_ts,
    source._stg_file_md5
);


-- Sample typed restaurant records.

SELECT *
FROM CLEAN_SCH.RESTAURANT
LIMIT 10;


-- Inspect change images available to the dimension merge.

SELECT COUNT(*) AS PENDING_CLEAN_RECORDS
FROM CLEAN_SCH.RESTAURANT_STM;


-- Consumption dimension


-- Store restaurant versions using an attribute hash and an effective period.

CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.RESTAURANT_DIM (
    restaurant_hk NUMBER PRIMARY KEY,
    restaurant_id NUMBER,
    name STRING(100),
    cuisine_type STRING,
    pricing_for_two NUMBER(10,2),
    restaurant_phone STRING(15)
        WITH TAG (COMMON.PII_POLICY_TAG = 'SENSITIVE'),
    operating_hours STRING(100),
    location_id_fk NUMBER,
    active_flag STRING(10),
    open_status STRING(10),
    locality STRING(100),
    restaurant_address STRING,
    latitude NUMBER(9,6),
    longitude NUMBER(9,6),

    -- Effective period and current-version flag.

    eff_start_date TIMESTAMP_TZ,
    eff_end_date TIMESTAMP_TZ,
    is_current BOOLEAN
);


-- Reusable SCD Type 2 merge


-- Compare the incoming version’s restaurant ID and tracked attributes against dimension rows.

MERGE INTO CONSUMPTION_SCH.RESTAURANT_DIM AS target

USING CLEAN_SCH.RESTAURANT_STM AS source

ON target.restaurant_id = source.restaurant_id
AND target.name = source.name
AND target.cuisine_type = source.cuisine_type
AND target.pricing_for_two = source.pricing_for_two
AND target.restaurant_phone = source.restaurant_phone
AND target.operating_hours = source.operating_hours
AND target.location_id_fk = source.location_id_fk
AND target.active_flag = source.active_flag
AND target.open_status = source.open_status
AND target.locality = source.locality
AND target.restaurant_address = source.restaurant_address
AND target.latitude = source.latitude
AND target.longitude = source.longitude


-- Close the version matched by the update’s before image.

WHEN MATCHED
AND source.METADATA$ACTION = 'DELETE'
AND source.METADATA$ISUPDATE = TRUE

THEN UPDATE SET
    target.eff_end_date = CURRENT_TIMESTAMP(),
    target.is_current = FALSE


-- Insert a new current version from an unmatched update after image.

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = TRUE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(
        SHA1_HEX(
            CONCAT(
                source.restaurant_id,
                source.name,
                source.cuisine_type,
                source.pricing_for_two,
                source.restaurant_phone,
                source.operating_hours,
                source.location_id_fk,
                source.active_flag,
                source.open_status,
                source.locality,
                source.restaurant_address,
                source.latitude,
                source.longitude
            )
        )
    ),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)


-- Insert the first current version for a new restaurant.

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(
        SHA1_HEX(
            CONCAT(
                source.restaurant_id,
                source.name,
                source.cuisine_type,
                source.pricing_for_two,
                source.restaurant_phone,
                source.operating_hours,
                source.location_id_fk,
                source.active_flag,
                source.open_status,
                source.locality,
                source.restaurant_address,
                source.latitude,
                source.longitude
            )
        )
    ),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);


-- Initial load checks


-- Compare row counts across Stage, Clean, and Consumption.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.RESTAURANT

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.RESTAURANT

UNION ALL

SELECT 'CONSUMPTION', COUNT(*)
FROM CONSUMPTION_SCH.RESTAURANT_DIM;


-- Sample the initial reporting dimension.

SELECT *
FROM CONSUMPTION_SCH.RESTAURANT_DIM
LIMIT 10;


-- Check for pending records in both restaurant streams.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.RESTAURANT_STM;

SELECT COUNT(*) AS PENDING_CLEAN_RECORDS
FROM CLEAN_SCH.RESTAURANT_STM;


-- Find restaurant IDs with multiple Clean rows.

SELECT restaurant_id, COUNT(*) AS RECORD_COUNT
FROM CLEAN_SCH.RESTAURANT
GROUP BY restaurant_id
HAVING COUNT(*) > 1;


-- Incremental restaurant ingestion
-- Start after the initial checks pass


-- List the available restaurant delta files.

LIST @STAGE_SCH.CSV_STG/delta/restaurant/;


-- Copy the selected restaurant delta. For a fresh build, process day one before day two.

COPY INTO STAGE_SCH.RESTAURANT (
    restaurantid,
    name,
    cuisinetype,
    pricing_for_2,
    restaurant_phone,
    operatinghours,
    locationid,
    activeflag,
    openstatus,
    locality,
    restaurant_address,
    latitude,
    longitude,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT,
        $2::TEXT,
        $3::TEXT,
        $4::TEXT,
        $5::TEXT,
        $6::TEXT,
        $7::TEXT,
        $8::TEXT,
        $9::TEXT,
        $10::TEXT,
        $11::TEXT,
        $12::TEXT,
        $13::TEXT,
        $14::TEXT,
        $15::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/restaurant/day-02-upsert-restaurant-delhi+NCR.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect the queued raw batch before running the reusable Clean merge.

SELECT *
FROM STAGE_SCH.RESTAURANT_STM;


SELECT
    restaurant_id,
    name,
    pricing_for_two,
    active_flag,
    open_status,
    METADATA$ACTION,
    METADATA$ISUPDATE
FROM CLEAN_SCH.RESTAURANT_STM
ORDER BY restaurant_id, METADATA$ACTION;


-- Incremental load checks


-- Review version history and effective dates for changed restaurants.

SELECT
    restaurant_id,
    name,
    pricing_for_two,
    active_flag,
    open_status,
    eff_start_date,
    eff_end_date,
    is_current
FROM CONSUMPTION_SCH.RESTAURANT_DIM
WHERE restaurant_id IN (
    SELECT restaurant_id
    FROM CONSUMPTION_SCH.RESTAURANT_DIM
    GROUP BY restaurant_id
    HAVING COUNT(*) > 1
)
ORDER BY restaurant_id, eff_start_date;


-- Find Clean restaurants with zero or multiple current dimension rows.

SELECT
    C.restaurant_id,
    COUNT(D.restaurant_id) AS CURRENT_VERSIONS
FROM CLEAN_SCH.RESTAURANT C
LEFT JOIN CONSUMPTION_SCH.RESTAURANT_DIM D
    ON C.restaurant_id = D.restaurant_id
    AND D.is_current = TRUE
GROUP BY C.restaurant_id
HAVING COUNT(D.restaurant_id) <> 1;


-- Compare counts after the incremental batch.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.RESTAURANT

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.RESTAURANT

UNION ALL

SELECT 'CONSUMPTION', COUNT(*)
FROM CONSUMPTION_SCH.RESTAURANT_DIM;


-- Check both restaurant streams for pending changes.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.RESTAURANT_STM;

SELECT COUNT(*) AS PENDING_CLEAN_RECORDS
FROM CLEAN_SCH.RESTAURANT_STM;
