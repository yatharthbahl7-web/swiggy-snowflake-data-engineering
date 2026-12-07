-- Customer dimension
-- Raw ingestion, latest Clean records, and Type 2 history


-- Select the project role, warehouse, and database.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;


-- Stage ingestion


-- List the staged inputs for the initial customer batch.

LIST @STAGE_SCH.CSV_STG/initial/customer/;


-- Store original customer fields and apply classification tags to sensitive attributes.

CREATE TABLE IF NOT EXISTS STAGE_SCH.CUSTOMER (
    customerid TEXT,
    name TEXT,
    mobile TEXT
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    email TEXT
        WITH TAG (COMMON.PII_POLICY_TAG = 'EMAIL'),
    loginbyusing TEXT,
    gender TEXT
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    dob TEXT
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    anniversary TEXT,
    preferences TEXT,
    createddate TEXT,
    modifieddate TEXT,

    -- File provenance and ingestion timestamp.

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);


-- Track newly copied customer rows for the Clean merge.

CREATE STREAM IF NOT EXISTS STAGE_SCH.CUSTOMER_STM
    ON TABLE STAGE_SCH.CUSTOMER
    APPEND_ONLY = TRUE;


-- Copy initial customer rows with their file metadata.

COPY INTO STAGE_SCH.CUSTOMER (
    customerid,
    name,
    mobile,
    email,
    loginbyusing,
    gender,
    dob,
    anniversary,
    preferences,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/customer/customers-initial.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect initial raw rows and pending changes.

SELECT * FROM STAGE_SCH.CUSTOMER LIMIT 10;

SELECT COUNT(*) AS RAW_RECORDS
FROM STAGE_SCH.CUSTOMER;

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.CUSTOMER_STM;


-- Clean transformation


-- Define typed customer dates and timestamps, with a surrogate key.

CREATE TABLE IF NOT EXISTS CLEAN_SCH.CUSTOMER (
    customer_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    customer_id STRING NOT NULL,
    name STRING(100) NOT NULL,
    mobile STRING(15)
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    email STRING(100)
        WITH TAG (COMMON.PII_POLICY_TAG = 'EMAIL'),
    login_by_using STRING(50),
    gender STRING(10)
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    dob DATE
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    anniversary DATE,
    preferences STRING,
    created_dt TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    modified_dt TIMESTAMP_TZ,

    -- Keep file provenance with the typed record.

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- Track Clean changes for downstream customer versioning.

CREATE STREAM IF NOT EXISTS CLEAN_SCH.CUSTOMER_STM
    ON TABLE CLEAN_SCH.CUSTOMER;


-- Reusable Clean merge
-- Run after each customer COPY


-- Cast source values and merge on customer ID to retain the latest attributes.

MERGE INTO CLEAN_SCH.CUSTOMER AS target

USING (
    SELECT
        customerid::STRING AS customer_id,
        name::STRING AS name,
        mobile::STRING AS mobile,
        email::STRING AS email,
        loginbyusing::STRING AS login_by_using,
        gender::STRING AS gender,

        -- Parse birthday and anniversary values as dates.

        TRY_TO_DATE(
            dob,
            'YYYY-MM-DD'
        ) AS dob,

        TRY_TO_DATE(
            anniversary,
            'YYYY-MM-DD'
        ) AS anniversary,

        preferences::STRING AS preferences,

        -- Parse source creation and modification timestamps.

        TRY_TO_TIMESTAMP_TZ(
            createddate,
            'YYYY-MM-DD"T"HH24:MI:SS.FF6'
        ) AS created_dt,

        TRY_TO_TIMESTAMP_TZ(
            modifieddate,
            'YYYY-MM-DD"T"HH24:MI:SS.FF6'
        ) AS modified_dt,

        -- Carry file provenance into Clean.

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts

    FROM STAGE_SCH.CUSTOMER_STM

) AS source

ON target.customer_id = source.customer_id


-- Replace the attributes and lineage of a matched customer.

WHEN MATCHED THEN UPDATE SET

    target.name = source.name,
    target.mobile = source.mobile,
    target.email = source.email,
    target.login_by_using = source.login_by_using,
    target.gender = source.gender,
    target.dob = source.dob,
    target.anniversary = source.anniversary,
    target.preferences = source.preferences,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5,
    target._copy_data_ts = source._copy_data_ts


-- Insert a Clean row for a new customer ID.

WHEN NOT MATCHED THEN INSERT (
    customer_id,
    name,
    mobile,
    email,
    login_by_using,
    gender,
    dob,
    anniversary,
    preferences,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
VALUES (
    source.customer_id,
    source.name,
    source.mobile,
    source.email,
    source.login_by_using,
    source.gender,
    source.dob,
    source.anniversary,
    source.preferences,
    source.created_dt,
    source.modified_dt,
    source._stg_file_name,
    source._stg_file_load_ts,
    source._stg_file_md5,
    source._copy_data_ts
);


-- Sample transformed customer records.

SELECT *
FROM CLEAN_SCH.CUSTOMER
LIMIT 10;


-- Consumption dimension


-- Store customer versions with effective dates and a current-version flag.

CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.CUSTOMER_DIM (
    customer_hk NUMBER PRIMARY KEY,
    customer_id STRING NOT NULL,
    name STRING(100) NOT NULL,
    mobile STRING(15)
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    email STRING(100)
        WITH TAG (COMMON.PII_POLICY_TAG = 'EMAIL'),
    login_by_using STRING(50),
    gender STRING(10)
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    dob DATE
        WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    anniversary DATE,
    preferences STRING,

    -- Effective period and current-version flag.

    eff_start_date TIMESTAMP_TZ,
    eff_end_date TIMESTAMP_TZ,
    is_current BOOLEAN
);


-- Reusable SCD Type 2 merge


-- Compare the incoming version’s customer ID and tracked attributes against dimension rows.

MERGE INTO CONSUMPTION_SCH.CUSTOMER_DIM AS target

USING CLEAN_SCH.CUSTOMER_STM AS source

ON target.customer_id = source.customer_id
AND target.name = source.name
AND target.mobile = source.mobile
AND target.email = source.email
AND target.login_by_using = source.login_by_using
AND target.gender = source.gender
AND target.dob = source.dob
AND target.anniversary = source.anniversary
AND target.preferences = source.preferences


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
    customer_hk,
    customer_id,
    name,
    mobile,
    email,
    login_by_using,
    gender,
    dob,
    anniversary,
    preferences,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(
        SHA1_HEX(
            CONCAT(
                source.customer_id,
                source.name,
                source.mobile,
                source.email,
                source.login_by_using,
                source.gender,
                source.dob,
                source.anniversary,
                source.preferences
            )
        )
    ),
    source.customer_id,
    source.name,
    source.mobile,
    source.email,
    source.login_by_using,
    source.gender,
    source.dob,
    source.anniversary,
    source.preferences,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)


-- Insert the first current version for a new customer.

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE

THEN INSERT (
    customer_hk,
    customer_id,
    name,
    mobile,
    email,
    login_by_using,
    gender,
    dob,
    anniversary,
    preferences,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(
        SHA1_HEX(
            CONCAT(
                source.customer_id,
                source.name,
                source.mobile,
                source.email,
                source.login_by_using,
                source.gender,
                source.dob,
                source.anniversary,
                source.preferences
            )
        )
    ),
    source.customer_id,
    source.name,
    source.mobile,
    source.email,
    source.login_by_using,
    source.gender,
    source.dob,
    source.anniversary,
    source.preferences,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);


-- Initial load checks


-- Compare row counts across Stage, Clean, and Consumption.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.CUSTOMER

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.CUSTOMER

UNION ALL

SELECT 'CONSUMPTION', COUNT(*)
FROM CONSUMPTION_SCH.CUSTOMER_DIM;


-- Sample the initial reporting dimension.

SELECT *
FROM CONSUMPTION_SCH.CUSTOMER_DIM
LIMIT 10;


-- Check for pending records in both customer streams.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.CUSTOMER_STM;

SELECT COUNT(*) AS PENDING_CLEAN_RECORDS
FROM CLEAN_SCH.CUSTOMER_STM;


-- Find customer dimension hash keys that occur more than once.

SELECT customer_hk, COUNT(*) AS RECORD_COUNT
FROM CONSUMPTION_SCH.CUSTOMER_DIM
GROUP BY customer_hk
HAVING COUNT(*) > 1;


-- Day-one customer delta
-- Start after the initial checks pass


-- List available customer delta files.

LIST @STAGE_SCH.CSV_STG/delta/customer/;


-- Copy the day-one customer inserts into Stage.

COPY INTO STAGE_SCH.CUSTOMER (
    customerid,
    name,
    mobile,
    email,
    loginbyusing,
    gender,
    dob,
    anniversary,
    preferences,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/customer/day-01-insert-customer.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect the first delta batch before running the reusable merges.

SELECT * FROM STAGE_SCH.CUSTOMER_STM;

SELECT
    customer_id,
    METADATA$ACTION,
    METADATA$ISUPDATE
FROM CLEAN_SCH.CUSTOMER_STM;



-- Day-two customer delta


-- Copy the next batch of new and updated customers.

COPY INTO STAGE_SCH.CUSTOMER (
    customerid,
    name,
    mobile,
    email,
    loginbyusing,
    gender,
    dob,
    anniversary,
    preferences,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/customer/day-02-insert-update.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect the second delta batch before running the reusable merges.

SELECT * FROM STAGE_SCH.CUSTOMER_STM;


SELECT
    customer_id,
    email,
    login_by_using,
    preferences,
    METADATA$ACTION,
    METADATA$ISUPDATE
FROM CLEAN_SCH.CUSTOMER_STM
ORDER BY customer_id, METADATA$ACTION;


-- Customer dimension checks


-- Compare counts after both delta batches.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.CUSTOMER

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.CUSTOMER

UNION ALL

SELECT 'CONSUMPTION', COUNT(*)
FROM CONSUMPTION_SCH.CUSTOMER_DIM;


-- Review effective periods for customers with multiple versions.

SELECT *
FROM CONSUMPTION_SCH.CUSTOMER_DIM
WHERE customer_id IN (
    SELECT customer_id
    FROM CONSUMPTION_SCH.CUSTOMER_DIM
    GROUP BY customer_id
    HAVING COUNT(*) > 1
)
ORDER BY customer_id, eff_start_date;


-- Find Clean customers with zero or multiple current versions.

SELECT
    C.customer_id,
    COUNT(D.customer_id) AS CURRENT_VERSIONS
FROM CLEAN_SCH.CUSTOMER C
LEFT JOIN CONSUMPTION_SCH.CUSTOMER_DIM D
    ON C.customer_id = D.customer_id
    AND D.is_current = TRUE
GROUP BY C.customer_id
HAVING COUNT(D.customer_id) <> 1;


-- Find repeated customer dimension hash keys.

SELECT customer_hk, COUNT(*) AS RECORD_COUNT
FROM CONSUMPTION_SCH.CUSTOMER_DIM
GROUP BY customer_hk
HAVING COUNT(*) > 1;


-- Check both customer streams for pending changes.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.CUSTOMER_STM;

SELECT COUNT(*) AS PENDING_CLEAN_RECORDS
FROM CLEAN_SCH.CUSTOMER_STM;
