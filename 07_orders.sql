-- Orders
-- CSV ingestion and order-header change capture


-- Select the project role, warehouse, and database.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;


-- Stage ingestion


-- List staged CSVs for the initial order load.

LIST @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/initial/orders/orders-initial.csv;


-- Store raw order attributes with file and ingestion metadata.

CREATE TABLE IF NOT EXISTS STAGE_SCH.ORDERS (
    orderid TEXT,
    customerid TEXT,
    restaurantid TEXT,
    orderdate TEXT,
    totalamount TEXT,
    status TEXT,
    paymentmethod TEXT,
    createddate TEXT,
    modifieddate TEXT,

    -- File provenance and ingestion timestamp.

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);


-- Track newly copied orders for the Clean merge.

CREATE STREAM IF NOT EXISTS STAGE_SCH.ORDERS_STM
    ON TABLE STAGE_SCH.ORDERS
    APPEND_ONLY = TRUE;


-- Copy the initial order CSV and record its file metadata.

COPY INTO STAGE_SCH.ORDERS (
    orderid,
    customerid,
    restaurantid,
    orderdate,
    totalamount,
    status,
    paymentmethod,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM '@"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/initial/orders/orders-initial.csv'
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Sample the ingested order headers.

SELECT *
FROM STAGE_SCH.ORDERS
LIMIT 10;


-- Clean order headers


-- Define typed order headers with references to customers and restaurants.

CREATE TABLE IF NOT EXISTS CLEAN_SCH.ORDERS (
    ORDER_SK NUMBER AUTOINCREMENT PRIMARY KEY,
    ORDER_ID BIGINT UNIQUE,
    CUSTOMER_ID_FK BIGINT,
    RESTAURANT_ID_FK BIGINT,
    ORDER_DATE TIMESTAMP,
    TOTAL_AMOUNT DECIMAL(10,2),
    STATUS STRING,
    PAYMENT_METHOD STRING,
    CREATED_DT TIMESTAMP_TZ,
    MODIFIED_DT TIMESTAMP_TZ,

    -- Keep file provenance with the typed record.

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- Capture order header changes for the downstream item fact.

CREATE STREAM IF NOT EXISTS CLEAN_SCH.ORDERS_STM
    ON TABLE CLEAN_SCH.ORDERS;


-- Reusable Clean merge
-- Run after each Orders COPY


-- Merge incoming headers by source order ID.

MERGE INTO CLEAN_SCH.ORDERS AS target

USING STAGE_SCH.ORDERS_STM AS source

ON target.ORDER_ID = TRY_TO_NUMBER(source.ORDERID)


-- Replace mutable order fields and lineage for matched headers.

WHEN MATCHED THEN UPDATE SET

    target.TOTAL_AMOUNT =
        TRY_TO_DECIMAL(source.TOTALAMOUNT, 10, 2),

    target.STATUS = source.STATUS,

    target.PAYMENT_METHOD = source.PAYMENTMETHOD,

    target.MODIFIED_DT =
        TRY_TO_TIMESTAMP_TZ(source.MODIFIEDDATE),

    target._STG_FILE_NAME = source._STG_FILE_NAME,
    target._STG_FILE_LOAD_TS = source._STG_FILE_LOAD_TS,
    target._STG_FILE_MD5 = source._STG_FILE_MD5,
    target._COPY_DATA_TS = CURRENT_TIMESTAMP()


-- Insert a Clean header for a new order ID.

WHEN NOT MATCHED THEN INSERT (
    ORDER_ID,
    CUSTOMER_ID_FK,
    RESTAURANT_ID_FK,
    ORDER_DATE,
    TOTAL_AMOUNT,
    STATUS,
    PAYMENT_METHOD,
    CREATED_DT,
    MODIFIED_DT,
    _STG_FILE_NAME,
    _STG_FILE_LOAD_TS,
    _STG_FILE_MD5,
    _COPY_DATA_TS
)
VALUES (
    TRY_TO_NUMBER(source.ORDERID),
    TRY_TO_NUMBER(source.CUSTOMERID),
    TRY_TO_NUMBER(source.RESTAURANTID),
    TRY_TO_TIMESTAMP(source.ORDERDATE),
    TRY_TO_DECIMAL(source.TOTALAMOUNT, 10, 2),
    source.STATUS,
    source.PAYMENTMETHOD,
    TRY_TO_TIMESTAMP_TZ(source.CREATEDDATE),
    TRY_TO_TIMESTAMP_TZ(source.MODIFIEDDATE),
    source._STG_FILE_NAME,
    source._STG_FILE_LOAD_TS,
    source._STG_FILE_MD5,
    CURRENT_TIMESTAMP()
);


-- Initial load checks


-- Compare raw order rows with Clean order headers.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.ORDERS

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.ORDERS;


-- Sample typed order headers.

SELECT *
FROM CLEAN_SCH.ORDERS
LIMIT 10;


-- Check the raw Orders stream for pending rows.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.ORDERS_STM;


-- Incremental order ingestion
-- Start after the initial checks pass


-- List available order delta CSVs.

LIST '@"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/delta/orders/';


-- Copy the selected batch of new and updated order headers.

COPY INTO STAGE_SCH.ORDERS (
    orderid,
    customerid,
    restaurantid,
    orderdate,
    totalamount,
    status,
    paymentmethod,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/delta/orders/
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect the raw changes available to the Clean merge.

SELECT *
FROM STAGE_SCH.ORDERS_STM;


-- Order validation


-- Compare Stage and Clean counts after the delta.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.ORDERS

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.ORDERS;


-- Group raw orders by filename to verify which batches landed.

SELECT
    _stg_file_name,
    COUNT(*) AS RECORD_COUNT
FROM STAGE_SCH.ORDERS
GROUP BY _stg_file_name;


-- Find duplicate source order IDs in Clean.

SELECT
    ORDER_ID,
    COUNT(*) AS RECORD_COUNT
FROM CLEAN_SCH.ORDERS
GROUP BY ORDER_ID
HAVING COUNT(*) > 1;


-- Find Clean rows with missing fields expected from source conversion.

SELECT *
FROM CLEAN_SCH.ORDERS
WHERE ORDER_ID IS NULL
   OR CUSTOMER_ID_FK IS NULL
   OR RESTAURANT_ID_FK IS NULL
   OR ORDER_DATE IS NULL
   OR TOTAL_AMOUNT IS NULL;


-- Check pending Clean order changes before the fact load.

SELECT 'STAGE STREAM' AS STREAM_NAME,
       COUNT(*) AS PENDING_RECORDS
FROM STAGE_SCH.ORDERS_STM

UNION ALL

SELECT 'CLEAN STREAM', COUNT(*)
FROM CLEAN_SCH.ORDERS_STM;
