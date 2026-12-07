-- Order items
-- CSV ingestion and line-level change capture


-- Select the project role, warehouse, and database.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;


-- Stage ingestion


-- List staged CSVs for the initial order item load.

LIST '@"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/initial/orderitem/order-Item-initial.csv';


-- Store raw line attributes alongside file and ingestion metadata.

CREATE TABLE IF NOT EXISTS STAGE_SCH.ORDERITEM (
    orderitemid TEXT,
    orderid TEXT,
    menuid TEXT,
    quantity TEXT,
    price TEXT,
    subtotal TEXT,
    createddate TEXT,
    modifieddate TEXT,

    -- File provenance and ingestion timestamp.

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);


-- Track newly copied order items for the Clean merge.

CREATE STREAM IF NOT EXISTS STAGE_SCH.ORDERITEM_STM
    ON TABLE STAGE_SCH.ORDERITEM
    APPEND_ONLY = TRUE;


-- Copy the initial order item batch using the configured file selection.

COPY INTO STAGE_SCH.ORDERITEM (
    orderitemid,
    orderid,
    menuid,
    quantity,
    price,
    subtotal,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM '@"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/initial/orderitem/order-Item-initial.csv'
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Sample the ingested transaction lines.

SELECT *
FROM STAGE_SCH.ORDERITEM
LIMIT 10;


-- Clean order items


-- Define typed order and menu references, quantities, and transaction amounts.

CREATE TABLE IF NOT EXISTS CLEAN_SCH.ORDER_ITEM (
    ORDER_ITEM_SK NUMBER AUTOINCREMENT PRIMARY KEY,
    ORDER_ITEM_ID NUMBER NOT NULL UNIQUE,
    ORDER_ID_FK NUMBER NOT NULL,
    MENU_ID_FK NUMBER NOT NULL,
    QUANTITY NUMBER(10,2),
    PRICE NUMBER(10,2),
    SUBTOTAL NUMBER(10,2),
    CREATED_DT TIMESTAMP,
    MODIFIED_DT TIMESTAMP,

    -- Keep file provenance with the typed line.

    _stg_file_name VARCHAR(255),
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 VARCHAR(255),
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);


-- Capture line changes for the downstream item fact.

CREATE STREAM IF NOT EXISTS CLEAN_SCH.ORDER_ITEM_STM
    ON TABLE CLEAN_SCH.ORDER_ITEM;


-- Reusable Clean merge


-- Match incoming lines by order item, order, and menu IDs.

MERGE INTO CLEAN_SCH.ORDER_ITEM AS target

USING STAGE_SCH.ORDERITEM_STM AS source

ON target.ORDER_ITEM_ID = source.orderitemid
AND target.ORDER_ID_FK = source.orderid
AND target.MENU_ID_FK = source.menuid


-- Apply updated line attributes and file provenance to matched rows.

WHEN MATCHED THEN UPDATE SET

    target.QUANTITY = source.quantity,
    target.PRICE = source.price,
    target.SUBTOTAL = source.subtotal,
    target.CREATED_DT = source.createddate,
    target.MODIFIED_DT = source.modifieddate,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5,
    target._copy_data_ts = source._copy_data_ts


-- Insert incoming lines with no matching Clean row.

WHEN NOT MATCHED THEN INSERT (
    ORDER_ITEM_ID,
    ORDER_ID_FK,
    MENU_ID_FK,
    QUANTITY,
    PRICE,
    SUBTOTAL,
    CREATED_DT,
    MODIFIED_DT,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
VALUES (
    source.orderitemid,
    source.orderid,
    source.menuid,
    source.quantity,
    source.price,
    source.subtotal,
    source.createddate,
    source.modifieddate,
    source._stg_file_name,
    source._stg_file_load_ts,
    source._stg_file_md5,
    CURRENT_TIMESTAMP()
);


-- Initial load checks


-- Compare the initial raw and Clean line counts.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.ORDERITEM

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.ORDER_ITEM;


-- Sample typed transaction lines.

SELECT *
FROM CLEAN_SCH.ORDER_ITEM
LIMIT 10;


-- Check the raw order item stream for pending rows.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.ORDERITEM_STM;


-- Incremental order item ingestion
-- Start after the initial checks pass


-- List available order item delta CSVs.

LIST @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/delta/
PATTERN = '.*order[-_]?items?.*[.]csv([.]gz)?$';


-- Copy the selected batch of new and updated items.

COPY INTO STAGE_SCH.ORDERITEM (
    orderitemid,
    orderid,
    menuid,
    quantity,
    price,
    subtotal,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/delta/
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
PATTERN = '.*order[-_]?items?.*[.]csv([.]gz)?$'
ON_ERROR = ABORT_STATEMENT;


-- Inspect raw changes available to the Clean merge.

SELECT *
FROM STAGE_SCH.ORDERITEM_STM;


-- Order item validation


-- Compare Stage and Clean counts after the delta.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.ORDERITEM

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.ORDER_ITEM;


-- Group raw items by filename to verify which batches landed.

SELECT
    _stg_file_name,
    COUNT(*) AS RECORD_COUNT
FROM STAGE_SCH.ORDERITEM
GROUP BY _stg_file_name;


-- Find duplicate source order item IDs in Clean.

SELECT
    ORDER_ITEM_ID,
    COUNT(*) AS RECORD_COUNT
FROM CLEAN_SCH.ORDER_ITEM
GROUP BY ORDER_ITEM_ID
HAVING COUNT(*) > 1;


-- Find transaction lines with no matching Clean order header.

SELECT
    OI.ORDER_ITEM_ID,
    OI.ORDER_ID_FK
FROM CLEAN_SCH.ORDER_ITEM OI
LEFT JOIN CLEAN_SCH.ORDERS O
    ON OI.ORDER_ID_FK = O.ORDER_ID
WHERE O.ORDER_ID IS NULL;


-- Find transaction lines with no matching Clean menu item.

SELECT
    OI.ORDER_ITEM_ID,
    OI.MENU_ID_FK
FROM CLEAN_SCH.ORDER_ITEM OI
LEFT JOIN CLEAN_SCH.MENU M
    ON OI.MENU_ID_FK = M.MENU_ID
WHERE M.MENU_ID IS NULL;


-- Check pending Clean item changes before the fact load.

SELECT 'STAGE STREAM' AS STREAM_NAME,
       COUNT(*) AS PENDING_RECORDS
FROM STAGE_SCH.ORDERITEM_STM

UNION ALL

SELECT 'CLEAN STREAM', COUNT(*)
FROM CLEAN_SCH.ORDER_ITEM_STM;
