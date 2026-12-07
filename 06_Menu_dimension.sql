-- Menu dimension
-- Raw ingestion, latest Clean records, and Type 2 history


-- Select the project role, warehouse, and database.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;


-- Stage ingestion


-- List the staged inputs for the initial menu batch.

LIST @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/initial/menu-initial-load.csv;


-- Store source menu values alongside file and ingestion metadata.

CREATE TABLE IF NOT EXISTS STAGE_SCH.MENU (
    menuid TEXT,
    restaurantid TEXT,
    itemname TEXT,
    description TEXT,
    price TEXT,
    category TEXT,
    availability TEXT,
    itemtype TEXT,
    createddate TEXT,
    modifieddate TEXT,

    -- File provenance and ingestion timestamp.

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);


-- Track newly copied menu rows for the Clean merge.

CREATE STREAM IF NOT EXISTS STAGE_SCH.MENU_STM
    ON TABLE STAGE_SCH.MENU
    APPEND_ONLY = TRUE;


-- Copy the initial menu CSV and record its file metadata.

COPY INTO STAGE_SCH.MENU (
    menuid,
    restaurantid,
    itemname,
    description,
    price,
    category,
    availability,
    itemtype,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/initial/menu-initial-load.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;


-- Inspect the initial raw rows and pending changes.

SELECT *
FROM STAGE_SCH.MENU
LIMIT 10;

SELECT COUNT(*) AS RAW_RECORDS
FROM STAGE_SCH.MENU;

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.MENU_STM;


-- Clean transformation


-- Define typed menu attributes with a surrogate key and a restaurant reference.

CREATE TABLE IF NOT EXISTS CLEAN_SCH.MENU (
    Menu_SK INT AUTOINCREMENT PRIMARY KEY,
    Menu_ID INT NOT NULL UNIQUE,
    Restaurant_ID_FK INT,
    Item_Name STRING NOT NULL,
    Description STRING NOT NULL,
    Price DECIMAL(10,2) NOT NULL,
    Category STRING,
    Availability BOOLEAN,
    Item_Type STRING,
    Created_dt TIMESTAMP_NTZ,
    Modified_dt TIMESTAMP_NTZ,

    -- Keep file provenance with the typed record.

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);


-- Track Clean menu changes for downstream versioning.

CREATE STREAM IF NOT EXISTS CLEAN_SCH.MENU_STM
    ON TABLE CLEAN_SCH.MENU;


-- Reusable Clean merge
-- Run after each menu COPY


-- Normalize source values and maintain the latest menu record in Clean.

MERGE INTO CLEAN_SCH.MENU AS target

USING (
    SELECT
        TRY_CAST(menuid AS INT) AS Menu_ID,

        TRY_CAST(restaurantid AS INT) AS Restaurant_ID_FK,

        TRIM(itemname) AS Item_Name,

        TRIM(description) AS Description,

        TRY_CAST(price AS DECIMAL(10,2)) AS Price,

        TRIM(category) AS Category,

        -- Parse the availability flag as a Boolean.

        CASE
            WHEN LOWER(availability) = 'true' THEN TRUE
            WHEN LOWER(availability) = 'false' THEN FALSE
            ELSE NULL
        END AS Availability,

        TRIM(itemtype) AS Item_Type,

        TRY_CAST(createddate AS TIMESTAMP_NTZ) AS Created_dt,

        TRY_CAST(modifieddate AS TIMESTAMP_NTZ) AS Modified_dt,

        -- Carry file provenance into Clean.

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts

    FROM STAGE_SCH.MENU_STM

) AS source

ON target.Menu_ID = source.Menu_ID


-- Apply new attributes and lineage to matched menu items.

WHEN MATCHED THEN UPDATE SET

    target.Restaurant_ID_FK = source.Restaurant_ID_FK,
    target.Item_Name = source.Item_Name,
    target.Description = source.Description,
    target.Price = source.Price,
    target.Category = source.Category,
    target.Availability = source.Availability,
    target.Item_Type = source.Item_Type,
    target.Created_dt = source.Created_dt,
    target.Modified_dt = source.Modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5,
    target._copy_data_ts = CURRENT_TIMESTAMP()


-- Insert newly encountered menu items into Clean.

WHEN NOT MATCHED THEN INSERT (
    Menu_ID,
    Restaurant_ID_FK,
    Item_Name,
    Description,
    Price,
    Category,
    Availability,
    Item_Type,
    Created_dt,
    Modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
VALUES (
    source.Menu_ID,
    source.Restaurant_ID_FK,
    source.Item_Name,
    source.Description,
    source.Price,
    source.Category,
    source.Availability,
    source.Item_Type,
    source.Created_dt,
    source.Modified_dt,
    source._stg_file_name,
    source._stg_file_load_ts,
    source._stg_file_md5,
    CURRENT_TIMESTAMP()
);


-- Sample typed menu records.

SELECT *
FROM CLEAN_SCH.MENU
LIMIT 10;


-- Check for missing inputs to the version hash before running the dimension merge.

SELECT COUNT(*) AS RECORDS_WITH_NULL_ATTRIBUTES
FROM CLEAN_SCH.MENU
WHERE Restaurant_ID_FK IS NULL
   OR Category IS NULL
   OR Availability IS NULL
   OR Item_Type IS NULL;


-- Consumption dimension


-- Store historical changes to menu descriptions, pricing, categories, and availability.

CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.MENU_DIM (
    Menu_Dim_HK NUMBER PRIMARY KEY,
    Menu_ID INT NOT NULL,
    Restaurant_ID_FK INT NOT NULL,
    Item_Name STRING,
    Description STRING,
    Price DECIMAL(10,2),
    Category STRING,
    Availability BOOLEAN,
    Item_Type STRING,

    -- Effective period and current-version flag.

    EFF_START_DATE TIMESTAMP_NTZ,
    EFF_END_DATE TIMESTAMP_NTZ,
    IS_CURRENT BOOLEAN
);


-- Reusable SCD Type 2 merge
-- Run after each Clean merge


-- Compare incoming menu attributes against existing dimension versions.

MERGE INTO CONSUMPTION_SCH.MENU_DIM AS target

USING CLEAN_SCH.MENU_STM AS source

ON target.Menu_ID = source.Menu_ID
AND target.Restaurant_ID_FK = source.Restaurant_ID_FK
AND target.Item_Name = source.Item_Name
AND target.Description = source.Description
AND target.Price = source.Price
AND target.Category = source.Category
AND target.Availability = source.Availability
AND target.Item_Type = source.Item_Type


-- Close the version matched by the update’s before image.

WHEN MATCHED
AND source.METADATA$ACTION = 'DELETE'
AND source.METADATA$ISUPDATE = TRUE

THEN UPDATE SET
    target.EFF_END_DATE = CURRENT_TIMESTAMP(),
    target.IS_CURRENT = FALSE


-- Insert a new current version from an unmatched update after image.

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = TRUE

THEN INSERT (
    Menu_Dim_HK,
    Menu_ID,
    Restaurant_ID_FK,
    Item_Name,
    Description,
    Price,
    Category,
    Availability,
    Item_Type,
    EFF_START_DATE,
    EFF_END_DATE,
    IS_CURRENT
)
VALUES (
    HASH(
        SHA1_HEX(
            CONCAT(
                source.Menu_ID,
                source.Restaurant_ID_FK,
                source.Item_Name,
                source.Description,
                source.Price,
                source.Category,
                source.Availability,
                source.Item_Type
            )
        )
    ),
    source.Menu_ID,
    source.Restaurant_ID_FK,
    source.Item_Name,
    source.Description,
    source.Price,
    source.Category,
    source.Availability,
    source.Item_Type,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)


-- Insert the first current version for a new menu item.

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE

THEN INSERT (
    Menu_Dim_HK,
    Menu_ID,
    Restaurant_ID_FK,
    Item_Name,
    Description,
    Price,
    Category,
    Availability,
    Item_Type,
    EFF_START_DATE,
    EFF_END_DATE,
    IS_CURRENT
)
VALUES (
    HASH(
        SHA1_HEX(
            CONCAT(
                source.Menu_ID,
                source.Restaurant_ID_FK,
                source.Item_Name,
                source.Description,
                source.Price,
                source.Category,
                source.Availability,
                source.Item_Type
            )
        )
    ),
    source.Menu_ID,
    source.Restaurant_ID_FK,
    source.Item_Name,
    source.Description,
    source.Price,
    source.Category,
    source.Availability,
    source.Item_Type,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);


-- Initial load checks


-- Compare row counts across Stage, Clean, and Consumption.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.MENU

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.MENU

UNION ALL

SELECT 'CONSUMPTION', COUNT(*)
FROM CONSUMPTION_SCH.MENU_DIM;


-- Sample menu attributes available to reports.

SELECT *
FROM CONSUMPTION_SCH.MENU_DIM
LIMIT 10;


-- Check for pending records in both menu streams.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.MENU_STM;

SELECT COUNT(*) AS PENDING_CLEAN_RECORDS
FROM CLEAN_SCH.MENU_STM;


-- Incremental menu ingestion


-- List available menu delta files.

LIST @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/delta/menu;


-- Confirm the intended menu CSV is staged before copying the selected batch.

COPY INTO STAGE_SCH.MENU (
    menuid,
    restaurantid,
    itemname,
    description,
    price,
    category,
    availability,
    itemtype,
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @"SWIGGY_DB"."STAGE_SCH"."CSV_STG"/delta/
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
PATTERN = '.*menu.*[.]csv([.]gz)?$'
ON_ERROR = ABORT_STATEMENT;


-- Inspect raw changes from the selected batch.

SELECT *
FROM STAGE_SCH.MENU_STM;


-- Run the reusable Clean merge for the pending raw records.


-- Inspect the resulting Clean change images.

SELECT
    Menu_ID,
    Item_Name,
    Price,
    Availability,
    METADATA$ACTION,
    METADATA$ISUPDATE
FROM CLEAN_SCH.MENU_STM
ORDER BY Menu_ID, METADATA$ACTION;


-- Check the hash inputs again before applying dimension changes.


-- Run the reusable dimension merge to apply pending changes.


-- Menu dimension checks


-- Compare counts after the incremental batch.

SELECT 'STAGE' AS LAYER, COUNT(*) AS ROW_COUNT
FROM STAGE_SCH.MENU

UNION ALL

SELECT 'CLEAN', COUNT(*)
FROM CLEAN_SCH.MENU

UNION ALL

SELECT 'CONSUMPTION', COUNT(*)
FROM CONSUMPTION_SCH.MENU_DIM;


-- Review effective periods for menu items with historical versions.

SELECT
    Menu_ID,
    Item_Name,
    Price,
    Availability,
    EFF_START_DATE,
    EFF_END_DATE,
    IS_CURRENT
FROM CONSUMPTION_SCH.MENU_DIM
WHERE Menu_ID IN (
    SELECT Menu_ID
    FROM CONSUMPTION_SCH.MENU_DIM
    GROUP BY Menu_ID
    HAVING COUNT(*) > 1
)
ORDER BY Menu_ID, EFF_START_DATE;


-- Find Clean menu items with zero or multiple current versions.

SELECT
    C.Menu_ID,
    COUNT(D.Menu_ID) AS CURRENT_VERSIONS
FROM CLEAN_SCH.MENU C
LEFT JOIN CONSUMPTION_SCH.MENU_DIM D
    ON C.Menu_ID = D.Menu_ID
    AND D.IS_CURRENT = TRUE
GROUP BY C.Menu_ID
HAVING COUNT(D.Menu_ID) <> 1;


-- Find repeated menu dimension hash keys.

SELECT Menu_Dim_HK, COUNT(*) AS RECORD_COUNT
FROM CONSUMPTION_SCH.MENU_DIM
GROUP BY Menu_Dim_HK
HAVING COUNT(*) > 1;


-- Check both menu streams for pending changes.

SELECT COUNT(*) AS PENDING_RAW_RECORDS
FROM STAGE_SCH.MENU_STM;

SELECT COUNT(*) AS PENDING_CLEAN_RECORDS
FROM CLEAN_SCH.MENU_STM;
