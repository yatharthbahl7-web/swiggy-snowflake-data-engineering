-- Replace /path/to/local/data with the folder containing your sample CSVs.
-- Run from a Snowflake client that can access the local files.
-- Use the exact filename and stage paths referenced by the entity scripts.
USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;

PUT 'file:///path/to/local/data/location-initial.csv'
    @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/location/ AUTO_COMPRESS = FALSE;
PUT 'file:///path/to/local/data/restaurant-delhi+NCR.csv'
    @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/restraunt/ AUTO_COMPRESS = FALSE;
PUT 'file:///path/to/local/data/customers-initial.csv'
    @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/customer/ AUTO_COMPRESS = FALSE;
PUT 'file:///path/to/local/data/menu-initial-load.csv'
    @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/ AUTO_COMPRESS = FALSE;
PUT 'file:///path/to/local/data/orders-initial.csv'
    @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/orders/ AUTO_COMPRESS = FALSE;
PUT 'file:///path/to/local/data/order-Item-initial.csv'
    @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/orderitem/ AUTO_COMPRESS = FALSE;

-- Example delta batch. Consult the matching entity script before uploading.
PUT 'file:///path/to/local/data/day-01-insert-restaurant-delhi+NCR.csv'
    @SWIGGY_DB.STAGE_SCH.CSV_STG/delta/restaurant/ AUTO_COMPRESS = FALSE;
