-- Swiggy warehouse setup
-- Snowflake Standard Edition


-- Select the role and warehouse used throughout the project.

USE ROLE SYSADMIN;

USE WAREHOUSE COMPUTE_WH;


-- Provision the database and schemas for ingestion, transformation, reporting, and shared metadata.

CREATE DATABASE IF NOT EXISTS SWIGGY_DB;

USE DATABASE SWIGGY_DB;

CREATE SCHEMA IF NOT EXISTS STAGE_SCH;

CREATE SCHEMA IF NOT EXISTS CLEAN_SCH;

CREATE SCHEMA IF NOT EXISTS CONSUMPTION_SCH;

CREATE SCHEMA IF NOT EXISTS COMMON;

USE SCHEMA STAGE_SCH;


-- Configure the CSV parser for the staged source files.

CREATE FILE FORMAT IF NOT EXISTS STAGE_SCH.CSV_FILE_FORMAT
    TYPE = 'CSV'
    COMPRESSION = 'AUTO'
    FIELD_DELIMITER = ','
    RECORD_DELIMITER = '\n'
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '\042'
    NULL_IF = ('\\N');


-- Create the internal landing area for initial and delta CSV batches.

CREATE STAGE IF NOT EXISTS STAGE_SCH.CSV_STG
    DIRECTORY = (ENABLE = TRUE)
    COMMENT = 'Swiggy internal stage for source CSV files';


-- Define the tag used to classify sensitive source attributes.

CREATE TAG IF NOT EXISTS COMMON.PII_POLICY_TAG
    ALLOWED_VALUES 'PII', 'PRICE', 'SENSITIVE', 'EMAIL'
    COMMENT = 'Classification tag for sensitive information';


-- Setup verification

SHOW SCHEMAS IN DATABASE SWIGGY_DB;

SHOW FILE FORMATS IN SCHEMA STAGE_SCH;

SHOW STAGES IN SCHEMA STAGE_SCH;

SHOW TAGS IN SCHEMA COMMON;
