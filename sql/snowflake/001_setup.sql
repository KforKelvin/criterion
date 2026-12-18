-- Snowflake objects for the Part 3 sync. The column lists mirror the Postgres
-- DDL (sql/schema/001_flow_raw.sql); tests/test_sync.py checks they match.
-- Runs inside the database and schema named in .env (SNOWFLAKE_DATABASE,
-- SNOWFLAKE_SCHEMA), which the sync creates if needed.
-- Every statement is safe to re-run.

-- Postgres COPY ... CSV HEADER output: an unquoted empty field is NULL, a quoted
-- "" is an empty string. EMPTY_FIELD_AS_NULL keeps that distinction.
CREATE FILE FORMAT IF NOT EXISTS FLOW_CSV
    TYPE = CSV
    COMPRESSION = GZIP
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    EMPTY_FIELD_AS_NULL = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE;

-- Internal stage: one folder per sync run (@FLOW_STAGE/<sync_id>/).
CREATE STAGE IF NOT EXISTS FLOW_STAGE FILE_FORMAT = FLOW_CSV;

-- Landing table. Rows stay here until a merge has committed them to FLOW_RAW,
-- so a sync that fails after COPY loses nothing: the next merge picks them up.
CREATE TABLE IF NOT EXISTS FLOW_RAW_STAGING (
    FLOW_UUID                VARCHAR(36),
    DATE_CYCLE_ID            NUMBER(38,0),
    NOMINATION_ID            VARCHAR(36),
    METADATA_ID              VARCHAR(30),
    TSP                      VARCHAR(15),
    TSP_SHORT                VARCHAR(3),
    TSP_NAME                 VARCHAR(100),
    CYCLE_ID                 NUMBER(38,0),
    HOURLY_CYCLE_ID          NUMBER(38,0),
    CYCLE_NUM                NUMBER(38,0),
    CYCLE_DESC               VARCHAR(30),
    EFF_GAS_DAY              DATE,
    EFF_GAS_DAY_TIME         VARCHAR(15),
    END_EFF_GAS_DAY          DATE,
    END_EFF_GAS_DAY_TIME     VARCHAR(15),
    POST_DATE                DATE,
    POST_TIME                VARCHAR(25),
    CAP_TYPE_DESC            VARCHAR(75),
    LOC                      VARCHAR(15),
    LOC_PROP                 VARCHAR(15),
    LOC_NAME                 VARCHAR(150),
    LOC_SEGMENT              VARCHAR(25),
    LOC_ZONE                 VARCHAR(25),
    FLOW_ID                  NUMBER(38,0),
    FLOW_SHORT               VARCHAR(25),
    LOC_PURP_DESC            VARCHAR(50),
    LOC_QTI_ID               NUMBER(38,0),
    LOC_QTI_SHORT            VARCHAR(3),
    LOC_QTI                  VARCHAR(10),
    LOC_QTI_DESC             VARCHAR(75),
    MEAS_BASIS_DESC          VARCHAR(75),
    IT_ID                    NUMBER(38,0),
    IT_NUM                   NUMBER(38,0),
    IT_DESC                  VARCHAR(75),
    DESIGN_CAPACITY          FLOAT,
    OPERATING_CAPACITY       FLOAT,
    SCHEDULED_QUANTITY       FLOAT,
    OPERATIONALLY_AVAILABLE  FLOAT,
    UNSUBSCRIBED_CAPACITY    FLOAT,
    NO_NOTICE_QUANTITY       FLOAT,
    STORAGE_CAPACITY         FLOAT,
    STORAGE_QUANTITY         FLOAT,
    STORAGE_PCT_FULL         NUMBER(3,2),
    DESIGN_DESCRIPTION       VARCHAR(25),
    BIDIRECTIONAL            VARCHAR(25),
    SOURCE_TYPE_ID           NUMBER(38,0),
    SCRAPE_DATE              TIMESTAMP_NTZ,
    LOC_KEY                  VARCHAR(20),
    FILE_NAME                VARCHAR(255),
    TSQ_SIGN                 NUMBER(38,0),
    LOAD_DATE                TIMESTAMP_NTZ,
    _BATCH_ID                VARCHAR(64) NOT NULL,
    _FILE                    VARCHAR(500),
    _STAGED_AT               TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
);

-- Production table customers read. One row per natural key, like Postgres.
-- LOAD_DATE is Postgres's load_date (when the row last really changed there);
-- the sync uses MAX(LOAD_DATE) here as its watermark.
-- ROW_HASH covers every value column, so "changed" is one comparison.
CREATE TABLE IF NOT EXISTS FLOW_RAW (
    FLOW_UUID                VARCHAR(36),
    DATE_CYCLE_ID            NUMBER(38,0),
    NOMINATION_ID            VARCHAR(36),
    METADATA_ID              VARCHAR(30),
    TSP                      VARCHAR(15),
    TSP_SHORT                VARCHAR(3),
    TSP_NAME                 VARCHAR(100),
    CYCLE_ID                 NUMBER(38,0),
    HOURLY_CYCLE_ID          NUMBER(38,0),
    CYCLE_NUM                NUMBER(38,0),
    CYCLE_DESC               VARCHAR(30),
    EFF_GAS_DAY              DATE,
    EFF_GAS_DAY_TIME         VARCHAR(15),
    END_EFF_GAS_DAY          DATE,
    END_EFF_GAS_DAY_TIME     VARCHAR(15),
    POST_DATE                DATE,
    POST_TIME                VARCHAR(25),
    CAP_TYPE_DESC            VARCHAR(75),
    LOC                      VARCHAR(15),
    LOC_PROP                 VARCHAR(15),
    LOC_NAME                 VARCHAR(150),
    LOC_SEGMENT              VARCHAR(25),
    LOC_ZONE                 VARCHAR(25),
    FLOW_ID                  NUMBER(38,0),
    FLOW_SHORT               VARCHAR(25),
    LOC_PURP_DESC            VARCHAR(50),
    LOC_QTI_ID               NUMBER(38,0),
    LOC_QTI_SHORT            VARCHAR(3),
    LOC_QTI                  VARCHAR(10),
    LOC_QTI_DESC             VARCHAR(75),
    MEAS_BASIS_DESC          VARCHAR(75),
    IT_ID                    NUMBER(38,0),
    IT_NUM                   NUMBER(38,0),
    IT_DESC                  VARCHAR(75),
    DESIGN_CAPACITY          FLOAT,
    OPERATING_CAPACITY       FLOAT,
    SCHEDULED_QUANTITY       FLOAT,
    OPERATIONALLY_AVAILABLE  FLOAT,
    UNSUBSCRIBED_CAPACITY    FLOAT,
    NO_NOTICE_QUANTITY       FLOAT,
    STORAGE_CAPACITY         FLOAT,
    STORAGE_QUANTITY         FLOAT,
    STORAGE_PCT_FULL         NUMBER(3,2),
    DESIGN_DESCRIPTION       VARCHAR(25),
    BIDIRECTIONAL            VARCHAR(25),
    SOURCE_TYPE_ID           NUMBER(38,0),
    SCRAPE_DATE              TIMESTAMP_NTZ,
    LOC_KEY                  VARCHAR(20),
    FILE_NAME                VARCHAR(255),
    TSQ_SIGN                 NUMBER(38,0),
    LOAD_DATE                TIMESTAMP_NTZ,
    ROW_HASH                 NUMBER(38,0) NOT NULL,
    SYNCED_AT                TIMESTAMP_NTZ NOT NULL,
    UPDATED_AT               TIMESTAMP_NTZ NOT NULL
);

-- One row per merge.
CREATE TABLE IF NOT EXISTS SYNC_LOG (
    SYNC_ID         VARCHAR(64),
    BATCH_IDS       ARRAY,
    STAGED_ROWS     NUMBER(38,0),
    DEDUPED_ROWS    NUMBER(38,0),
    INSERTED_ROWS   NUMBER(38,0),
    UPDATED_ROWS    NUMBER(38,0),
    UNCHANGED_ROWS  NUMBER(38,0),
    STARTED_AT      TIMESTAMP_NTZ,
    FINISHED_AT     TIMESTAMP_NTZ
);

-- Merges everything in staging into FLOW_RAW:
--   1. keep the latest version of each natural key in staging
--      (highest LOAD_DATE, then the most recently staged)
--   2. update a production row only when ROW_HASH differs
--   3. insert keys production doesn't have
-- The merge, the staging cleanup and the log row commit together or not at
-- all. Snowflake commits DDL implicitly, so the temporary snapshot tables are
-- built before the transaction starts.
CREATE OR REPLACE PROCEDURE MERGE_FLOW_RAW(SYNC_ID VARCHAR)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    staged_rows    INTEGER DEFAULT 0;
    deduped_rows   INTEGER DEFAULT 0;
    inserted_rows  INTEGER DEFAULT 0;
    updated_rows   INTEGER DEFAULT 0;
    batch_ids      ARRAY;
    started_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()::TIMESTAMP_NTZ;
BEGIN
    -- Which batches this merge covers. A batch staged while this runs waits
    -- for the next merge instead of being deleted unmerged.
    CREATE OR REPLACE TEMPORARY TABLE FLOW_RAW_BATCH_IDS AS
        SELECT DISTINCT _BATCH_ID FROM FLOW_RAW_STAGING;

    CREATE OR REPLACE TEMPORARY TABLE FLOW_RAW_BATCH AS
        SELECT
            FLOW_UUID, DATE_CYCLE_ID, NOMINATION_ID, METADATA_ID,
            TSP, TSP_SHORT, TSP_NAME, CYCLE_ID,
            HOURLY_CYCLE_ID, CYCLE_NUM, CYCLE_DESC, EFF_GAS_DAY,
            EFF_GAS_DAY_TIME, END_EFF_GAS_DAY, END_EFF_GAS_DAY_TIME, POST_DATE,
            POST_TIME, CAP_TYPE_DESC, LOC, LOC_PROP,
            LOC_NAME, LOC_SEGMENT, LOC_ZONE, FLOW_ID,
            FLOW_SHORT, LOC_PURP_DESC, LOC_QTI_ID, LOC_QTI_SHORT,
            LOC_QTI, LOC_QTI_DESC, MEAS_BASIS_DESC, IT_ID,
            IT_NUM, IT_DESC, DESIGN_CAPACITY, OPERATING_CAPACITY,
            SCHEDULED_QUANTITY, OPERATIONALLY_AVAILABLE, UNSUBSCRIBED_CAPACITY, NO_NOTICE_QUANTITY,
            STORAGE_CAPACITY, STORAGE_QUANTITY, STORAGE_PCT_FULL, DESIGN_DESCRIPTION,
            BIDIRECTIONAL, SOURCE_TYPE_ID, SCRAPE_DATE, LOC_KEY,
            FILE_NAME, TSQ_SIGN, LOAD_DATE,
            HASH(FLOW_UUID, DATE_CYCLE_ID, NOMINATION_ID, METADATA_ID, TSP_SHORT, TSP_NAME, HOURLY_CYCLE_ID, CYCLE_NUM, CYCLE_DESC, EFF_GAS_DAY_TIME, END_EFF_GAS_DAY, END_EFF_GAS_DAY_TIME, POST_DATE, POST_TIME, LOC_PROP, LOC_NAME, LOC_SEGMENT, LOC_ZONE, FLOW_SHORT, LOC_PURP_DESC, LOC_QTI_ID, LOC_QTI_SHORT, LOC_QTI, LOC_QTI_DESC, MEAS_BASIS_DESC, IT_ID, IT_NUM, IT_DESC, DESIGN_CAPACITY, OPERATING_CAPACITY, SCHEDULED_QUANTITY, OPERATIONALLY_AVAILABLE, UNSUBSCRIBED_CAPACITY, NO_NOTICE_QUANTITY, STORAGE_CAPACITY, STORAGE_QUANTITY, STORAGE_PCT_FULL, DESIGN_DESCRIPTION, BIDIRECTIONAL, SOURCE_TYPE_ID, LOC_KEY, TSQ_SIGN) AS ROW_HASH
        FROM FLOW_RAW_STAGING
        WHERE _BATCH_ID IN (SELECT _BATCH_ID FROM FLOW_RAW_BATCH_IDS)
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY TSP, EFF_GAS_DAY, CYCLE_ID, LOC, FLOW_ID, CAP_TYPE_DESC
            ORDER BY LOAD_DATE DESC NULLS LAST, _STAGED_AT DESC
        ) = 1;

    SELECT COUNT(*) INTO :staged_rows
        FROM FLOW_RAW_STAGING WHERE _BATCH_ID IN (SELECT _BATCH_ID FROM FLOW_RAW_BATCH_IDS);
    SELECT COUNT(*) INTO :deduped_rows FROM FLOW_RAW_BATCH;
    SELECT ARRAY_AGG(_BATCH_ID) INTO :batch_ids FROM FLOW_RAW_BATCH_IDS;
    SELECT COUNT_IF(t.ROW_HASH IS NULL), COUNT_IF(t.ROW_HASH IS NOT NULL AND t.ROW_HASH <> s.ROW_HASH)
        INTO :inserted_rows, :updated_rows
        FROM FLOW_RAW_BATCH s
        LEFT JOIN FLOW_RAW t
        ON EQUAL_NULL(t.TSP, s.TSP)
        AND EQUAL_NULL(t.EFF_GAS_DAY, s.EFF_GAS_DAY)
        AND EQUAL_NULL(t.CYCLE_ID, s.CYCLE_ID)
        AND EQUAL_NULL(t.LOC, s.LOC)
        AND EQUAL_NULL(t.FLOW_ID, s.FLOW_ID)
        AND EQUAL_NULL(t.CAP_TYPE_DESC, s.CAP_TYPE_DESC);

    BEGIN TRANSACTION;

    MERGE INTO FLOW_RAW t
    USING FLOW_RAW_BATCH s
    ON EQUAL_NULL(t.TSP, s.TSP)
        AND EQUAL_NULL(t.EFF_GAS_DAY, s.EFF_GAS_DAY)
        AND EQUAL_NULL(t.CYCLE_ID, s.CYCLE_ID)
        AND EQUAL_NULL(t.LOC, s.LOC)
        AND EQUAL_NULL(t.FLOW_ID, s.FLOW_ID)
        AND EQUAL_NULL(t.CAP_TYPE_DESC, s.CAP_TYPE_DESC)
    WHEN MATCHED AND t.ROW_HASH <> s.ROW_HASH THEN UPDATE SET
            FLOW_UUID = s.FLOW_UUID, DATE_CYCLE_ID = s.DATE_CYCLE_ID, NOMINATION_ID = s.NOMINATION_ID,
            METADATA_ID = s.METADATA_ID, TSP_SHORT = s.TSP_SHORT, TSP_NAME = s.TSP_NAME,
            HOURLY_CYCLE_ID = s.HOURLY_CYCLE_ID, CYCLE_NUM = s.CYCLE_NUM, CYCLE_DESC = s.CYCLE_DESC,
            EFF_GAS_DAY_TIME = s.EFF_GAS_DAY_TIME, END_EFF_GAS_DAY = s.END_EFF_GAS_DAY, END_EFF_GAS_DAY_TIME = s.END_EFF_GAS_DAY_TIME,
            POST_DATE = s.POST_DATE, POST_TIME = s.POST_TIME, LOC_PROP = s.LOC_PROP,
            LOC_NAME = s.LOC_NAME, LOC_SEGMENT = s.LOC_SEGMENT, LOC_ZONE = s.LOC_ZONE,
            FLOW_SHORT = s.FLOW_SHORT, LOC_PURP_DESC = s.LOC_PURP_DESC, LOC_QTI_ID = s.LOC_QTI_ID,
            LOC_QTI_SHORT = s.LOC_QTI_SHORT, LOC_QTI = s.LOC_QTI, LOC_QTI_DESC = s.LOC_QTI_DESC,
            MEAS_BASIS_DESC = s.MEAS_BASIS_DESC, IT_ID = s.IT_ID, IT_NUM = s.IT_NUM,
            IT_DESC = s.IT_DESC, DESIGN_CAPACITY = s.DESIGN_CAPACITY, OPERATING_CAPACITY = s.OPERATING_CAPACITY,
            SCHEDULED_QUANTITY = s.SCHEDULED_QUANTITY, OPERATIONALLY_AVAILABLE = s.OPERATIONALLY_AVAILABLE, UNSUBSCRIBED_CAPACITY = s.UNSUBSCRIBED_CAPACITY,
            NO_NOTICE_QUANTITY = s.NO_NOTICE_QUANTITY, STORAGE_CAPACITY = s.STORAGE_CAPACITY, STORAGE_QUANTITY = s.STORAGE_QUANTITY,
            STORAGE_PCT_FULL = s.STORAGE_PCT_FULL, DESIGN_DESCRIPTION = s.DESIGN_DESCRIPTION, BIDIRECTIONAL = s.BIDIRECTIONAL,
            SOURCE_TYPE_ID = s.SOURCE_TYPE_ID, SCRAPE_DATE = s.SCRAPE_DATE, LOC_KEY = s.LOC_KEY,
            FILE_NAME = s.FILE_NAME, TSQ_SIGN = s.TSQ_SIGN, LOAD_DATE = s.LOAD_DATE,
            ROW_HASH = s.ROW_HASH,
            UPDATED_AT = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
    WHEN NOT MATCHED THEN INSERT (
            FLOW_UUID, DATE_CYCLE_ID, NOMINATION_ID, METADATA_ID,
            TSP, TSP_SHORT, TSP_NAME, CYCLE_ID,
            HOURLY_CYCLE_ID, CYCLE_NUM, CYCLE_DESC, EFF_GAS_DAY,
            EFF_GAS_DAY_TIME, END_EFF_GAS_DAY, END_EFF_GAS_DAY_TIME, POST_DATE,
            POST_TIME, CAP_TYPE_DESC, LOC, LOC_PROP,
            LOC_NAME, LOC_SEGMENT, LOC_ZONE, FLOW_ID,
            FLOW_SHORT, LOC_PURP_DESC, LOC_QTI_ID, LOC_QTI_SHORT,
            LOC_QTI, LOC_QTI_DESC, MEAS_BASIS_DESC, IT_ID,
            IT_NUM, IT_DESC, DESIGN_CAPACITY, OPERATING_CAPACITY,
            SCHEDULED_QUANTITY, OPERATIONALLY_AVAILABLE, UNSUBSCRIBED_CAPACITY, NO_NOTICE_QUANTITY,
            STORAGE_CAPACITY, STORAGE_QUANTITY, STORAGE_PCT_FULL, DESIGN_DESCRIPTION,
            BIDIRECTIONAL, SOURCE_TYPE_ID, SCRAPE_DATE, LOC_KEY,
            FILE_NAME, TSQ_SIGN, LOAD_DATE, ROW_HASH,
            SYNCED_AT, UPDATED_AT
    ) VALUES (
            s.FLOW_UUID, s.DATE_CYCLE_ID, s.NOMINATION_ID, s.METADATA_ID,
            s.TSP, s.TSP_SHORT, s.TSP_NAME, s.CYCLE_ID,
            s.HOURLY_CYCLE_ID, s.CYCLE_NUM, s.CYCLE_DESC, s.EFF_GAS_DAY,
            s.EFF_GAS_DAY_TIME, s.END_EFF_GAS_DAY, s.END_EFF_GAS_DAY_TIME, s.POST_DATE,
            s.POST_TIME, s.CAP_TYPE_DESC, s.LOC, s.LOC_PROP,
            s.LOC_NAME, s.LOC_SEGMENT, s.LOC_ZONE, s.FLOW_ID,
            s.FLOW_SHORT, s.LOC_PURP_DESC, s.LOC_QTI_ID, s.LOC_QTI_SHORT,
            s.LOC_QTI, s.LOC_QTI_DESC, s.MEAS_BASIS_DESC, s.IT_ID,
            s.IT_NUM, s.IT_DESC, s.DESIGN_CAPACITY, s.OPERATING_CAPACITY,
            s.SCHEDULED_QUANTITY, s.OPERATIONALLY_AVAILABLE, s.UNSUBSCRIBED_CAPACITY, s.NO_NOTICE_QUANTITY,
            s.STORAGE_CAPACITY, s.STORAGE_QUANTITY, s.STORAGE_PCT_FULL, s.DESIGN_DESCRIPTION,
            s.BIDIRECTIONAL, s.SOURCE_TYPE_ID, s.SCRAPE_DATE, s.LOC_KEY,
            s.FILE_NAME, s.TSQ_SIGN, s.LOAD_DATE, s.ROW_HASH,
            CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
    );

    DELETE FROM FLOW_RAW_STAGING
        WHERE _BATCH_ID IN (SELECT _BATCH_ID FROM FLOW_RAW_BATCH_IDS);

    INSERT INTO SYNC_LOG
        SELECT :SYNC_ID, :batch_ids, :staged_rows, :deduped_rows, :inserted_rows,
               :updated_rows, :deduped_rows - :inserted_rows - :updated_rows,
               :started_at, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ;

    COMMIT;

    RETURN OBJECT_CONSTRUCT(
        'staged', :staged_rows, 'deduped', :deduped_rows,
        'inserted', :inserted_rows, 'updated', :updated_rows,
        'unchanged', :deduped_rows - :inserted_rows - :updated_rows,
        'batches', :batch_ids);
EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;
$$;
