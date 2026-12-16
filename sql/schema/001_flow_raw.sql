-- Target table, exactly as given in the exercise, plus the objects the loader
-- needs. Every statement is idempotent so this file can be re-applied safely.

CREATE SCHEMA IF NOT EXISTS pipeline;

CREATE TABLE IF NOT EXISTS pipeline.flow_raw (
    flow_uuid               uuid NOT NULL DEFAULT gen_random_uuid(),
    date_cycle_id           bigint NULL,
    nomination_id           varchar(36) NULL,
    metadata_id             varchar(30) NULL,
    tsp                     varchar(15) NULL,
    tsp_short               char(3) NULL,
    tsp_name                varchar(100) NULL,
    cycle_id                smallint NULL,
    hourly_cycle_id         integer NULL,
    cycle_num               smallint NULL,
    cycle_desc              varchar(30) NULL,
    eff_gas_day             date NULL,
    eff_gas_day_time        varchar(15) NULL,
    end_eff_gas_day         date NULL,
    end_eff_gas_day_time    varchar(15) NULL,
    post_date               date NULL,
    post_time               varchar(25) NULL,
    cap_type_desc           varchar(75) NULL,
    loc                     varchar(15) NULL,
    loc_prop                varchar(15) NULL,
    loc_name                varchar(150) NULL,
    loc_segment             varchar(25) NULL,
    loc_zone                varchar(25) NULL,
    flow_id                 smallint NULL,
    flow_short              varchar(25) NULL,
    loc_purp_desc           varchar(50) NULL,
    loc_qti_id              smallint NULL,
    loc_qti_short           char(3) NULL,
    loc_qti                 varchar(10) NULL,
    loc_qti_desc            varchar(75) NULL,
    meas_basis_desc         varchar(75) NULL,
    it_id                   smallint NULL,
    it_num                  smallint NULL,
    it_desc                 varchar(75) NULL,
    design_capacity         double precision NULL,
    operating_capacity      double precision NULL,
    scheduled_quantity      double precision NULL,
    operationally_available double precision NULL,
    unsubscribed_capacity   double precision NULL,
    no_notice_quantity      double precision NULL,
    storage_capacity        double precision NULL,
    storage_quantity        double precision NULL,
    storage_pct_full        numeric(3,2) NULL,
    design_description      varchar(25) NULL,
    bidirectional           varchar(25) NULL,
    source_type_id          integer NULL,
    scrape_date             timestamp NULL,
    loc_key                 varchar(20) NULL,
    file_name               varchar(255) NULL,
    tsq_sign                smallint NULL,
    load_date               timestamp NULL DEFAULT now(),
    CONSTRAINT pk_flow_raw PRIMARY KEY (flow_uuid)
);

-- Natural key: one posted value per pipeline, gas day, cycle, location,
-- direction and capacity type. flow_uuid is a surrogate and can't dedupe, so
-- the loader upserts on this index instead. That is what makes re-runs safe.
-- NULLS NOT DISTINCT: a NULL in a key column must still collide, otherwise a
-- row with a missing key could be inserted again on every run. (The validator
-- already rejects missing keys; this is the database-level backstop.)
CREATE UNIQUE INDEX IF NOT EXISTS ux_flow_raw_natural_key
    ON pipeline.flow_raw (tsp, eff_gas_day, cycle_id, loc, flow_id, cap_type_desc)
    NULLS NOT DISTINCT;

-- load_date moves on every insert or real change; Part 3's incremental sync
-- reads from this column.
CREATE INDEX IF NOT EXISTS ix_flow_raw_load_date ON pipeline.flow_raw (load_date);

-- One row per (run, pipeline, gas day, cycle, direction) unit of work.
CREATE TABLE IF NOT EXISTS pipeline.run_log (
    run_log_id      bigserial PRIMARY KEY,
    run_id          uuid        NOT NULL,
    pipeline        varchar(50) NOT NULL,
    gas_day         date        NOT NULL,
    cycle_desc      varchar(30) NOT NULL,
    direction       varchar(10) NOT NULL,
    status          varchar(10) NOT NULL CHECK (status IN ('ok', 'no_data', 'failed')),
    rows_fetched    integer     NOT NULL DEFAULT 0,
    rows_inserted   integer     NOT NULL DEFAULT 0,
    rows_updated    integer     NOT NULL DEFAULT 0,
    rows_unchanged  integer     NOT NULL DEFAULT 0,
    rows_rejected   integer     NOT NULL DEFAULT 0,
    rows_flagged    integer     NOT NULL DEFAULT 0,
    raw_file        varchar(255),
    error           text,
    started_at      timestamptz NOT NULL,
    finished_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_run_log_run_id ON pipeline.run_log (run_id);
