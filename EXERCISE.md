# Data Engineer take-home exercise

Criterion Research · Dec 14, 2026 · Chase McCoy

## Overview

We expect you to use AI heavily on this exercise, and we judge the result to a production standard. Criterion runs thousands of crawlers a day across natural gas, power, weather and LNG data. Our engineers use AI coding tools (Claude Code, Cursor, Copilot and similar) to build, test and debug that work faster. We want to see you do the same.

### How to use AI

- Use any AI tools you like, as much as you like.
- You own every line you submit. If AI wrote it, you still need to explain it, defend it and fix it.
- Keep your AI history. Export chat logs, Claude Code transcripts or a prompt log, and include them in your submission. We read them.
- Check the work. AI-written code that runs without errors is not the same as correct data. Show how you verified it.

### What we evaluate

| Area | What we look for |
| --- | --- |
| Correctness | Data matches the source, loads cleanly, and has no duplicates or silent errors |
| AI fluency | How you directed the tools, gave them context, and caught their mistakes |
| Production thinking | Re-runs, failures, logging, secrets, and source sites that change |
| Communication | A clear README, and decisions you can explain in the review call |

### Time and format

- You have one week. We expect about 8 to 12 hours of work with AI.
- Submit a GitHub repository (public, or shared with us) containing everything in the submission checklist.
- After you submit, we'll schedule a 30-minute call to walk through your code and ask you to explain your decisions.
- Parts 1 to 3 are required. Part 4 is required but small. If you run short on time, tell us what you would do next rather than leaving it out silently.

## Part 1: Scrape two pipelines into one format

Build a Python pipeline that scrapes operationally available capacity from two pipeline websites and loads it into one standard Postgres table. The two sites are built differently, so your design should make adding a third pipeline easy.

### Sources

| Pipeline | Website | Where the data is |
| --- | --- | --- |
| Blue Lake Gas Storage | [Quorum posting](https://web-prd.myquorumcloud.com/BBTPA1IPWS/OpAvailPosting?tspno=3) | Capacity, then Operationally Available |
| Tallgrass Interstate Gas Transmission | [Tallgrass customer index](https://pipeline.tallgrassenergylp.com/Pages/IndexCustomer.aspx?pipeline=302) | Capacity, then Operationally Available, then Point Capacity |

### Requirements

1. Pull every cycle for the last 3 gas days, for both receipt and delivery points.
2. Save the raw response for each pipeline, gas day, cycle and direction as its own file before you parse it.
3. Map both sources into the `flow_raw` table in the Reference section. Use one shared normalizer, with a small adapter for each site.
4. Validate every row before loading. Wrong data types, missing keys and impossible values (for example, negative capacity) should go to a reject file with a reason, not into the table.
5. Make loads safe to re-run. Running the pipeline twice must not create duplicate rows.
6. Run Postgres locally in Docker. Include a `docker-compose.yml` and a single command that runs the whole pipeline.
7. Include automated tests for the parsing and validation logic. Save sample HTML responses to test against, so the tests don't depend on the live sites.
8. Log what ran, how many rows loaded, and how many were rejected, for each pipeline and cycle.

**In your README, answer:** How would you find out the morning one of these sites changes its layout, and what would you do about it?

## Part 2: Data quality and an AI-written query

This part tests whether you can catch bad data and bad code before a customer does. Load the attached `sample_flow_records.sql` into your local Postgres. It contains Blue Lake records for gas days 2022-12-27 and 2022-12-28.

Two things to know about the data:

- Each gas day is posted in cycles that run in this order: Timely, Evening, ID1, ID2, ID3.
- Rows with `cycle_id = 0` ("Criterion Estimate") are our own estimates, not pipeline postings.

### Tasks

1. **Latest value.** Write a query that returns the latest posted value for each location, direction (receipt or delivery) and gas day. Use a Criterion Estimate only when no pipeline cycle has been posted for that day.
2. **Quality checks.** Write SQL checks that flag:
   - rows where `operationally_available` does not equal `operating_capacity - scheduled_quantity`
   - rows where `scheduled_quantity` is greater than `operating_capacity`
   - duplicate `nomination_id` values
   - missing values in key columns, and gas days missing a cycle or a direction

   Run the checks and summarize what you found in your README.
3. **Review the AI's query.** An AI assistant wrote the query below to show the latest utilization for each location over the last 3 gas days. It has several problems. List each one, explain what it would do to the results, and submit a corrected version.

```sql
-- Latest utilization per location, last 3 gas days
SELECT DISTINCT ON (loc, eff_gas_day)
       loc,
       loc_name,
       eff_gas_day,
       cycle_desc,
       operating_capacity / scheduled_quantity AS utilization,
       operating_capacity - scheduled_quantity AS calc_available
FROM pipeline.flow_raw
WHERE eff_gas_day >= CURRENT_DATE - 3
ORDER BY loc, eff_gas_day, cycle_id DESC;
```

## Part 3: Keep Snowflake in sync with Postgres

Our customers read production data from Snowflake, and it has to match Postgres. Build an incremental sync that moves new and changed rows from your `flow_raw` table into Snowflake. Sign up for a free Snowflake trial account for this part.

### Part 3 requirements

1. Export only rows that are new or changed since the last run. Explain how you track what has already been sent.
2. Load the export into a Snowflake staging table. Using an internal stage with `PUT` and `COPY INTO` is fine.
3. Write a Snowflake stored procedure that merges staging into a production table. It should:
   - remove duplicates in staging, keeping the latest version of each row
   - update a row only when its values actually changed
   - insert new rows
4. Write a reconciliation check that compares Postgres and Snowflake (for example, row counts and totals per gas day) and reports any differences.
5. Make the sync safe to re-run after a failure partway through.

**In your README, answer:**

- What happens when a row is deleted in Postgres? How should Snowflake handle it?
- What would change if this table had 500 million rows instead of 50?

## Part 4: Build an AI tool on the data

We build AI tools for our analysts and customers, including MCP servers that let an AI assistant query our data. Pick one of the options below and keep it small. A focused, working tool beats an ambitious one that half works.

**Option A: MCP server.** Build a read-only MCP server over your `flow_raw` table with two or three tools, such as:

- list the locations for a pipeline
- get capacity for a location, gas day and direction
- find the most constrained points on a gas day

Connect it to any MCP client (Claude Desktop, Claude Code or similar). Ask it a real question, such as "Which Tallgrass delivery points were most constrained yesterday?", and include the transcript.

**Option B: Daily summary.** Write a script that pulls the latest cycle from your table, sends it to an LLM API, and produces a short plain-English summary of capacity changes since the previous cycle. Every number in the summary must come from the data, and your script must check that it does.

**Either way, in your README:**

- Explain how you stop the AI from making up numbers or running unsafe queries.
- Show one case where the AI got it wrong, and what you changed to fix it.

## Submission checklist

Your repository should contain:

- [ ] Source code for Parts 1 to 4, with a single command to run Part 1
- [ ] `docker-compose.yml` for local Postgres
- [ ] Raw scraped files from one full run, plus the reject file
- [ ] Tests, with instructions to run them
- [ ] SQL for Part 2 (latest-value query, quality checks, corrected AI query)
- [ ] Snowflake procedure and reconciliation check for Part 3
- [ ] A README covering setup, design decisions, and answers to every README question above
- [ ] Your AI history: chat exports, Claude Code transcripts or a prompt log
- [ ] No passwords, API keys or other secrets in the code or commit history

## Reference: table schema

Load both pipelines into this table. `tsp`, `tsp_short` and `tsp_name` identify the pipeline. Columns that a site doesn't publish can stay null. Explain your mapping choices in the README.

```sql
CREATE TABLE pipeline.flow_raw (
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
```
