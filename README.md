# Criterion data engineer take-home

Scrapes operationally available capacity from natural gas pipeline websites
into one standard Postgres table (`pipeline.flow_raw`), then checks quality,
syncs to Snowflake and exposes the data to an AI tool.

| Part | Status |
| --- | --- |
| 1. Scrape two pipelines into one format | BBT (AlaTenn) done and verified. Tallgrass blocked on site access, see [Tallgrass](#tallgrass) |
| 2. Data quality and the AI-written query | Not started |
| 3. Postgres to Snowflake sync | Not started |
| 4. AI tool on the data | Not started |

---

## Quick start

Needs Docker and [uv](https://docs.astral.sh/uv/).

Create the local settings file:

```bash
cp .env.example .env
```

Then set `PGPASSWORD` in `.env` to any value. Run the whole pipeline (starts Postgres if needed):

```bash
make run
```

Run the tests:

```bash
make test
```

`make run` scrapes every cycle of the last 3 gas days, for receipts and
deliveries, for every configured pipeline. Other options:

```bash
uv run flow-pipeline --help
```

Useful flags include `--gas-day 2026-12-14` (repeatable), `--days N`,
`--pipeline bbt_alatenn` and `--dry-run`, which fetches and validates but
doesn't touch Postgres.

To look at the data:

```bash
make psql
```

### What a run produces

| Output | Where |
| --- | --- |
| Loaded rows | `pipeline.flow_raw` |
| One row per unit of work, with counts and errors | `pipeline.run_log` |
| Raw response per pipeline, gas day, cycle and direction | `data/raw/<run>/<pipeline>/<gas_day>/<cycle>_<direction>.json` |
| Rejected rows, with every reason | `data/rejects/rejects_<run>.csv` |
| Flagged rows (loaded, but worth a look) | `data/rejects/flags_<run>.csv` |
| Run log file | `data/logs/run_<run>.log` |

`<run>` is the start time in UTC plus the first 8 characters of the run id,
for example `20261215T215541Z_df5680a1`.

---

## Part 1: design

### Source clarification: "Blue Lake" is BBT (AlaTenn)

The exercise labels the Quorum source "Blue Lake Gas Storage", but the link
(`OpAvailPosting?tspno=3`) opens **BBT (AlaTenn), LLC, TSP 006900773**. That
Quorum portal lists only four pipelines, all Black Bear: AlaTenn (3), Midla
(6), Trans-Union (12) and Ozark (16). Blue Lake is not one of them. I asked
Criterion, who confirmed to use the AlaTenn data. Rows carry the identity the
site reports, and the scraper rejects any row whose TSP isn't 006900773.

### How the site serves data

The page is a Kendo grid and the HTML contains no data. The grid loads rows
from a JSON endpoint, so the adapter calls that directly:

```
POST https://web-prd.myquorumcloud.com/BBTPA1IPWS/OpAvailPosting/GetOpAvailPostings?tspno=3
form: GasDay=12/14/2026  CycleId=<site code>  filter=FlowIndCode~eq~'R'  page=1  pageSize=1000
```

This is sturdier than parsing HTML: field names are stable identifiers, not
column positions. Things I found while working the site out:

- **Cycle codes are not 1 to 5.** The site's own code table
  (`GetCodeTable?codeTableId=52008`) gives Timely 1, Evening 2, Intraday 1 3,
  Intraday 2 4, **Intraday 3 6**. The adapter reads this table each run
  instead of hard-coding it. The codes are mapped by name to canonical cycles.
- **A blank cycle returns every posted cycle**, not just the latest. The
  scraper always asks for one cycle at a time.
- **Direction can be filtered on the server**, so each (gas day, cycle,
  direction) is its own request. Each raw file is exactly what the site sent
  for that request, not a slice of a bigger response.
- **Cycles not posted yet return an empty result.** That is logged as
  `no_data`, not as a failure.

### Flow

```
for each pipeline, gas day, cycle, direction:   (one "unit", one transaction)
    adapter.fetch      ->  raw bytes, saved to data/raw/ first
    adapter.parse      ->  SourceRecords (site values, untouched)
    normalize          ->  flow_raw row, or type errors        (shared)
    validate           ->  reject reasons and flags            (shared)
    upsert             ->  insert / update-if-changed / skip   (shared)
    run_log            ->  counts and status, same transaction
```

| Module | Job |
| --- | --- |
| `adapters/base.py` | The adapter contract, `PipelineConfig`, and an HTTP session with retries and backoff |
| `adapters/quorum.py` | The Quorum site: cycle code table, fetch with paging, parse, and shape checks |
| `pipelines.py` | The list of pipelines. Adding one is a config entry |
| `cycles.py` | Canonical cycles and their posting order, shared by all sites |
| `normalize.py` | Shared mapping from any site's records to `flow_raw` columns |
| `validate.py` | Shared business rules: reject or flag |
| `load.py` | Schema setup, the idempotent upsert, `run_log` |
| `run.py` | The command line and orchestration |

**Adding a third pipeline:**

- **Same platform** (another Quorum-hosted pipeline): add a `PipelineConfig`
  with its `base_url` and `tspno`. No new code.
- **New platform:** write one `Adapter` subclass with `cycles()`, `fetch()` and
  `parse()`, register it in `adapters/__init__.py`, and add its config.
  Normalizing, validation, raw storage, loading and logging are already shared.

Adapters do no type conversion and apply no rules. They hand over the site's
values as-is, so every judgment about the data happens in one place and gets
tested once.

### Column mapping

| `flow_raw` column | From the Quorum field | Notes |
| --- | --- | --- |
| `tsp` | `TspDunsNo` | The pipeline's DUNS number. Must equal the configured TSP |
| `tsp_short` | config: `ATN` | My choice. `BBT` would collide with the other Black Bear pipelines |
| `tsp_name` | `TspNm` | As the site reports it |
| `cycle_id`, `cycle_num` | `CycleDescr` → canonical | Timely 1, Evening 2, ID1 3, ID2 4, ID3 5. Canonical, not the site's code (ID3 is 6 on the site), so cycles compare across pipelines and sort in posting order. 0 is left for Criterion Estimates |
| `cycle_desc` | canonical name | e.g. `Intraday 1` |
| `date_cycle_id` | derived | Gas day then cycle id, e.g. `202612145`. My assumption about the convention |
| `eff_gas_day` | `GasDay` | |
| `eff_gas_day_time` | time part of `EffDate` | When the cycle takes effect: 09:00 for Timely and Evening, later for intraday cycles (22:00 for ID3) |
| `end_eff_gas_day`, `end_eff_gas_day_time` | `EffDateTo` | |
| `post_date`, `post_time` | `PostDate` | |
| `cap_type_desc` | constant | `Operationally Available` |
| `loc`, `loc_name`, `loc_zone` | `LocId`, `LocNm`, `ZoneNm` | Zone is null on this pipeline |
| `flow_id`, `flow_short`, `tsq_sign` | `FlowIndCode` | Receipt 1 / `Receipt` / +1, Delivery 2 / `Delivery` / -1. The sign shows whether gas comes into or out of the pipeline |
| `loc_purp_desc` | `LocPurpDescr` | e.g. `Receipt Location` |
| `loc_qti_short`, `loc_qti`, `loc_qti_desc` | `LocQtyTypeCode`, `LocQtyTypeDescr` | `RPQ` / `DPQ` |
| `meas_basis_desc` | `MeasBasisDescr` | `MMBtu` |
| `it_desc` | `ItIndDescr` | Interruptible indicator, `Yes`/`No` |
| `design_capacity` | `DesignCapQty` | |
| `operating_capacity` | `OprCapQty` | |
| `scheduled_quantity` | `TotalSchdQty` | |
| `operationally_available` | `OprAvailCapQty` | Stored as posted, never recomputed |
| `nomination_id` | `ObjectID` | The site's row id. I checked it stays the same across requests. Not used for dedupe |
| `metadata_id` | `OpAvailPostingHdrId` | The site's posting batch id |
| `loc_key` | derived | `<tsp>-<loc>`, unique across pipelines |
| `source_type_id` | constant `1` | A pipeline posting, as opposed to an estimate |
| `scrape_date` | fetch time | UTC |
| `file_name` | raw file path | Relative to `data/`. Every row traces back to the file it came from |
| `load_date` | database | Set on insert and on every real change. Part 3 syncs from this column |
| everything else | null | The site doesn't publish it (storage, no-notice, unsubscribed and so on) |

### Validation: reject or flag

Every row goes through the shared normalizer and validator before loading.

**Rejected rows** go to `rejects_<run>.csv` with every reason and the original
record, and never reach the table:

- missing key (pipeline, gas day, cycle, location, direction) or missing
  available capacity
- wrong type: a quantity that isn't a number, a date that isn't a date, an
  unknown cycle or direction
- a negative quantity
- a value too long for its column (it would otherwise fail the whole batch)
- a row that isn't what was asked for: another gas day, cycle, direction or
  pipeline. This catches a site silently ignoring a filter
- an end date before the start date
- the same natural key twice in one response

**Flagged rows** are loaded, but listed in `flags_<run>.csv` and counted in
`run_log`:

- scheduled quantity above operating capacity
- available capacity not equal to operating capacity minus scheduled quantity.
  The site posts 0 rather than a negative number when a point is over capacity,
  so that case isn't flagged on its own.
- operating capacity above design capacity

Flagged rows are loaded because they are what the pipeline really posted. On
gas day 12/14, location 020070 posts capacity 0 with 811 scheduled. Rejecting
such rows would make the table disagree with the source. Customers need to see
them, and Part 2's checks report them.

A missing **column** is different from a bad **value**. If the site renames or
drops a field, the adapter raises `SourceFormatError` and the whole unit fails
loudly, instead of each row being rejected as "missing" (see
[layout changes](#how-would-you-find-out-the-morning-one-of-these-sites-changes-its-layout)).

### Safe re-runs

- **One row per posting.** A unique index on `(tsp, eff_gas_day, cycle_id,
  loc, flow_id, cap_type_desc)` defines one posting. `flow_uuid` is a random
  surrogate key, so it can't tell duplicates apart.
- **Upsert on that index.** The loader uses `INSERT … ON CONFLICT DO UPDATE …
  WHERE (values) IS DISTINCT FROM (new values)`:
  - a new posting is inserted
  - a posting whose values changed is updated in place, and `load_date` moves
  - an unchanged posting is not touched. A new scrape time or file path alone
    doesn't count as a change, so re-runs don't produce false updates for the
    Snowflake sync
- **One transaction per unit.** Each (pipeline, gas day, cycle, direction)
  loads in one transaction together with its `run_log` row. A failure rolls
  back that unit only. Re-running fixes it, and the units that already loaded
  come back as `unchanged`.
- **NULL keys still collide.** The unique index uses `NULLS NOT DISTINCT`, so
  a NULL key column can't sneak in a duplicate even if validation missed it.

### Failures and logging

- **Retries.** HTTP calls retry up to 4 times with exponential backoff on
  429 and 5xx responses, and respect `Retry-After`. Timeouts are 10 s to
  connect and 60 s to read. There's a 0.5 s pause between requests to be
  polite to the site.
- **Failures stay contained.** A failing unit is logged with its error and
  stored in `run_log` with `status = 'failed'` and the path of the raw file
  that broke it. The run continues, and the process exits with code 1 so a
  scheduler can alert on it.
- **Whole-pipeline failures are logged too.** If a pipeline can't even list
  its cycles (site down, blocked), it gets one `failed` row per gas day with
  cycle `(all)`, so monitoring on `run_log` sees the outage.
- **Two logs.** Every unit logs one line with fetched, inserted, updated,
  unchanged, rejected and flagged counts. A summary by pipeline and cycle
  prints at the end, and the same lines go to `data/logs/`.

Example from the first full run:

```
pipeline       cycle       units  ok empty failed fetched loaded unchanged rejected flagged
bbt_alatenn    Evening         6   6     0      0     210    210         0        0      20
bbt_alatenn    Intraday 1      6   6     0      0     210    210         0        0      20
bbt_alatenn    Intraday 2      6   4     2      0     140    140         0        0      14
bbt_alatenn    Intraday 3      6   4     2      0     140    140         0        0      14
bbt_alatenn    Timely          6   6     0      0     210    210         0        0      20
```

The two "empty" units for Intraday 2 and Intraday 3 are today's cycles, which
hadn't been posted yet.

### Secrets

Database settings come from `.env`, which is gitignored. `.env.example` is
committed with a placeholder. `docker-compose.yml` refuses to start without a
password, and psycopg reads the standard `PG*` variables. No credentials are in
the code or the commit history.

### Tallgrass

Plain HTTP requests to the Tallgrass customer index return a small Incapsula
bot-check page, not the posting. I haven't built anything to get around bot
protection, and have asked Criterion how they want it accessed. The design
needs no change for it: Tallgrass becomes a new `Adapter` subclass plus a
config entry, and its saved responses become test fixtures like the Quorum
ones.

---

## How I verified Part 1

"Runs without errors" isn't the same as correct data, so I checked the data
three separate ways.

1. **Against the source.** After a live run of 12/13 to 12/15, I fetched
   every row again with an **unfiltered** request per gas day (all cycles and
   directions in one call). That request shares no code with the scraper.
   Then I compared every key and value with the table:
   - 910 rows on the site, 910 in the table
   - 0 missing, 0 extra, 0 duplicate keys
   - 0 mismatches in design, operating, scheduled and available capacity,
     location name or post date
2. **Re-run.** Running the pipeline twice gave 910 inserted, then 0 inserted
   and 910 unchanged. The row count stayed at 910.
3. **Testing the tests.** I broke the code on purpose to make sure the tests
   would notice:
   - Inverting the change check in the upsert made 4 tests fail.
   - Removing the check for duplicates within one response made **no** test
     fail. I added `test_duplicate_row_in_one_response_is_rejected_not_loaded_twice`,
     which now catches it.

### Tests

There are 52 tests. All run against real responses saved from the site in
`tests/fixtures/quorum/`, so they never touch the live site.

| File | Covers |
| --- | --- |
| `test_quorum_adapter.py` | parsing real responses, cycle code mapping, request parameters, paging, and layout changes (renamed field, error envelope, row count not matching the total, HTML instead of JSON) |
| `test_normalize_validate.py` | the full column mapping of a real row, type conversion, every reject rule, every flag rule |
| `test_gasday.py` | the 9 a.m. Central gas day boundary |
| `test_load_and_run.py` | the database tests: no duplicates on re-run, update-in-place when a value changes, a full run end to end, bad rows going to the reject file while good rows still load, one failing unit not stopping the run, failures recorded in `run_log` (with the raw file, and for a pipeline that is down), and one log file per run |

Database tests use a separate `criterion_test` database, so they never touch
your data, and are skipped if Postgres isn't running.

Run all the tests (starts Postgres if needed):

```bash
make test
```

Run only the tests that don't need a database:

```bash
make test-unit
```

---

## How would you find out the morning one of these sites changes its layout?

### Find out

A layout change usually shows up in one of three ways. The site errors, the
site returns something different, or the site returns the same shape with
wrong or missing content. Each needs its own check.

1. **Hard failures, already built.** The adapter refuses any response that
   isn't the expected shape and fails the unit loudly with `source format
   changed`. A response fails if:
   - it isn't JSON (for example an HTML login or bot-check page)
   - the `Data`/`Total`/`Errors` envelope is missing
   - any expected field is missing
   - the site reports an error
   - the row count doesn't match the site's own `Total`
   - the cycle code table changed. An unknown cycle is logged as a warning.

   The run exits with code 1 and `run_log` records the error.
2. **Quiet failures, already partly built.** The worst case is a site that
   still returns valid data but the wrong data, for example by ignoring a
   filter. Every row is checked against what was asked for: gas day, cycle,
   direction and pipeline. A spike in rejects is the signal.
3. **Monitoring on `run_log`, which is what I'd add in production.** Alert
   when:
   - any unit has `status = 'failed'`
   - the row count for a pipeline and cycle falls outside its usual range.
     AlaTenn posts 8 receipt and 62 delivery points, so 0 or 300 means
     something changed
   - the reject or flag rate jumps above its baseline
   - a cycle hasn't been posted by its usual time
   - a column that is normally filled goes all null

   Each is a small SQL query on a schedule, sent to Slack or PagerDuty.
4. **A canary run.** A cheap run of one gas day and one cycle a few minutes
   before the main schedule finds problems before the run that matters.

### What I'd do about it

1. **Nothing bad has been loaded.** The broken unit failed inside its own
   transaction, so the table still holds the last good data. Customers see
   old data, not wrong data. Tell them about the delay if it lasts.
2. **Find what changed** from the raw file the failed unit saved (its path is
   in `run_log.raw_file`), which is the exact response that broke parsing. Compare it with the fixtures.
3. **Fix the adapter only.** The normalizer, validation and loader don't
   change. Add the new response as a test fixture and update the
   expectations, so the test suite proves the fix.
4. **Backfill.** Re-run for the missed gas days with `--gas-day`. Re-runs are
   safe, so there's no cleanup. This depends on the site still serving those
   days; Quorum serves past gas days, so it works here. For a site that only
   shows today, the saved raw files are the fallback. A command to re-parse
   them is not built yet, but the adapter's `parse()` takes saved bytes, so it
   is a small addition.

---

## AI usage

This project was built with Claude Code. The transcripts will go in
`ai-history/` (to be exported at submission). Places where I directed the AI
or corrected it:

- **Checking the source before designing.** The AI looked at the live sites
  before planning. That turned up the JSON endpoint behind the Quorum grid and
  the Tallgrass bot check before any code existed.
- **The wrong pipeline.** The AI noticed the "Blue Lake" link shows BBT
  (AlaTenn). We checked the site's pipeline list, and I confirmed with
  Criterion before building.
- **A wrong claim, caught.** The AI first told me that leaving the cycle blank
  returns only the latest cycle. Testing the endpoint showed it returns all
  cycles, and the AI corrected the claim before relying on it.
- **Not trusting green tests.** All tests passed on the first try, so I had
  the AI break the code on purpose. That found the gap in duplicate testing
  described above.
- **Checking against the source.** The data was compared value by value with
  the site through a separate path, not just by checking that the load ran.
