# Criterion data engineer take-home

Scrapes operationally available capacity from natural gas pipeline websites
into one standard Postgres table (`pipeline.flow_raw`), then checks quality,
syncs to Snowflake and exposes the data to an AI tool.

| Part | Status |
| --- | --- |
| 1. Scrape two pipelines into one format | Done. AlaTenn is scraped live for the last 3 gas days and verified against the site. Tallgrass blocks automated access, so it loads downloads saved by hand for a **fixed** window, 12/12–12/14, verified against those files. See [Tallgrass](#tallgrass) |
| 2. Data quality and the AI-written query | In progress. Latest-value query and quality checks done and run on the sample; the AI query review is next. See [Part 2](#part-2-data-quality-on-the-sample) |
| 3. Postgres to Snowflake sync | Done. Incremental export by `load_date`, internal stage + `COPY INTO` staging, a stored procedure that dedupes and merges, and a reconciliation check. Tested live, including a crash partway through. See [Part 3](#part-3-keep-snowflake-in-sync) |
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

`make run` runs both pipelines, every cycle, receipts and deliveries:

| Pipeline | Command | Source | Gas days |
| --- | --- | --- | --- |
| BBT (AlaTenn) | `make run-alatenn` | live site | the last 3 |
| Tallgrass (TIGT) | `make run-tallgrass` | downloads saved in `tallgrass_samples/raw/` | the saved ones: 12/12, 12/13 and 12/14 |

Other options:

```bash
uv run flow-pipeline --help
```

Useful flags include `--gas-day 2026-12-14` (repeatable), `--days N`,
`--pipeline bbt_alatenn` or `--pipeline tallgrass_tigt`, and `--dry-run`, which
fetches and validates but doesn't touch Postgres.

To make CSV copies of the Tallgrass downloads, for opening in a spreadsheet:

```bash
make tallgrass-csv
```

This isn't part of a run: the pipeline reads the original `.txt` files.

To look at the data:

```bash
make psql
```

To sync to Snowflake (Part 3), fill in the `SNOWFLAKE_*` settings in `.env`
(see `.env.example`), then:

```bash
make sync
```

```bash
make reconcile
```

### What a run produces

| Output | Where |
| --- | --- |
| Loaded rows | `pipeline.flow_raw` |
| One row per unit of work, with counts and errors | `pipeline.run_log` |
| Raw response per pipeline, gas day, cycle and direction | `data/raw/<run>/<pipeline>/<gas_day>/<cycle>_<direction>.json` (AlaTenn) or `.txt` (Tallgrass) |
| Rejected rows, with every reason | `data/rejects/rejects_<run>.csv` |
| Flagged rows (loaded, but worth a look) | `data/rejects/flags_<run>.csv` |
| Run log file | `data/logs/run_<run>.log` |

`<run>` is the start time in UTC plus the first 8 characters of the run id,
for example `20261215T215541Z_df5680a1`.

`make run` runs the two pipelines one after the other, because they cover
different gas days (AlaTenn the last 3, Tallgrass the saved ones). So one
`make run` produces two run ids, one per pipeline.

### Sample run in the repo

`data/` is gitignored; one full `make run` is committed with `git add -f`
for review. It was the second run of the day, so it also shows that a re-run
changes nothing:

| Pipeline | Raw files | Rejects | Flags | Log |
| --- | --- | --- | --- | --- |
| AlaTenn, gas days 12/14–12/16 | `data/raw/20261216T172514Z_69d5c80d/` (26 responses, plus 4 empty cycles not yet posted) | `data/rejects/rejects_20261216T172514Z_69d5c80d.csv` | `data/rejects/flags_20261216T172514Z_69d5c80d.csv` | `data/logs/run_20261216T172514Z_69d5c80d.log` |
| Tallgrass, gas days 12/12–12/14 | `data/raw/20261216T172534Z_711f7460/` (30 downloads) | `data/rejects/rejects_20261216T172534Z_711f7460.csv` | `data/rejects/flags_20261216T172534Z_711f7460.csv` | `data/logs/run_20261216T172534Z_711f7460.log` |

The AlaTenn reject file holds two real rejects: location 080012 posted a
scheduled quantity of **−1** for 12/16 (Timely and Evening Delivery).
Negative quantities are rejected, so those two rows are not in the table.
The Tallgrass reject file is empty: every row in the 30 downloads passed.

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
| `nomination_id` | null | Not `ObjectID`. It looked like a stable row id across two requests seconds apart, but a day later the site issues new ones for the same rows, which made every re-run "change" every row. Left null |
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

#### A later cycle that repeats the same numbers is not a duplicate

The exercise defines duplicates as *"running the pipeline twice must not
create duplicate rows"*: the same posting loaded twice. The unique index
above rules that out.

A different case looks like duplication: a pipeline re-posts the same numbers
in a later cycle. Each cycle is still kept as its own row, because a cycle is
the pipeline's answer to "what is scheduled **as of now**?", and "unchanged"
is an answer too.

Example: Tallgrass 12/12 Delivery, Evening vs Intra-Day 1
(`tallgrass_samples/raw/2026-12-12_evening_delivery.txt` and
`..._intraday_1_delivery.txt`). Both files have the same 246 locations.

| Location | Column | Evening | Intra-Day 1 |
| --- | --- | --- | --- |
| 12001 (first row) | cycle / posted | 2 Evening, 12/11 21:10:27 | 3 Intra-Day 1, 12/12 13:16:18 |
| | scheduled (`NET_SCHD_QTY`) | 5213 | 5213 |
| | available (`OPER_AVAIL_CAP_QTY`) | 7787 | 7787 |
| 44619 (line 167) | scheduled | **24908** | **25112** |
| | available | **61692** | **61488** |

245 locations repeat every quantity; only the cycle and post time differ.
Location 44619 was re-scheduled overnight. So `flow_raw` holds two rows for
location 12001 on 12/12 Delivery, one per cycle, each loaded once.

Why keep the repeats:

- Dropping Intra-Day 1 because it "looks the same" would lose the 44619
  change.
- If unchanged rows were skipped, a missing row would mean either "unchanged"
  or "never fetched", and the table couldn't tell which.
- The exercise asks to *"pull every cycle"*.

For readers who only want what changed, the plan is a SQL view over
`flow_raw` that keeps a row only when its quantities differ from the previous
cycle for the same location, gas day and direction. For this pair it would
show one Intra-Day 1 row (44619). Not built yet; tracked in [TODO.md](TODO.md).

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

**Access.** Every automated request to `pipeline.tallgrassenergylp.com` is
blocked by Incapsula bot protection. Plain HTTP gets a bot-check page (even
for `robots.txt`), and an embedded browser gets "Request unsuccessful". I
didn't build anything to get around it: that would mean defeating the site
owner's protection. I've asked Criterion how they want it accessed.

**What runs instead.** In a normal browser, a person saves the Point Capacity
page's **Download** output for each gas day, cycle and direction into
`tallgrass_samples/raw/`, named `<gas day>_<cycle>_<direction>.txt`. The
Tallgrass adapter (`adapters/tallgrass.py`) reads those files where the AlaTenn
adapter calls the website. Everything after that is the shared pipeline,
unchanged: raw copy, normalizing, validation, loading, `run_log`. That's the
"easy to add a pipeline" design working: one adapter file and one config
entry. If Tallgrass grants an approved way in, only `fetch()` changes, because
`parse()` already reads exactly what the Download button returns.

A gas day, cycle and direction with no saved file fails loudly ("no saved
download at …"), and is never treated as "not posted yet".

**Limits of this approach**, stated plainly:

- **Fixed window.** Tallgrass covers only the saved gas days, 12/12 to 12/14,
  not a rolling "last 3 gas days". Every new day has to be saved by hand
  first. That is the price of not getting past the bot protection.
- **Fixtures are downloads, not HTML.** The exercise asks for saved HTML
  responses. For Tallgrass the Download output is the closest thing to a raw
  response we can get, and it's what the adapter parses, so that's what the
  tests use.
- **The saved files are found relative to the source folder**
  (`pipelines.py`, `PROJECT_DIR`). That's right for running from this
  repository. A packaged install would need the folder set in config.

**The saved set.** 12/12 to 12/14, all 5 cycles, both directions: 30 files.
Before loading, I checked every file's contents against its name:

- One download was a duplicate. The file saved as 12/12 Evening Delivery was
  a byte-for-byte copy of 12/13 Evening, with the same gas day and post time.
  It was re-downloaded. The page has to be **retrieved** for a new date
  before **Download**, or it downloads the previous selection.
- Several consecutive cycles post identical numbers, for example 12/13
  Evening and Intra-Day 1. These are **not** duplicates: each has its own
  cycle and post time. The pipeline re-posts unchanged values, and all of
  them are kept.

**What the download looks like**, and what that meant for the adapter:

| Finding | Handling |
| --- | --- |
| Tab-separated text, Windows line endings | Parsed as TSV. `flow-tallgrass-csv` converts copies to CSV for people |
| **`SCHD_QTY` is not the scheduled quantity.** It's mostly 0. Only `OP_CAP_QTY − NET_SCHD_QTY = OPER_AVAIL_CAP_QTY` holds, on every row (`SCHD_QTY` breaks it on 228 of 319 rows) | `scheduled_quantity` ← `NET_SCHD_QTY`. `SCHD_QTY` is kept in the reject/flag record for reference. A test fails if this is switched back |
| No direction column. Direction is the page's radio button | Taken from the request and file name. 15 locations appear in both directions, so direction stays part of the key |
| Cycles spelled "Intra-Day 1" | The shared cycle mapping ignores hyphens, so it matches Quorum's "Intraday 1" |
| Gas day as `12/12/2026 12:00:00 AM`, post date and time in two columns | Parsed by the shared normalizer |
| Location IDs with letters (`25078V`) | Kept as text |

**Tallgrass column mapping** (only where it differs from AlaTenn):

| `flow_raw` column | From | Notes |
| --- | --- | --- |
| `tsp`, `tsp_name` | `TSP_DUNS_NO`, `TSP_NM` | 828257431 |
| `tsp_short` | config: `TIG` | My choice; TIGT doesn't fit 3 characters |
| `design_capacity` | `CAP_QTY` | Shown as "Design Capacity" on the page |
| `operating_capacity` | `OP_CAP_QTY` | |
| `scheduled_quantity` | `NET_SCHD_QTY` | See above |
| `operationally_available` | `OPER_AVAIL_CAP_QTY` | |
| `unsubscribed_capacity` | `UNSUB_QTY` | AlaTenn doesn't publish this |
| `loc_segment` | `LOC_GRP_ID` | Shown as "Loc Segment" on the page |
| `bidirectional` | `BI_DI` | `Y`/`N` |
| `post_date`, `post_time` | `POST_DT`, `POST_TM` | |
| `loc_qti` | from direction | `RPQ`/`DPQ`, the page's radio button labels |
| `it_desc` | `IT_IND` | `Y`/`N` as posted (AlaTenn posts `Yes`/`No`) |
| `eff_gas_day_time`, `end_eff_gas_day`, `meas_basis_desc` | null | Not in the download |

**Flags.** 68 locations post operating capacity above design capacity, often
by 1–2% (35,000 vs 34,440). That's 204 flagged rows per cycle. They are
real postings, so they're loaded and listed in the flags file.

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
3. **Tallgrass against its files.** Loading the 30 saved files gave 4,785
   rows. I compared them with the files, read with plain CSV parsing that
   doesn't use the adapter: 4,785 vs 4,785, 0 missing, 0 extra, 0 mismatches
   in design, operating, scheduled, available and unsubscribed capacity,
   location name, or post date and time. A re-run loaded 0 and left 4,785
   unchanged.
4. **Testing the tests.** I broke the code on purpose to make sure the tests
   would notice:
   - Inverting the change check in the upsert made 4 tests fail.
   - Removing the check for duplicates within one response made **no** test
     fail. I added `test_duplicate_row_in_one_response_is_rejected_not_loaded_twice`,
     which now catches it.
   - Mapping Tallgrass scheduled quantity to `SCHD_QTY` made
     `test_scheduled_quantity_is_the_net_scheduled_column` fail.

### Tests

There are 68 tests. All run against real responses saved from the sites in
`tests/fixtures/quorum/` and `tests/fixtures/tallgrass/`, so they never touch
the live sites.

| File | Covers |
| --- | --- |
| `test_quorum_adapter.py` | parsing real responses, cycle code mapping, request parameters, paging, and layout changes (renamed field, error envelope, row count not matching the total, HTML instead of JSON) |
| `test_normalize_validate.py` | the full column mapping of a real row, type conversion, every reject rule, every flag rule |
| `test_tallgrass_adapter.py` | parsing real downloads (known values for one location), `NET_SCHD_QTY` as scheduled quantity, direction from the request, a missing saved file, a renamed column, a row with more cells than the header, an HTML page saved by mistake, the full `flow_raw` mapping, "Intra-Day" spelling, and a full run into the database twice |
| `test_tallgrass_to_csv.py` | the CSV keeps every cell (including names with commas), a whole folder converts, and a file that isn't a download, or has a row with extra cells, is refused |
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

## Part 2: Data quality on the sample

The sample (`sql/part2/sample_flow_records.sql`, 15 rows of Blue Lake Gas
Storage for gas days 2022-12-27 and 12-28) loads into its own database,
`criterion_part2`, so it never mixes with the scraped data. That database has
the same `flow_raw` table but **no unique natural-key index**, so duplicates
can load and the checks can find them.

```bash
make part2-load
```

```bash
make psql-part2
```

Then, inside psql:

```
\i sql/part2/01_latest_value.sql
\i sql/part2/02_quality_checks.sql
```

### What the sample looks like

Profiling it first changed how both queries are written:

- **Direction isn't in `flow_id`.** Every row has `flow_id = 3`, `flow_short
  = 'BD'` (a bidirectional location). Receipt vs delivery is in `loc_qti`
  (`RPQ` / `DPQ`); `loc_purp_desc` ("Receipt Location" / "Delivery
  Location") and the direction digit in `nomination_id` agree on all 15 rows.
  Anything that groups by `flow_id`, or by location alone, merges the two
  directions.
- **Cycle ids follow the posting order:** 1 TIM, 2 EVE, 3 ID1, 4 ID2, 5 ID3,
  and 0 is the Criterion Estimate. `cycle_id`, `cycle_num` and `cycle_desc`
  agree on every row.
- **The estimate was loaded after a real cycle.** The 12/28 estimate has
  `load_date` 12/27 20:53, later than 12/28 Timely (18:10). "Latest" by load
  time would wrongly pick the estimate.

### Task 1: latest value (`sql/part2/01_latest_value.sql`)

One row per pipeline, location, direction and gas day, chosen by
`ROW_NUMBER()` in this order: any pipeline cycle before an estimate, then the
latest cycle, then the latest post and load time (and `flow_uuid`, so ties
are deterministic).

| Gas day | Direction | Picked | Scheduled | Available |
| --- | --- | --- | --- | --- |
| 2022-12-27 | Delivery | ID3 | 520,417 | 479,583 |
| 2022-12-27 | Receipt | ID3 | 0 | 1,000,000 |
| 2022-12-28 | Delivery | ID1 | 312,328 | 687,672 |
| 2022-12-28 | Receipt | ID1 | 0 | 1,000,000 |

The 12/28 estimate isn't used, because Timely, Evening and ID1 were posted
that day. The estimate rule was checked with temporary rows in a rolled-back
transaction: a day with only an estimate returns the estimate, and a day
with Timely plus a later-loaded estimate returns Timely.

### Task 2: quality checks (`sql/part2/02_quality_checks.sql`)

The file lists every finding (check, severity, where, detail) and then a
summary with a count per check, including checks that found nothing. It only
reads the table.

| Check | What it flags |
| --- | --- |
| `oa_not_oc_minus_sq` | `operationally_available` ≠ `operating_capacity − scheduled_quantity` (beyond 0.5 of float noise) |
| `sq_greater_than_oc` | `scheduled_quantity` > `operating_capacity` |
| `duplicate_nomination_id` | every row whose `nomination_id` appears more than once |
| `duplicate_posting` | two rows for the same pipeline, location, direction, gas day and cycle, even with different nomination ids |
| `missing_key_value` | an empty pipeline, location, gas day, cycle, direction, nomination id or quantity, naming each missing column |
| `missing_cap_type_desc` | how many rows have no `cap_type_desc` (part of our loader's natural key) |
| `missing_cycle` | a location/direction/gas day without one of the five cycles. **Error** if a later cycle was posted that day (it was skipped or lost); **warning** if none was (probably not posted yet when the data was taken) |
| `missing_direction` | a location that posts both directions has none for one of them on a gas day |
| `missing_gas_day` | a whole gas day missing between a location's first and last day |

### What the checks found

| Check | Result |
| --- | --- |
| `operationally_available` ≠ OC − SQ | **none**: all 15 rows add up exactly |
| scheduled > operating capacity | **none** |
| duplicate `nomination_id` | **none**: 15 rows, 15 distinct ids |
| duplicate postings | **none** |
| missing key values | **none** |
| `cap_type_desc` | **empty on all 15 rows** (warning) |
| missing cycles | **3 errors, 4 warnings** (below) |
| missing directions / gas days | **none** |

The missing cycles:

- **12/27 has no Timely cycle in either direction** (error). ID1–ID3 were
  posted that day, so Timely was skipped by the pipeline or lost by the
  scraper.
- **12/27 Evening has a receipt row but no delivery row** (error). Receipt is
  there, so the cycle was posted; the delivery row is missing.
- **12/28 ID2 and ID3 are missing in both directions** (warnings). The last
  row was loaded at 11:35 on 12/28, before ID2 normally posts, so these most
  likely weren't posted yet.

What it means for a customer: the latest-value query still gives the right
answer for both days, because the cycles it picks (12/27 ID3, 12/28 ID1)
exist. A query asking for 12/27 Timely or 12/27 Evening delivery, though,
gets nothing, and should say "not posted" rather than show zero.

Three checks finding nothing on the sample isn't evidence that they work, so
each one was proven with planted rows in a transaction that was rolled back:
an OA off by 1,000, a schedule over capacity, an exact copy of a row (caught
by both duplicate checks), a row with no direction and no OA, and a second
location with a missing direction and a missing gas day. Each check fired on
exactly its planted row, and the sample was back to 15 rows afterwards.

---

## Part 3: Keep Snowflake in sync

```
Postgres flow_raw ──export──► data/sync/<id>/flow_raw.csv.gz ──PUT──► @FLOW_STAGE/<id>/
                                                                          │ COPY INTO
                                                                          ▼
                   FLOW_RAW (production) ◄──CALL MERGE_FLOW_RAW()── FLOW_RAW_STAGING
```

| Piece | Where |
| --- | --- |
| Export, PUT, COPY, merge call | `src/flow_pipeline/sync/` (`make sync`, `flow-sync`) |
| Stage, tables, merge procedure | `sql/snowflake/001_setup.sql`, applied by every sync (safe to re-run) |
| Reconciliation | `src/flow_pipeline/sync/reconcile.py` (`make reconcile`) |
| Tests | `tests/test_sync.py` |

Connection settings come from `.env`. The sync signs in with a key pair
(`SNOWFLAKE_PRIVATE_KEY_PATH`); the private key lives outside the repo. Note
that `SNOWFLAKE_USER` is the user's **login name**, which for an account
created through Google sign-in is the email, not the short user name.

### What has been sent: the watermark

`load_date` in Postgres changes only when a row is inserted or its values
really change (Part 1's upsert makes sure of that). Snowflake's production
table keeps that `load_date` per row, so:

- **watermark** = `MAX(LOAD_DATE)` in Snowflake's `FLOW_RAW`
- **export** = Postgres rows with `load_date > watermark − 15 minutes`

The watermark is read from the production table itself rather than kept in a
separate state table. It moves only when a merge commits, so it can never
claim something was sent that wasn't.

The 15-minute overlap covers a loader transaction that started before the
last export but committed after it: its rows carry a `load_date` from when it
started, just under the watermark. Re-sending a few rows costs nothing,
because the merge leaves unchanged rows alone. The trade-off: right after a
burst of loading, every row from the last 15 minutes is re-sent on each sync
until newer rows arrive. Here that meant one re-run re-sent all 5,761 rows
(they were all loaded within 15 minutes) and changed none.

### Merge rules (`MERGE_FLOW_RAW`)

1. **Dedupe staging:** one row per natural key (tsp, gas day, cycle,
   location, direction, capacity type), keeping the highest `LOAD_DATE`, then
   the most recently staged.
2. **Update only on a real change:** `ROW_HASH` is a hash of every value
   column. A production row is updated only when the hash differs.
   Provenance columns (`scrape_date`, `file_name`) and `load_date` are left
   out, matching Postgres's own "changed" rule.
3. **Insert** keys production doesn't have.

Keys match with `EQUAL_NULL`, so a NULL in a key column matches like
Postgres's `NULLS NOT DISTINCT` index. The merge, the staging cleanup and the
`SYNC_LOG` row run in one transaction. Snowflake commits DDL implicitly, so
the procedure builds its temporary snapshot tables before the transaction
starts.

### Safe to re-run after a failure

| Crash after | State | Next run |
| --- | --- | --- |
| export | a local file, nothing in Snowflake | exports again from the same watermark |
| PUT | file in the stage, not loaded | exports and loads a new batch; the orphan file stays in the stage (cleanup is manual) |
| COPY | rows in staging, production untouched, watermark unchanged | exports the same rows again; the merge dedupes old and new staging rows together, then removes both batches' files |
| merge | rolled back as a whole | same as above |

`COPY INTO` uses `ON_ERROR = ABORT_STATEMENT`, so a batch never half-loads,
and the sync checks that COPY loaded exactly as many rows as were exported.
One sync should run at a time; a scheduler would hold a lock.

### Reconciliation

`make reconcile` compares, per tsp and gas day, the row count and the totals
of design, operating, scheduled and available capacity. It also checks that
Snowflake has no duplicate natural keys and that staging is empty. It prints
`RECONCILED` (exit 0) or every difference (exit 1).

### How I verified Part 3

All against the live Snowflake trial:

1. **First sync:** 5,761 rows exported and inserted; reconciliation matched on
   all 6 pipeline/gas-day groups.
2. **Re-run with no changes:** 0 inserted, 0 updated.
3. **New data:** a fresh AlaTenn run added 12/17–12/18 and the 12/16 cycles
   posted since. The sync was stopped on purpose after COPY
   (`flow-sync --stop-after copy`). Reconciliation then reported the missing
   days, the 12/16 differences and 6,320 rows waiting in staging. A plain
   re-run found the leftovers plus a fresh export (12,640 staged), deduped
   them to 6,320, inserted the 559 new rows, and reconciled.
4. **Latest version wins:** one Postgres row was changed to +100 and synced
   with a crash after COPY, then changed to +200 and synced normally. Staging
   held both versions; production got +200, counted as 1 update. The row was
   then restored and synced back.
5. **Stage cleanup:** after a crash and a re-run, no files are left in the
   stage and staging is empty.

### What happens when a row is deleted in Postgres?

Nothing, today. A deleted row has no `load_date` to export, so Snowflake
keeps it. The reconciliation would catch it, because counts and totals for
that gas day no longer match.

How Snowflake should handle it depends on why rows get deleted. Here, rows
are only deleted to correct mistakes (Part 1 never deletes), so Snowflake
should delete them too, but in a way the sync can see:

- **Preferred: soft delete in Postgres.** Add `deleted_at` and set it instead
  of deleting, bumping `load_date`. The row then syncs like any change, and
  the merge either deletes it in Snowflake or keeps it flagged for audit.
  Customers' queries filter `deleted_at IS NULL`.
- **If hard deletes must stay:** a trigger writes the deleted key to a
  `flow_raw_deletes` table with a timestamp, and the sync sends those keys
  too. The merge adds `WHEN MATCHED AND s.is_delete THEN DELETE`.
- **Safety net either way:** a periodic key reconciliation, comparing the set
  of natural keys per gas day on both sides and removing the extras in
  Snowflake.

### What would change at 500 million rows?

- **Export:** a single gzip file is too big. Write many files of about
  100–250 MB compressed in parallel (`COPY ... TO STDOUT` per gas-day range),
  so `COPY INTO` loads them in parallel. Use an index on `load_date` (already
  there), and consider partitioning `flow_raw` by gas day.
- **Capture changes from the log, not a timestamp:** logical replication or
  Debezium into Kafka/Snowpipe Streaming removes the overlap window and
  catches deletes for free.
- **Merge:** cluster `FLOW_RAW` on `EFF_GAS_DAY` (and `TSP`), and limit the
  merge to the gas days present in the batch, so Snowflake prunes
  micro-partitions instead of scanning 500M rows. Match keys with `=` (keys
  are never NULL after validation) so the join can prune; `EQUAL_NULL`
  prevents that.
- **Hash:** store `ROW_HASH` so it isn't recomputed for production rows
  (already done). At this size consider `SHA2` over the 64-bit `HASH` to make
  collisions negligible.
- **Reconciliation:** compare per gas day only for recent days on every run,
  and do the full history weekly. Totals per partition, then drill into a
  mismatched day by location.
- **Operations:** a bigger warehouse for the merge, a scheduler with retries
  and a lock, and alerts on reconciliation failures.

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
- **Not working around bot protection.** When Tallgrass blocked every
  automated request, the AI stopped rather than build something to get past
  it. We switched to downloads saved by hand.
- **Checking downloads by their contents.** The AI read the gas day and cycle
  inside each saved file instead of trusting file names. That caught a
  download saved under the wrong day. When I asked about duplicates across
  files, it compared the numbers too, and showed that identical cycles were
  genuine re-postings, not copies.
- **The column name that lies.** The AI checked which scheduled column made
  the numbers add up before mapping it. `NET_SCHD_QTY` does on every row;
  `SCHD_QTY`, the obvious name, doesn't on 228 of 319.
- **A wrong assumption, caught by a re-run a day later.** The AI mapped
  Quorum's `ObjectID` to `nomination_id` after checking it was stable across
  two requests seconds apart. Re-running the next day updated every 12/14 row
  even though no value had changed. Comparing yesterday's and today's raw
  files showed only `ObjectID` differed. It's no longer stored, and a test
  covers it. Left in, every row would have re-synced to Snowflake every day.
- **Snowflake login name.** The first key-pair login failed with "JWT token
  is invalid". The key fingerprint matched, so the AI looked at who was
  logging in: accounts created through Google sign-in have a `LOGIN_NAME`
  (the email) that differs from `NAME`. Using the login name fixed it.
- **Testing the failure paths for real.** The sync has a `--stop-after`
  option used only to crash it on purpose after export, PUT or COPY. Running
  it showed the recovery works, and also that a crashed run's staged file
  was never removed; the merge now cleans up every batch it covers.
- **Two AI mistakes in one conversion script.** A too-greedy file-name pattern
  made the first TXT→CSV conversion write nothing. Its "every file matches"
  check still passed, because it compared zero files. Both were caught; the
  check now requires the expected file count.
