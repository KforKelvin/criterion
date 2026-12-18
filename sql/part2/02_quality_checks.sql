-- Part 2, task 2: data quality checks on pipeline.flow_raw.
--
-- Run against the sample:  make psql-part2, then \i sql/part2/02_quality_checks.sql
--
-- Output: every finding as one row (check, severity, where, detail), followed by
-- a summary with a count for every check, including the ones that found
-- nothing. The findings are collected in a temporary view, so this file only
-- reads the table.
--
-- Direction comes from loc_qti (RPQ = receipt, DPQ = delivery), not flow_id:
-- in this data flow_id is 3 ("BD", bidirectional location) on every row.
-- Cycle order is Timely(1), Evening(2), ID1(3), ID2(4), ID3(5);
-- cycle_id 0 is a Criterion Estimate, not a pipeline posting.
--
-- Severity:
--   error    the data is wrong or incomplete and would mislead a customer
--   warning  odd, or explainable by timing (a cycle not posted yet)

CREATE OR REPLACE TEMP VIEW quality_findings AS
WITH base AS (
    SELECT
        f.*,
        CASE f.loc_qti WHEN 'RPQ' THEN 'Receipt' WHEN 'DPQ' THEN 'Delivery' END AS direction
    FROM pipeline.flow_raw f
),

-- 1. operationally_available should equal operating_capacity - scheduled_quantity.
--    Quantities are whole dekatherms; 0.5 allows for float noise only. Rows with
--    a NULL in any of the three are reported by check 4 instead.
oa_mismatch AS (
    SELECT 'oa_not_oc_minus_sq'::text AS check_name, 'error'::text AS severity,
           tsp, loc, direction, eff_gas_day, cycle_desc, nomination_id,
           format('operationally_available %s, but operating_capacity %s - scheduled_quantity %s = %s (off by %s)',
                  operationally_available, operating_capacity, scheduled_quantity,
                  operating_capacity - scheduled_quantity,
                  operationally_available - (operating_capacity - scheduled_quantity)) AS detail
    FROM base
    WHERE abs(operationally_available - (operating_capacity - scheduled_quantity)) > 0.5
),

-- 2. Scheduled above operating capacity.
sq_over_oc AS (
    SELECT 'sq_greater_than_oc', 'error',
           tsp, loc, direction, eff_gas_day, cycle_desc, nomination_id,
           format('scheduled_quantity %s > operating_capacity %s (by %s)',
                  scheduled_quantity, operating_capacity, scheduled_quantity - operating_capacity)
    FROM base
    WHERE scheduled_quantity > operating_capacity
),

-- 3a. Duplicate nomination_id: every row of a duplicated id is listed.
dup_nomination AS (
    SELECT 'duplicate_nomination_id', 'error',
           tsp, loc, direction, eff_gas_day, cycle_desc, nomination_id,
           format('nomination_id appears %s times', n)
    FROM (SELECT b.*, count(*) OVER (PARTITION BY nomination_id) AS n FROM base b
          WHERE nomination_id IS NOT NULL) d
    WHERE n > 1
),

-- 3b. The same posting twice under different nomination_ids: same pipeline,
--     location, direction, gas day and cycle. 3a can't see these.
dup_posting AS (
    SELECT 'duplicate_posting', 'error',
           tsp, loc, direction, eff_gas_day, cycle_desc, nomination_id,
           format('%s rows for this location, direction, gas day and cycle', n)
    FROM (SELECT b.*, count(*) OVER (PARTITION BY tsp, loc, direction, eff_gas_day, cycle_id) AS n
          FROM base b) d
    WHERE n > 1
),

-- 4a. Missing values in key columns: what identifies a posting (pipeline,
--     location, gas day, cycle, direction, nomination id) and the three
--     quantities a customer reads. One finding per row, naming every empty column.
missing_key AS (
    SELECT 'missing_key_value', 'error',
           tsp, loc, direction, eff_gas_day, cycle_desc, nomination_id,
           'missing: ' || array_to_string(ARRAY[
               CASE WHEN tsp IS NULL OR btrim(tsp) = '' THEN 'tsp' END,
               CASE WHEN loc IS NULL OR btrim(loc) = '' THEN 'loc' END,
               CASE WHEN eff_gas_day IS NULL THEN 'eff_gas_day' END,
               CASE WHEN cycle_id IS NULL THEN 'cycle_id' END,
               CASE WHEN cycle_desc IS NULL OR btrim(cycle_desc) = '' THEN 'cycle_desc' END,
               CASE WHEN direction IS NULL THEN 'direction (loc_qti is ' || coalesce(quote_literal(loc_qti), 'NULL') || ')' END,
               CASE WHEN nomination_id IS NULL OR btrim(nomination_id) = '' THEN 'nomination_id' END,
               CASE WHEN operating_capacity IS NULL THEN 'operating_capacity' END,
               CASE WHEN scheduled_quantity IS NULL THEN 'scheduled_quantity' END,
               CASE WHEN operationally_available IS NULL THEN 'operationally_available' END
           ], ', ')
    FROM base
    WHERE tsp IS NULL OR btrim(tsp) = '' OR loc IS NULL OR btrim(loc) = ''
       OR eff_gas_day IS NULL OR cycle_id IS NULL OR cycle_desc IS NULL OR btrim(cycle_desc) = ''
       OR direction IS NULL OR nomination_id IS NULL OR btrim(nomination_id) = ''
       OR operating_capacity IS NULL OR scheduled_quantity IS NULL OR operationally_available IS NULL
),

-- 4b. cap_type_desc is part of the table's natural key in our Part 1 loader
--     but is empty on every sample row. Reported once per column, not per row.
missing_cap_type AS (
    SELECT 'missing_cap_type_desc', 'warning',
           min(tsp), NULL::varchar, NULL::text, NULL::date, NULL::varchar, NULL::varchar,
           format('cap_type_desc is empty on %s of %s rows', count(*) FILTER (WHERE cap_type_desc IS NULL OR btrim(cap_type_desc) = ''), count(*))
    FROM base
    HAVING count(*) FILTER (WHERE cap_type_desc IS NULL OR btrim(cap_type_desc) = '') > 0
),

-- 4c. Gas days missing a cycle. For every location and direction seen on a gas
--     day, each of the five pipeline cycles should be there.
--       error:   a later cycle was posted for that pipeline and day, so this
--                one was skipped or lost
--       warning: no later cycle exists yet; probably just not posted at the
--                time of the snapshot
expected_cycles AS (
    SELECT c.cycle_id, c.cycle_desc
    FROM (VALUES (1, 'TIM'), (2, 'EVE'), (3, 'ID1'), (4, 'ID2'), (5, 'ID3')) AS c(cycle_id, cycle_desc)
),
loc_days AS (
    SELECT DISTINCT tsp, loc, direction, eff_gas_day FROM base
    WHERE direction IS NOT NULL AND eff_gas_day IS NOT NULL
),
latest_cycle_per_day AS (
    SELECT tsp, eff_gas_day, max(cycle_id) AS max_cycle
    FROM base WHERE cycle_id > 0 GROUP BY tsp, eff_gas_day
),
missing_cycle AS (
    SELECT 'missing_cycle',
           CASE WHEN e.cycle_id < coalesce(l.max_cycle, 0) THEN 'error' ELSE 'warning' END,
           d.tsp, d.loc, d.direction, d.eff_gas_day, e.cycle_desc::varchar, NULL::varchar,
           CASE WHEN e.cycle_id < coalesce(l.max_cycle, 0)
                THEN format('no %s posting, but a later cycle (%s) was posted that day', e.cycle_desc,
                            (SELECT x.cycle_desc FROM expected_cycles x WHERE x.cycle_id = l.max_cycle))
                ELSE format('no %s posting yet; latest cycle posted that day is %s', e.cycle_desc,
                            coalesce((SELECT x.cycle_desc FROM expected_cycles x WHERE x.cycle_id = l.max_cycle), 'none'))
           END
    FROM loc_days d
    CROSS JOIN expected_cycles e
    LEFT JOIN latest_cycle_per_day l ON l.tsp = d.tsp AND l.eff_gas_day = d.eff_gas_day
    WHERE NOT EXISTS (
        SELECT 1 FROM base b
        WHERE b.tsp = d.tsp AND b.loc = d.loc AND b.direction = d.direction
          AND b.eff_gas_day = d.eff_gas_day AND b.cycle_id = e.cycle_id
    )
),

-- 4d. Gas days missing a direction: a location that posts both receipt and
--     delivery somewhere in the data should have both on every gas day.
loc_directions AS (
    SELECT DISTINCT tsp, loc, direction FROM base WHERE direction IS NOT NULL
),
loc_gas_days AS (
    SELECT DISTINCT tsp, loc, eff_gas_day FROM base WHERE eff_gas_day IS NOT NULL
),
missing_direction AS (
    SELECT 'missing_direction', 'error',
           g.tsp, g.loc, ld.direction, g.eff_gas_day, NULL::varchar, NULL::varchar,
           format('no %s rows for this gas day in any cycle', ld.direction)
    FROM loc_gas_days g
    JOIN loc_directions ld ON ld.tsp = g.tsp AND ld.loc = g.loc
    WHERE NOT EXISTS (
        SELECT 1 FROM base b
        WHERE b.tsp = g.tsp AND b.loc = g.loc AND b.eff_gas_day = g.eff_gas_day
          AND b.direction = ld.direction
    )
),

-- 4e. Whole gas days missing between a location's first and last gas day.
missing_gas_day AS (
    SELECT 'missing_gas_day', 'error',
           r.tsp, r.loc, NULL::text, d::date, NULL::varchar, NULL::varchar,
           'no rows at all for this gas day'
    FROM (SELECT tsp, loc, min(eff_gas_day) AS first_day, max(eff_gas_day) AS last_day
          FROM base GROUP BY tsp, loc) r
    CROSS JOIN LATERAL generate_series(r.first_day, r.last_day, interval '1 day') AS d
    WHERE NOT EXISTS (
        SELECT 1 FROM base b WHERE b.tsp = r.tsp AND b.loc = r.loc AND b.eff_gas_day = d::date
    )
)

SELECT * FROM oa_mismatch
UNION ALL SELECT * FROM sq_over_oc
UNION ALL SELECT * FROM dup_nomination
UNION ALL SELECT * FROM dup_posting
UNION ALL SELECT * FROM missing_key
UNION ALL SELECT * FROM missing_cap_type
UNION ALL SELECT * FROM missing_cycle
UNION ALL SELECT * FROM missing_direction
UNION ALL SELECT * FROM missing_gas_day;


-- Every finding.
SELECT check_name, severity, eff_gas_day, loc, direction, cycle_desc, nomination_id, detail
FROM quality_findings
ORDER BY check_name, eff_gas_day, loc, direction, cycle_desc, nomination_id;

-- One line per check, including the checks that found nothing.
SELECT c.check_name,
       count(f.check_name)                                   AS findings,
       count(f.check_name) FILTER (WHERE f.severity = 'error')   AS errors,
       count(f.check_name) FILTER (WHERE f.severity = 'warning') AS warnings
FROM (VALUES (1, 'oa_not_oc_minus_sq'), (2, 'sq_greater_than_oc'), (3, 'duplicate_nomination_id'),
             (4, 'duplicate_posting'), (5, 'missing_key_value'), (6, 'missing_cap_type_desc'),
             (7, 'missing_cycle'), (8, 'missing_direction'), (9, 'missing_gas_day')) AS c(n, check_name)
LEFT JOIN quality_findings f ON f.check_name = c.check_name
GROUP BY c.n, c.check_name
ORDER BY c.n;
