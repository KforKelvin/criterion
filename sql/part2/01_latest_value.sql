-- Part 2, task 1: the latest posted value for each location, direction and gas day.
-- A Criterion Estimate (cycle_id = 0) is used only when no pipeline cycle was
-- posted for that location, direction and gas day.
--
-- Run against the sample:  make psql-part2, then \i sql/part2/01_latest_value.sql
--
-- Three things in the sample data shape this query:
--
-- 1. Direction is NOT in flow_id. Every sample row has flow_id = 3 / flow_short
--    'BD' (bidirectional location). Receipt vs delivery is in loc_qti
--    (RPQ = receipt point quantity, DPQ = delivery point quantity), and
--    loc_purp_desc agrees on every row. Grouping by flow_id would merge the
--    receipt and delivery postings of the same location into one.
--
-- 2. "Latest" means the latest cycle, not the latest load. The 12/28 estimate
--    was loaded at 20:53 on 12/27, after the Timely cycle (18:10), so ordering
--    by load_date or post time would pick the estimate over a real posting.
--    Cycles run Timely, Evening, ID1, ID2, ID3, which in this data are
--    cycle_id 1-5 in that order (checked: cycle_id, cycle_num and cycle_desc
--    agree on every row).
--
-- 3. The estimate is cycle_id 0, so it already sorts below every real cycle.
--    The query still ranks it explicitly (is_estimate first in the ORDER BY)
--    so the rule doesn't depend on that numbering.
--
-- Ties inside one cycle (two postings of the same cycle, e.g. a re-post) go to
-- the most recently posted, then loaded, row; flow_uuid makes the pick
-- deterministic if everything else is equal.

WITH postings AS (
    SELECT
        f.*,
        CASE f.loc_qti
            WHEN 'RPQ' THEN 'Receipt'
            WHEN 'DPQ' THEN 'Delivery'
        END                       AS direction,
        (f.cycle_id = 0)          AS is_estimate
    FROM pipeline.flow_raw f
),
ranked AS (
    SELECT
        p.*,
        ROW_NUMBER() OVER (
            PARTITION BY p.tsp, p.loc, p.direction, p.eff_gas_day
            ORDER BY
                p.is_estimate ASC,            -- any pipeline cycle beats an estimate
                p.cycle_id    DESC,           -- later cycle wins: ID3 > ID2 > ID1 > EVE > TIM
                p.post_date   DESC NULLS LAST,
                p.post_time   DESC NULLS LAST,
                p.load_date   DESC NULLS LAST,
                p.flow_uuid
        ) AS rn
    FROM postings p
)
SELECT
    tsp,
    tsp_name,
    loc,
    loc_name,
    direction,
    eff_gas_day,
    cycle_id,
    cycle_desc,
    is_estimate,
    post_date,
    design_capacity,
    operating_capacity,
    scheduled_quantity,
    operationally_available,
    nomination_id
FROM ranked
WHERE rn = 1
ORDER BY tsp, loc, eff_gas_day, direction;
