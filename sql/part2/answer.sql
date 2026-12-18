
-- 1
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