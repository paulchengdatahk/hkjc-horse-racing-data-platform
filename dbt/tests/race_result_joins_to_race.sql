-- Custom test: every race_result row must join to a race row.
-- Returns rows that FAIL the test (a passing test returns 0 rows).
-- Cancelled races are excluded from stg_race_result by construction, so any
-- orphan here is a genuine referential-integrity failure, not a cancelled race.

select
    r.race_id,
    r.horse_id
from {{ ref('stg_race_result') }} as r
left join {{ ref('stg_race') }} as race
    on race.race_id = r.race_id
where race.race_id is null
