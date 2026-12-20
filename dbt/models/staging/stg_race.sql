{{
    config(
        materialized='view',
        description='One row per race, typed. Cancelled races are KEPT here (status=cancelled) — they are only excluded from the result models.'
    )
}}

-- Racing season: HKJC season opens in September.
-- e.g. race_date 2026-12-09 -> '2026/27'; 2026-03-15 -> '2025/26'.
with race as (
    select * from {{ source('raw', 'race') }}
)

select
    race_id,
    race_date,
    cast(race_no as integer) as race_no,
    venue,
    race_name,
    class,
    cast(distance_m as integer) as distance_m,
    marks,
    going,
    course,
    status,
    case
        when extract(month from race_date) >= 9 then
            cast(extract(year from race_date) as text)
            || '/' ||
            substr(cast(extract(year from race_date) + 1 as text), 3, 2)
        else
            cast(extract(year from race_date) - 1 as text)
            || '/' ||
            substr(cast(extract(year from race_date) as text), 3, 2)
    end as racing_season
from race
