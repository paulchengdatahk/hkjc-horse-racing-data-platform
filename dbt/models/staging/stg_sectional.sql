{{
    config(
        materialized='view',
        description='One row per horse per race, sectional times in seconds. Short races legitimately have NULL later sections (e.g. 1200m has no section 4-6).'
    )
}}

select
    race_id,
    race_date,
    cast(race_no as integer) as race_no,
    horse_id,
    horse_name,
    cast(horse_no as integer) as horse_no,
    finishing_order as finishing_order_raw,
    cast(
        nullif(regexp_replace(coalesce(finishing_order, ''), '[^0-9].*$', ''), '')
        as integer
    ) as finishing_order,
    finish_time_raw,
    case
        when finish_time_raw like '%:%' then
            cast(split_part(finish_time_raw, ':', 1) as double precision) * 60
            + cast(split_part(finish_time_raw, ':', 2) as double precision)
        else null
    end as finish_time_seconds,
    cast(section_1_sec as numeric) as section_1_sec,
    cast(section_2_sec as numeric) as section_2_sec,
    cast(section_3_sec as numeric) as section_3_sec,
    cast(section_4_sec as numeric) as section_4_sec,
    cast(section_5_sec as numeric) as section_5_sec,
    cast(section_6_sec as numeric) as section_6_sec
from {{ source('raw', 'sectional_result') }}
