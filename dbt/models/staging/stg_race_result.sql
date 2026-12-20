{{
    config(
        materialized='view',
        description='One row per horse per race. Withdrawn horses are KEPT (status=withdrawn, finish_position NULL). Cancelled races are excluded via the join to stg_race — a cancelled race has no result rows, and this makes that explicit.'
    )
}}

with result as (
    select * from {{ source('raw', 'race_result') }}
),

race as (
    select race_id, race_date, race_no, venue, status as race_status, racing_season
    from {{ ref('stg_race') }}
)

select
    r.race_id,
    race.race_date,
    race.race_no,
    race.venue,
    race.racing_season,
    r.horse_id,
    r.horse_name,
    r.horse_source_ref,
    cast(r.horse_no as integer) as horse_no,
    -- Raw text kept verbatim for traceability; numeric position derived below.
    r.finish_position as finish_position_raw,
    -- '1 平頭馬' -> 1, '12 平頭馬' -> 12, 'WV' / '---' / NULL -> NULL.
    -- regexp_replace strips everything from the first non-digit onwards.
    cast(
        nullif(regexp_replace(coalesce(r.finish_position, ''), '[^0-9].*$', ''), '')
        as integer
    ) as finish_position,
    coalesce((r.finish_position like '%平頭馬%'), false) as is_dead_heat,
    r.status,
    (r.status = 'withdrawn') as is_withdrawn,
    r.jockey_id,
    r.jockey_name,
    r.trainer_id,
    r.trainer_name,
    cast(r.actual_weight as integer) as actual_weight,
    cast(r.horse_weight as integer) as horse_weight,
    cast(r.draw as integer) as draw,
    r.lbw,
    r.running_position_raw,
    r.finish_time_raw,
    -- '1:10.48' -> 70.48; '---' / NULL -> NULL.
    case
        when r.finish_time_raw like '%:%' then
            cast(split_part(r.finish_time_raw, ':', 1) as double precision) * 60
            + cast(split_part(r.finish_time_raw, ':', 2) as double precision)
        else null
    end as finish_time_seconds,
    r.win_odds_raw,
    -- '7.7' -> 7.7; '---' -> NULL (never 0 — 0 is not an odds value).
    case
        when r.win_odds_raw ~ '^[0-9]+(\.[0-9]+)?$' then cast(r.win_odds_raw as numeric)
        else null
    end as win_odds,
    -- Winner / placed flags use the NUMERIC position, so a dead-heat 1st
    -- counts as a winner for both horses, and a dead-heat 3rd as placed.
    coalesce((cast(nullif(regexp_replace(coalesce(r.finish_position, ''), '[^0-9].*$', ''), '') as integer) = 1), false) as is_winner,
    coalesce((cast(nullif(regexp_replace(coalesce(r.finish_position, ''), '[^0-9].*$', ''), '') as integer) <= 3), false) as is_placed
from result as r
inner join race
    on race.race_id = r.race_id
where race.race_status = 'completed'
