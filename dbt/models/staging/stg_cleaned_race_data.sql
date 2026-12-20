{{
    config(
        materialized='view',
        description='Cleaned race data — the dbt replacement for transformer_function DATA_CLEANSING SQL. One row per horse per race: race_result joined to race, sectional times and horse info. Sectional and horse_info are LEFT joins: a missing sectional file or a horse not yet crawled must never drop a race result row.'
    )
}}

with result as (
    select * from {{ ref('stg_race_result') }}
),

race as (
    select * from {{ ref('stg_race') }}
),

sectional as (
    select * from {{ ref('stg_sectional') }}
),

horse as (
    select * from {{ ref('stg_horse_info') }}
)

select
    result.race_id,
    result.race_date,
    result.race_no,
    result.venue,
    result.racing_season,
    race.race_name,
    race.class,
    race.distance_m,
    race.marks,
    race.going,
    race.course,
    result.horse_id,
    result.horse_name,
    result.horse_source_ref,
    result.horse_no,
    result.finish_position_raw,
    result.finish_position,
    result.is_dead_heat,
    result.status,
    result.is_withdrawn,
    result.is_winner,
    result.is_placed,
    result.jockey_id,
    result.jockey_name,
    result.trainer_id,
    result.trainer_name,
    result.actual_weight,
    result.horse_weight,
    result.draw,
    result.lbw,
    result.running_position_raw,
    result.finish_time_raw,
    result.finish_time_seconds,
    result.win_odds_raw,
    result.win_odds,
    sectional.section_1_sec,
    sectional.section_2_sec,
    sectional.section_3_sec,
    sectional.section_4_sec,
    sectional.section_5_sec,
    sectional.section_6_sec,
    horse.origin_country,
    horse.age as horse_age,
    horse.colour,
    horse.gender,
    horse.import_type,
    horse.owner,
    horse.sire,
    horse.dam,
    horse.dams_sire,
    horse.rating_current,
    horse.rating_season_start
from result
inner join race
    on race.race_id = result.race_id
left join sectional
    on sectional.race_id = result.race_id
    and sectional.horse_id = result.horse_id
left join horse
    on horse.horse_id = result.horse_id
