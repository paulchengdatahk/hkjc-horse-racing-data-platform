{{
    config(
        materialized='incremental', unique_key=['race_id','horse_id'], incremental_strategy='merge', on_schema_change='append_new_columns',
        description='One row per horse per race — the analysis fact table. Built on staging.cleaned_race_data (result + race + sectional + horse_info), so sectional and horse_info gaps never drop a result row. Cancelled races have no result rows and therefore no fact rows; withdrawn horses are kept with finish_position NULL.'
    )
}}

select
    race_id,
    race_date,
    race_no,
    venue,
    racing_season,
    race_name,
    class,
    distance_m,
    marks,
    going,
    course,
    horse_id,
    horse_name,
    horse_no,
    finish_position_raw,
    finish_position,
    is_dead_heat,
    status,
    is_withdrawn,
    is_winner,
    is_placed,
    jockey_id,
    jockey_name,
    trainer_id,
    trainer_name,
    actual_weight,
    horse_weight,
    draw,
    lbw,
    running_position_raw,
    finish_time_raw,
    finish_time_seconds,
    win_odds_raw,
    win_odds,
    section_1_sec,
    section_2_sec,
    section_3_sec,
    section_4_sec,
    section_5_sec,
    section_6_sec,
    origin_country,
    horse_age,
    colour,
    gender,
    import_type,
    owner,
    sire,
    dam,
    dams_sire,
    rating_current,
    rating_season_start
from {{ ref('stg_cleaned_race_data') }}
{% if is_incremental() %}
where race_date >= (select max(race_date) - interval '7 days' from {{ this }})
{% endif %}
