{{
    config(
        materialized='incremental', unique_key='race_id', incremental_strategy='merge', on_schema_change='append_new_columns',
        description='One row per race for the Metabase daily overview. Cancelled races are kept with runners=0 and NULL winner/time (dividend_rows still counts the refund rows HKJC published for that race). On a dead-heat win the winner shown is the dead-heat winner with the smallest horse number.'
    )
}}

with winners as (
    select distinct on (race_id)
        race_id,
        horse_id as winner_horse_id,
        horse_name as winner_horse_name,
        jockey_id as winner_jockey_id,
        jockey_name as winner_jockey_name,
        trainer_id as winner_trainer_id,
        trainer_name as winner_trainer_name,
        finish_time_seconds as winning_time_seconds,
        win_odds as winner_win_odds
    from {{ ref('stg_race_result') }}
    where is_winner
{% if is_incremental() %}
and race_date >= (select max(race_date) - interval '7 days' from {{ this }})
{% endif %}
    order by race_id, horse_no
),

dividends as (
    select
        race_id,
        count(*) as dividend_rows
    from {{ ref('stg_dividend') }}
{% if is_incremental() %}
where race_date >= (select max(race_date) - interval '7 days' from {{ this }})
{% endif %}
    group by race_id
)

select
    r.race_id,
    r.race_date,
    r.race_no,
    r.venue,
    r.race_name,
    r.class,
    r.distance_m,
    r.going,
    r.course,
    r.status,
    r.racing_season,
    r.runners,
    w.winner_horse_id,
    w.winner_horse_name,
    w.winner_jockey_id,
    w.winner_jockey_name,
    w.winner_trainer_id,
    w.winner_trainer_name,
    w.winning_time_seconds,
    w.winner_win_odds,
    coalesce(d.dividend_rows, 0) as dividend_rows
from {{ ref('dim_race') }} as r
left join winners as w
    on w.race_id = r.race_id
left join dividends as d
    on d.race_id = r.race_id
{% if is_incremental() %}
where r.race_date >= (select max(race_date) - interval '7 days' from {{ this }})
{% endif %}
