{{
    config(
        materialized='incremental', unique_key='race_id', incremental_strategy='merge', on_schema_change='append_new_columns',
        description='One row per race. Cancelled races are kept (status=cancelled, runners=0) so Metabase can show them as cancelled rather than missing.'
    )
}}

with runners as (
    select
        race_id,
        count(*) as runners
    from {{ ref('stg_race_result') }}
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
    r.marks,
    r.going,
    r.course,
    r.status,
    r.racing_season,
    coalesce(run.runners, 0) as runners
from {{ ref('stg_race') }} as r
left join runners as run
    on run.race_id = r.race_id
{% if is_incremental() %}
where r.race_date >= (select max(race_date) - interval '7 days' from {{ this }})
{% endif %}
