{{
    config(
        materialized='incremental', unique_key=['jockey_id','jockey_name','as_of_race_date'], incremental_strategy='merge', on_schema_change='append_new_columns',
        description="Top Metabase view: jockey form over the previous 30 days, per jockey per race date. STRICTLY AS-OF — the window is [as_of_race_date - 30 days, as_of_race_date), so the current race day and all future races are excluded. A jockey's form on a date must never include that day's results, otherwise any ML model trained on it leaks. Rides count completed runs only (withdrawn horses never rode). win_rate / place_rate are NULL where the jockey had no ride in the previous 30 days (e.g. first ride of the season)."
    )
}}

with rides as (
    select
        race_id,
        race_date,
        jockey_id,
        jockey_name,
        is_winner,
        is_placed
    from {{ ref('stg_race_result') }}
    where status = 'completed'
        and jockey_id is not null
    {% if is_incremental() %}
        and race_date >= (select max(as_of_race_date) - interval '37 days' from {{ this }})
    {% endif %}
),

jockey_days as (
    select distinct
        race_date as as_of_race_date,
        jockey_id,
        jockey_name
    from rides
)

select
    d.jockey_id,
    d.jockey_name,
    d.as_of_race_date,
    count(r.race_id) as rides_30d,
    coalesce(sum(case when r.is_winner then 1 else 0 end), 0) as wins_30d,
    coalesce(sum(case when r.is_placed then 1 else 0 end), 0) as places_30d,
    case
        when count(r.race_id) = 0 then null
        else sum(case when r.is_winner then 1 else 0 end)::numeric / count(r.race_id)
    end as win_rate_30d,
    case
        when count(r.race_id) = 0 then null
        else sum(case when r.is_placed then 1 else 0 end)::numeric / count(r.race_id)
    end as place_rate_30d
from jockey_days as d
left join rides as r
    on r.jockey_id = d.jockey_id
    and r.race_date < d.as_of_race_date
    and r.race_date >= d.as_of_race_date - interval '30 days'
{% if is_incremental() %}
where d.as_of_race_date >= (select max(as_of_race_date) - interval '7 days' from {{ this }})
{% endif %}
group by d.jockey_id, d.jockey_name, d.as_of_race_date
