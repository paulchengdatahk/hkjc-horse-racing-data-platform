{{
    config(
        materialized='incremental', unique_key=['trainer_id','as_of_race_date'], incremental_strategy='merge', on_schema_change='append_new_columns',
        description="Trainer form per trainer per race date. STRICTLY AS-OF: season-to-date window is [season_start, as_of_race_date), current day excluded. Season start is 1 September of the racing season. Completed runs only."
    )
}}
with runs as (
    select race_id, race_date, racing_season, trainer_id, trainer_name, is_winner, is_placed
    from {{ ref('fact_race_result') }}
    where status = 'completed' and trainer_id is not null
    {% if is_incremental() %}
        -- Season-to-date needs source back to season start (1 Sep):
        -- 372d lookback, NOT 37d (37d silently truncated season counts
        -- on every daily rerun; found 2026-12-30, prod sum 1366 vs 3968).
        and {{ incremental_source_filter('race_date', 372, 365) }}
    {% endif %}
),
trainer_days as (
    select distinct race_date as as_of_race_date, racing_season, trainer_id, trainer_name from runs
)
select
    d.trainer_id, max(d.trainer_name) as trainer_name, d.as_of_race_date, d.racing_season,
    count(r.race_id) as runners_season,
    coalesce(sum(case when r.is_winner then 1 else 0 end),0) as wins_season,
    coalesce(sum(case when r.is_placed then 1 else 0 end),0) as places_season,
    case when count(r.race_id)=0 then null else sum(case when r.is_winner then 1 else 0 end)::numeric/count(r.race_id) end as win_rate_season,
    case when count(r.race_id)=0 then null else sum(case when r.is_placed then 1 else 0 end)::numeric/count(r.race_id) end as place_rate_season,
    coalesce(sum(case when r.race_date >= d.as_of_race_date - interval '30 days' and r.is_winner then 1 else 0 end),0) as wins_30d,
    coalesce(sum(case when r.race_date >= d.as_of_race_date - interval '30 days' then 1 else 0 end),0) as runners_30d
from trainer_days d
left join runs r
  on r.trainer_id = d.trainer_id
 and r.racing_season = d.racing_season
 and r.race_date < d.as_of_race_date
{% if is_incremental() %}
where {{ incremental_date_filter('d.as_of_race_date', max_column='as_of_race_date') }}
{% endif %}
group by d.trainer_id, d.as_of_race_date, d.racing_season
