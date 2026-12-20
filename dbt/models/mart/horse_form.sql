{{
    config(
        materialized='incremental', unique_key=['horse_id','as_of_race_date'], incremental_strategy='merge', on_schema_change='append_new_columns',
        description="Horse recent form, per horse per race date. STRICTLY AS-OF — only runs before as_of_race_date count, never that day or later. last_5_positions lists the finish positions of the horse's last 5 completed runs, MOST RECENT FIRST (e.g. '1-3-2' means the most recent run was a win, then 3rd, then 2nd). Withdrawn runs are not runs and are excluded. days_since_last_run is NULL on a horse's first recorded run. Window-function implementation (no lateral/correlated subqueries): cumulative per-horse run arrays, lagged one race day, so same-day runs never count towards that day's form."
    )
}}

with runs as (
    select
        race_date,
        race_no,
        horse_id,
        horse_name,
        finish_position,
        is_winner,
        is_placed
    from {{ ref('stg_race_result') }}
    where status = 'completed'
        and finish_position is not null
    {% if is_incremental() %}
        and horse_id in (
            select distinct horse_id from {{ ref('stg_race_result') }}
            where race_date >= (select max(as_of_race_date) - interval '7 days' from {{ this }})
        )
    {% endif %}
),

-- Cumulative history per horse, in run order. One row per run; the arrays
-- on a run's row contain that run and every earlier run.
cumulative as (
    select
        race_date,
        race_no,
        horse_id,
        array_agg(finish_position) over w as cum_positions,
        array_agg(case when is_winner then 1 else 0 end) over w as cum_wins,
        array_agg(case when is_placed then 1 else 0 end) over w as cum_places,
        array_agg(race_date) over w as cum_dates
    from runs
    window w as (
        partition by horse_id
        order by race_date, race_no
        rows between unbounded preceding and current row
    )
),

-- Collapse to one row per horse per race date: the cumulative state after
-- that day's last run. lag() then gives the state strictly BEFORE the day,
-- which is exactly the old model's race_date < as_of_race_date semantics,
-- including the (rare) case of a horse running twice on one day.
day_state as (
    select distinct on (horse_id, race_date)
        horse_id,
        race_date as as_of_race_date,
        cum_positions,
        cum_wins,
        cum_places,
        cum_dates
    from cumulative
    order by horse_id, race_date, race_no desc
),

prev_state as (
    select
        horse_id,
        as_of_race_date,
        lag(cum_positions) over w as prev_positions,
        lag(cum_wins) over w as prev_wins,
        lag(cum_places) over w as prev_places,
        lag(cum_dates) over w as prev_dates
    from day_state
    window w as (partition by horse_id order by as_of_race_date)
),

form as (
    select
        horse_id,
        as_of_race_date,
        coalesce(cardinality(prev_positions), 0) as prev_runs,
        prev_positions,
        prev_wins,
        prev_places,
        case
            when prev_dates is null then null
            else prev_dates[cardinality(prev_dates)]
        end as last_run_date
    from prev_state
),

-- Preserve the original grain exactly: one row per distinct
-- (race_date, horse_id, horse_name) among completed runs.
horse_days as (
    select distinct
        race_date as as_of_race_date,
        horse_id,
        horse_name
    from runs
)

select
    d.horse_id,
    d.horse_name,
    d.as_of_race_date,
    least(f.prev_runs, 5)::bigint as runs_5,
    (
        coalesce(f.prev_wins[f.prev_runs], 0)
        + coalesce(f.prev_wins[f.prev_runs - 1], 0)
        + coalesce(f.prev_wins[f.prev_runs - 2], 0)
        + coalesce(f.prev_wins[f.prev_runs - 3], 0)
        + coalesce(f.prev_wins[f.prev_runs - 4], 0)
    )::bigint as wins_5,
    (
        coalesce(f.prev_places[f.prev_runs], 0)
        + coalesce(f.prev_places[f.prev_runs - 1], 0)
        + coalesce(f.prev_places[f.prev_runs - 2], 0)
        + coalesce(f.prev_places[f.prev_runs - 3], 0)
        + coalesce(f.prev_places[f.prev_runs - 4], 0)
    )::bigint as places_5,
    case
        when f.prev_runs = 0 then null
        else concat_ws(
            '-',
            f.prev_positions[f.prev_runs],
            f.prev_positions[f.prev_runs - 1],
            f.prev_positions[f.prev_runs - 2],
            f.prev_positions[f.prev_runs - 3],
            f.prev_positions[f.prev_runs - 4]
        )
    end as last_5_positions,
    f.last_run_date,
    case
        when f.last_run_date is null then null
        else (d.as_of_race_date - f.last_run_date)
    end as days_since_last_run
from horse_days as d
inner join form as f
    on f.horse_id = d.horse_id
    and f.as_of_race_date = d.as_of_race_date
{% if is_incremental() %}
where d.as_of_race_date >= (select max(as_of_race_date) - interval '7 days' from {{ this }})
{% endif %}
