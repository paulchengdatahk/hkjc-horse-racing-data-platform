-- Singular test: trainer_form season-to-date counts must match a direct
-- recount from fact_race_result. Regression guard for the 2026-12-30 bug
-- where the incremental source window was 37 days, silently truncating
-- season counts on every daily rerun while all schema tests stayed green
-- (prod latest-date runners_season sum 1366 vs fact recount 3968).
-- Windowed to the last 30 days of as_of dates (the rows incremental
-- rewrites, plus margin), same pattern as horse_form_last5 test.
with recent_form as (
    select trainer_id, as_of_race_date, racing_season,
           sum(runners_season) as runners_season,
           sum(wins_season) as wins_season
    from {{ ref('trainer_form') }}
    where as_of_race_date >= (select max(as_of_race_date) - interval '30 days'
                              from {{ ref('trainer_form') }})
    group by trainer_id, as_of_race_date, racing_season
),
recount as (
    select f.trainer_id, f.as_of_race_date,
           count(r.race_id) as runners_season,
           coalesce(sum(case when r.is_winner then 1 else 0 end), 0) as wins_season
    from recent_form f
    left join {{ ref('fact_race_result') }} r
      on r.trainer_id = f.trainer_id
     and r.racing_season = f.racing_season
     and r.status = 'completed'
     and r.race_date < f.as_of_race_date
    group by f.trainer_id, f.as_of_race_date
)
select f.trainer_id, f.as_of_race_date,
       f.runners_season as form_runners, r.runners_season as fact_runners,
       f.wins_season as form_wins, r.wins_season as fact_wins
from recent_form f
join recount r using (trainer_id, as_of_race_date)
where f.runners_season <> r.runners_season
   or f.wins_season <> r.wins_season
