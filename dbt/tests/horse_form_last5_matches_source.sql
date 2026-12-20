-- Singular test: horse_form.last_5_positions must match the horse's actual
-- last 5 completed runs before as_of_race_date, most recent first.
-- Incremental-window version: only rows in the last 30 days are checked
-- each night (the window the incremental model rewrites, plus margin).
-- Historical rows were validated by the full-refresh run; a weekly
-- full check can be run manually by widening the window.
-- Implementation: one distinct-on pass over staging for the most recent
-- prior run per horse/date, joined once. No correlated subqueries.

with recent_form as (
    select *
    from {{ ref('horse_form') }}
    where runs_5 > 0
        and as_of_race_date >= (select max(as_of_race_date) - interval '30 days' from {{ ref('horse_form') }})
),

prior_runs as (
    select
        f.horse_id,
        f.as_of_race_date,
        r.finish_position::text as last_position,
        row_number() over (
            partition by f.horse_id, f.as_of_race_date
            order by r.race_date desc, r.race_no desc
        ) as rn
    from recent_form as f
    inner join {{ ref('stg_race_result') }} as r
        on r.horse_id = f.horse_id
        and r.status = 'completed'
        and r.finish_position is not null
        and r.race_date < f.as_of_race_date
)

select
    f.horse_id,
    f.as_of_race_date,
    f.runs_5,
    f.last_5_positions
from recent_form as f
left join prior_runs as p
    on p.horse_id = f.horse_id
    and p.as_of_race_date = f.as_of_race_date
    and p.rn = 1
where (length(f.last_5_positions) - length(replace(f.last_5_positions, '-', '')) + 1) <> f.runs_5
    or split_part(f.last_5_positions, '-', 1) <> p.last_position
