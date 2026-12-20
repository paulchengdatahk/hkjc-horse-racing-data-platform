{{
    config(
        materialized='table',
        description="Draw bias by venue, distance and draw over the most recent three racing seasons in the data. Class is not split, samples would fragment. Cells with fewer than 30 runners are flagged unreliable."
    )
}}
with seasons as (
    select racing_season, dense_rank() over (order by racing_season desc) as rn
    from (select distinct racing_season from {{ ref('fact_race_result') }}) s
),
recent as (
    select f.* from {{ ref('fact_race_result') }} f
    join seasons s on s.racing_season = f.racing_season and s.rn <= 3
    where f.status='completed' and f.draw is not null
)
select
    venue, distance_m, draw,
    count(*) as runners,
    sum(case when is_winner then 1 else 0 end) as wins,
    sum(case when is_placed then 1 else 0 end) as places,
    sum(case when is_winner then 1 else 0 end)::numeric/count(*) as win_rate,
    sum(case when is_placed then 1 else 0 end)::numeric/count(*) as place_rate,
    (count(*) < 30) as is_unreliable
from recent
group by venue, distance_m, draw
