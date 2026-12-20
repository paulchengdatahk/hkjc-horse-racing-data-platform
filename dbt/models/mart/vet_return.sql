{{
    config(
        materialized='table',
        description="First start after a veterinary incident, two indicators kept separate: race-day vet records (forward-only, clean definition) and official vet database snapshots (larger sample, survivorship bias, current horses only). Regulatory rows excluded. Control is completed runners in the same period with no incident record in the same source."
    )
}}
with fact as (
    select * from {{ ref('fact_race_result') }} where status='completed'
),
incidents as (
    select 'race_day_record' as source, horse_id, incident_date, incident_category
    from {{ ref('stg_vet_record') }} where incident_category <> 'regulatory'
    union all
    select 'vet_database' as source, horse_id, incident_date, incident_category
    from {{ ref('stg_vet_database') }}
    where incident_category <> 'regulatory' and is_latest_snapshot
),
first_return as (
    select i.source, i.horse_id, i.incident_date, i.incident_category,
           f.race_date as return_date, f.finish_position, f.is_winner, f.is_placed,
           row_number() over (partition by i.source, i.horse_id, i.incident_date order by f.race_date) as rn
    from incidents i
    join fact f on f.horse_id = i.horse_id and f.race_date > i.incident_date
),
returns as (select * from first_return where rn = 1)
select
    source, incident_category,
    count(*) as return_starts,
    sum(case when is_winner then 1 else 0 end) as wins,
    sum(case when is_placed then 1 else 0 end) as places,
    sum(case when is_winner then 1 else 0 end)::numeric/count(*) as win_rate,
    sum(case when is_placed then 1 else 0 end)::numeric/count(*) as place_rate,
    avg(finish_position) as avg_finish_position
from returns
group by source, incident_category
