{{
    config(
        materialized='table',
        description='One row per trainer, keyed by the stable HKJC trainer code (e.g. CCW), never by Chinese name. trainer_name is the name on the trainers most recent race. Rows with a NULL trainer_id are excluded.'
    )
}}

select distinct on (trainer_id)
    trainer_id,
    trainer_name,
    min(race_date) over (partition by trainer_id) as first_seen_date,
    max(race_date) over (partition by trainer_id) as last_seen_date,
    count(*) over (partition by trainer_id) as total_runs
from {{ ref('stg_race_result') }}
where trainer_id is not null
order by trainer_id, race_date desc
