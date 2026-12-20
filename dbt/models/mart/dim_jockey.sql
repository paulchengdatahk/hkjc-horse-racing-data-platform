{{
    config(
        materialized='table',
        description='One row per jockey, keyed by the stable HKJC jockey code (e.g. AVB), never by Chinese name. jockey_name is the name on the jockeys most recent ride. Rows with a NULL jockey_id (withdrawn horses with no declared jockey) are excluded.'
    )
}}

select distinct on (jockey_id)
    jockey_id,
    coalesce(nullif(trim(jockey_name), ''), jockey_id) as jockey_name,
    min(race_date) over (partition by jockey_id) as first_seen_date,
    max(race_date) over (partition by jockey_id) as last_seen_date,
    count(*) over (partition by jockey_id) as total_rides
from {{ ref('stg_race_result') }}
where jockey_id is not null
order by jockey_id, (jockey_name is null), race_date desc
