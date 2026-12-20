{{
    config(
        materialized='table',
        description='One row per horse. Driven by horses seen in race results (1,590 horses) — raw.horse_info only holds 20 crawled horses so far, so horse_info is a LEFT join: pedigree/ratings are NULL where the horse has not been crawled yet, which is missing data, not a reason to drop the horse. first_seen_date / last_seen_date / total_runs come from actual race results.'
    )
}}

with runs as (
    select
        horse_id,
        min(horse_name) as horse_name,
        min(race_date) as first_seen_date,
        max(race_date) as last_seen_date,
        count(*) as total_runs
    from {{ ref('stg_race_result') }}
    group by horse_id
)

select
    r.horse_id,
    coalesce(h.horse_name, r.horse_name) as horse_name,
    h.origin_country,
    h.age,
    h.colour,
    h.gender,
    h.import_type,
    h.owner,
    h.trainer_name,
    h.rating_current,
    h.rating_season_start,
    h.sire,
    h.dam,
    h.dams_sire,
    h.import_date,
    r.first_seen_date,
    r.last_seen_date,
    r.total_runs
from runs as r
left join {{ ref('stg_horse_info') }} as h
    on h.horse_id = r.horse_id
