{{
    config(
        materialized='view',
        description='One row per horse. Retired horses have NULL trainer/age/season-start rating — that is correct for a retired horse (page shows 最後評分 instead of 現時評分), not missing data. Visitor horses (e.g. K908) have NULL trainer/rating too.'
    )
}}

select
    horse_id,
    horse_name,
    origin_country,
    cast(age as integer) as age,
    colour,
    gender,
    import_type,
    owner,
    trainer_name,
    cast(rating_current as integer) as rating_current,
    cast(rating_season_start as integer) as rating_season_start,
    sire,
    dam,
    dams_sire,
    import_date
from {{ source('raw', 'horse_info') }}
