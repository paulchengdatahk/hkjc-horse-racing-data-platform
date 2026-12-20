-- Singular test: jockey 30-day win/place rates must be between 0 and 1.
-- NULL rates are allowed (a jockey with no ride in the previous 30 days).
-- Returns every row that violates the range.

select
    jockey_id,
    as_of_race_date,
    rides_30d,
    wins_30d,
    places_30d,
    win_rate_30d,
    place_rate_30d
from {{ ref('jockey_form_30d') }}
where (win_rate_30d is not null and (win_rate_30d < 0 or win_rate_30d > 1))
    or (place_rate_30d is not null and (place_rate_30d < 0 or place_rate_30d > 1))
    or wins_30d > rides_30d
    or places_30d > rides_30d
