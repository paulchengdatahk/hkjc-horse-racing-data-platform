{{
    config(
        materialized='table',
        description="Win odds calibration from 2024-09-01, the period with complete dividend and odds coverage. Actual win rate per odds bin versus implied probability 1/odds."
    )
}}
with binned as (
    select *,
      case
        when win_odds < 2 then '1-2' when win_odds < 3 then '2-3'
        when win_odds < 5 then '3-5' when win_odds < 10 then '5-10'
        when win_odds < 20 then '10-20' when win_odds < 50 then '20-50'
        else '50+' end as odds_bin,
      case
        when win_odds < 2 then 1 when win_odds < 3 then 2
        when win_odds < 5 then 3 when win_odds < 10 then 4
        when win_odds < 20 then 5 when win_odds < 50 then 6
        else 7 end as bin_order
    from {{ ref('fact_race_result') }}
    where status='completed' and win_odds is not null and win_odds > 0
      and race_date >= date '2024-09-01'
)
select
    odds_bin, bin_order,
    count(*) as runners,
    sum(case when is_winner then 1 else 0 end) as wins,
    sum(case when is_winner then 1 else 0 end)::numeric/count(*) as actual_win_rate,
    avg(1.0/win_odds) as implied_probability,
    sum(case when is_winner then 1 else 0 end)::numeric/count(*) - avg(1.0/win_odds) as calibration_gap
from binned
group by odds_bin, bin_order
