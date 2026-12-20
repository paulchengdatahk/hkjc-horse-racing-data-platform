{{
    config(
        materialized='view',
        description='One row per race/pool/winning-combination. dividend_raw is kept VERBATIM — HKJC formats that are not plain numbers (per-$1 quotes, refunds, F legs, 任何組合) are legitimate and must never be coerced or dropped. dividend_numeric is populated only where the value is a plain number.'
    )
}}

select
    race_id,
    race_date,
    cast(race_no as integer) as race_no,
    pool,
    winning_combination,
    -- Verbatim, exactly as HKJC published it. Examples:
    --   '625.00'                plain number
    --   '349,150.00/$1.0'       per-$1 quote (四重彩)
    --   '退款'                  refunded (cancelled race single-race pools)
    dividend_raw,
    -- Numeric value where the raw string is a plain number (commas stripped).
    -- NULL for '退款' and for per-unit quotes — those go in dividend_value below.
    case
        when replace(dividend_raw, ',', '') ~ '^[0-9]+(\.[0-9]+)?$'
            then cast(replace(dividend_raw, ',', '') as numeric)
        else null
    end as dividend_numeric,
    -- Numeric part before '/' for per-unit quotes ('349,150.00/$1.0' -> 349150.00).
    -- For plain numbers this equals dividend_numeric; for '退款' it is NULL.
    case
        when split_part(replace(dividend_raw, ',', ''), '/', 1) ~ '^[0-9]+(\.[0-9]+)?$'
            then cast(split_part(replace(dividend_raw, ',', ''), '/', 1) as numeric)
        else null
    end as dividend_value,
    -- Unit after '/' for per-unit quotes ('$1.0'), NULL otherwise.
    nullif(split_part(dividend_raw, '/', 2), '') as dividend_unit,
    (dividend_raw = '退款') as is_refund,
    (dividend_raw like '%/%') as is_per_unit_quote,
    -- A leg of a cross-race pool referencing a cancelled/void race.
    (winning_combination like '%F%') as has_void_leg
from {{ source('raw', 'dividend') }}
