-- Singular test: fact_race_result must have exactly as many rows as
-- staging.stg_race_result. Returns one row (with the two counts) if they
-- differ, i.e. the test fails only when rows were lost or duplicated.
-- Cancelled races have no result rows in either model, so they do not
-- affect this count.

select
    (select count(*) from {{ ref('fact_race_result') }}) as fact_rows,
    (select count(*) from {{ ref('stg_race_result') }}) as staging_rows
where (select count(*) from {{ ref('fact_race_result') }})
    <> (select count(*) from {{ ref('stg_race_result') }})
