{{
    config(
        materialized='view',
        description='Veterinary records （傷患紀錄） as published before each captured meeting. One row per incident per racecard appearance. Category classified by keyword rules; regulatory rows (disappointing performance, age) kept separate from true injury. incident_date < race_date enforced in raw DDL.'
    )
}}

select
    race_date::date as race_date,
    venue,
    race_no::integer as race_no,
    race_date::date::text || '-' || venue || '-' || race_no::text as race_id,
    horse_no::integer as horse_no,
    horse_name,
    horse_id,
    incident_date::date as incident_date,
    detail,
    passed_date::date as passed_date,
    is_reserve::boolean as is_reserve,
    is_bold_since_last_run::boolean as is_bold_since_last_run,
    (race_date::date - incident_date::date) as days_since_incident,
    case
        when passed_date is null then null
        else (race_date::date - passed_date::date)
    end as days_since_passed,
    (passed_date is not null) as has_passed,
    case
        when detail like '%不良於行%' then 'lameness'
        when detail like '%流血%' or detail like '%血液%'
             or detail like '%痰液%' then 'bleeding'
        when detail like '%心律%' then 'heart'
        when detail like '%手術%' then 'surgery'
        when detail like '%發燒%' then 'fever'
        when detail like '%煩躁不安%' or detail like '%試閘%' then 'barrier_behaviour'
        when detail like '%表現令人失望%' or detail like '%表現難以接受%'
             or detail like '%表現及走勢%' or detail like '%年屆八歲%'
             or detail like '%並無出賽%' then 'regulatory'
        when detail like '%受傷%' or detail like '%傷口%' then 'injury'
        else 'other'
    end as incident_category
from {{ source('raw', 'vet_record') }}
