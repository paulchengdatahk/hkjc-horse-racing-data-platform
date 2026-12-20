{{
    config(
        materialized='view',
        description='Veterinary Records Database （傷患紀錄資料庫） nightly snapshots: current horses only, SURVIVORSHIP BIAS — separate from stg_vet_record, never merge. Latest snapshot per incident is_current_snapshot; category rules mirror stg_vet_record.'
    )
}}

with src as (
    select * from {{ source('raw', 'vet_database') }}
),

ranked as (
    select
        *,
        max(snapshot_date) over () as latest_snapshot_date
    from src
)

select
    snapshot_date::date as snapshot_date,
    horse_id,
    horse_name,
    incident_date::date as incident_date,
    detail,
    detail_hash,
    passed_date::date as passed_date,
    (passed_date is not null) as has_passed,
    (snapshot_date = latest_snapshot_date) as is_latest_snapshot,
    (snapshot_date::date - incident_date::date) as days_since_incident_at_snapshot,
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
from ranked
