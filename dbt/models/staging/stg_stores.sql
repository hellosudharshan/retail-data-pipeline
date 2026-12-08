-- Reference data is a full copy every day: keep the latest day's copy.
with source as (
    select * from {{ source('raw', 'stores') }}
)

select
    source.store_id,
    source.store_name,
    source.city,
    source.state,
    source.latitude,
    source.longitude
from source
where source._ingested_date = (select max(latest._ingested_date) from source as latest)
