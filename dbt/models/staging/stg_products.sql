-- Reference data is a full copy every day: keep the latest day's copy.
with source as (
    select * from {{ source('raw', 'products') }}
)

select
    source.product_id,
    source.product_name,
    source.category,
    source.unit_price
from source
where source._ingested_date = (select max(latest._ingested_date) from source as latest)
