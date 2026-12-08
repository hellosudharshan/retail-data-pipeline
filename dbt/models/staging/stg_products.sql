select
    product_id,
    product_name,
    category,
    unit_price
from {{ source('raw', 'products') }}
where _ingested_date = (select max(_ingested_date) from {{ source('raw', 'products') }})
