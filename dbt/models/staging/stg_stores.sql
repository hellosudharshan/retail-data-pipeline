select
    store_id,
    store_name,
    city,
    state,
    latitude,
    longitude
from {{ source('raw', 'stores') }}
where _ingested_date = (select max(_ingested_date) from {{ source('raw', 'stores') }})
