select
    store_id,
    store_name,
    city,
    state,
    latitude,
    longitude
from {{ ref('stg_stores') }}
