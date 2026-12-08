-- One row per order line. Exact duplicate rows from the source are removed here.
with source as (
    select * from {{ source('raw', 'orders') }}
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by order_line_id
            order by _loaded_at desc
        ) as row_num
    from source
)

select
    order_line_id,
    order_id,
    order_ts,
    cast(order_ts as date) as order_date,
    customer_id,
    store_id,
    product_id,
    quantity,
    unit_price,
    _ingested_date,
    _loaded_at,
    cast(order_ts as date) < _ingested_date as is_late_arriving
from deduplicated
where row_num = 1
