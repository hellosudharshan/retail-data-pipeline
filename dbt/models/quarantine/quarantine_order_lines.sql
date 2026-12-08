-- Rejected order lines, kept with the reason so they can be fixed and replayed.
select
    order_line_id,
    order_id,
    order_ts,
    customer_id,
    store_id,
    product_id,
    quantity,
    unit_price,
    reject_reason,
    _ingested_date,
    _loaded_at
from {{ ref('int_order_lines_checked') }}
where reject_reason is not null
