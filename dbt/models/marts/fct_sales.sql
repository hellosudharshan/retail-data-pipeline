-- One row per valid order line.
-- Incremental: each run only processes raw rows loaded since the last run
-- (_loaded_at is the watermark). delete+insert on order_line_id makes reruns and
-- backfills idempotent: a reloaded line replaces its old version instead of duplicating.
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='order_line_id'
    )
}}

with lines as (
    select * from {{ ref('int_order_lines_checked') }}
    where
        reject_reason is null
        {% if is_incremental() %}
            and _loaded_at > (select max(fct._loaded_at) from {{ this }} as fct)
        {% endif %}
)

select
    lines.order_line_id,
    lines.order_id,
    lines.order_date as date_key,
    lines.order_ts,
    coalesce(customer.customer_sk, '-1') as customer_sk,
    lines.product_id,
    lines.store_id,
    lines.quantity,
    lines.unit_price,
    lines.revenue,
    lines.is_late_arriving,
    lines._ingested_date,
    lines._loaded_at
from lines
-- point-in-time join: the customer version that was valid when the order was placed
left join {{ ref('dim_customer') }} as customer
    on
        lines.customer_id = customer.customer_id
        and lines.order_ts >= customer.valid_from
        and lines.order_ts < customer.valid_to
