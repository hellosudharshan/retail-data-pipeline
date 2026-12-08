-- Business rules for an order line. A line that breaks a rule gets a reject_reason;
-- valid lines go to fct_sales, rejected ones to quarantine_order_lines
-- (like a reject table in Informatica).
select
    o.order_line_id,
    o.order_id,
    o.order_ts,
    o.order_date,
    o.customer_id,
    o.store_id,
    o.product_id,
    o.quantity,
    o.unit_price,
    o.is_late_arriving,
    o._ingested_date,
    o._loaded_at,
    o.quantity * o.unit_price as revenue,
    case
        when o.store_id is null then 'missing_store_id'
        when o.quantity is null then 'missing_quantity'
        when o.quantity <= 0 then 'non_positive_quantity'
        when p.product_id is null then 'unknown_product'
    end as reject_reason
from {{ ref('stg_orders') }} as o
left join {{ ref('stg_products') }} as p
    on o.product_id = p.product_id
