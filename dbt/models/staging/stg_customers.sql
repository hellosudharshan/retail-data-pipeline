-- Latest known version of each customer. The snapshot turns changes into history.
with source as (
    select * from {{ source('raw', 'customers') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by customer_id
            order by updated_at desc, _ingested_date desc
        ) as row_num
    from source
)

select
    customer_id,
    first_name,
    last_name,
    email,
    address,
    city,
    updated_at
from ranked
where row_num = 1
