-- SCD Type 2 customer dimension built from the snapshot.
-- The first version of each customer is made valid from 1900-01-01, so orders placed
-- before we first saw the customer still find a row. Plus one "unknown" row for guest
-- checkouts.
with versions as (
    select
        dbt_scd_id as customer_sk,
        customer_id,
        first_name,
        last_name,
        email,
        address,
        city,
        dbt_valid_from,
        dbt_valid_to,
        row_number() over (partition by customer_id order by dbt_valid_from) as version_number
    from {{ ref('customers_snapshot') }}
)

select
    customer_sk,
    customer_id,
    first_name,
    last_name,
    email,
    address,
    city,
    version_number,
    case when version_number = 1 then timestamp '1900-01-01' else dbt_valid_from end
        as valid_from,
    coalesce(dbt_valid_to, timestamp '9999-12-31') as valid_to,
    dbt_valid_to is null as is_current
from versions

union all

select
    '-1' as customer_sk,
    'UNKNOWN' as customer_id,
    'Unknown' as first_name,
    'Customer' as last_name,
    null as email,
    null as address,
    null as city,
    1 as version_number,
    timestamp '1900-01-01' as valid_from,
    timestamp '9999-12-31' as valid_to,
    true as is_current
