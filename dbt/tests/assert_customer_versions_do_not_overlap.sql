-- SCD2 sanity check: a customer's versions must not overlap in time.
select a.customer_id
from {{ ref('dim_customer') }} as a
inner join {{ ref('dim_customer') }} as b
    on
        a.customer_id = b.customer_id
        and a.customer_sk != b.customer_sk
        and a.valid_from < b.valid_to
        and a.valid_to > b.valid_from
