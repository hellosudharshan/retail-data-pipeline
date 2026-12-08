-- Daily revenue per city next to that day's weather (for the dashboard).
with daily_sales as (
    select
        sales.date_key,
        store.city,
        sum(sales.revenue) as revenue,
        count(distinct sales.order_id) as orders
    from {{ ref('fct_sales') }} as sales
    inner join {{ ref('dim_store') }} as store
        on sales.store_id = store.store_id
    group by 1, 2
)

select
    daily_sales.date_key,
    daily_sales.city,
    daily_sales.revenue,
    daily_sales.orders,
    weather.temperature_max_c,
    weather.precipitation_mm,
    weather.weather_source
from daily_sales
left join {{ ref('stg_weather') }} as weather
    on
        daily_sales.city = weather.city
        and daily_sales.date_key = weather.weather_date
