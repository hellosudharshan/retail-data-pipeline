-- One row per city and day (the latest load wins if a day was reloaded).
with ranked as (
    select
        *,
        row_number() over (
            partition by city, weather_date
            order by _loaded_at desc
        ) as row_num
    from {{ source('raw', 'weather') }}
)

select
    weather_date,
    city,
    temperature_max_c,
    temperature_min_c,
    precipitation_mm,
    source as weather_source
from ranked
where row_num = 1
