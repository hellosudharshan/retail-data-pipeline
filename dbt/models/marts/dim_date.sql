-- A row per calendar day, generated in SQL (no seed file needed).
with days as (
    select cast(day as date) as calendar_date
    from range(date '2025-01-01', date '2028-01-01', interval 1 day) as t (day)
)

select
    calendar_date as date_key,
    calendar_date,
    year(calendar_date) as year_number,
    month(calendar_date) as month_number,
    monthname(calendar_date) as month_name,
    day(calendar_date) as day_of_month,
    dayname(calendar_date) as day_name,
    isodow(calendar_date) >= 6 as is_weekend
from days
