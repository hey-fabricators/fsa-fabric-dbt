-- Contiguous calendar: 1 Jan of the earliest rating year to 31 Dec of the latest.
-- Plain SQL (no recursive CTE / packages): 5 digit-sets cross joined = 100,000 candidate days.
with bounds as (
    select
        datefromparts(min(year(rating_date)), 1, 1)   as start_date,
        datefromparts(max(year(rating_date)), 12, 31) as end_date
    from {{ ref('establishment_rating') }}
),
digits as (
    select n from (values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) as d(n)
),
numbers as (
    select a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n as n
    from digits a cross join digits b cross join digits c cross join digits d cross join digits e
),
days as (
    select dateadd(day, numbers.n, bounds.start_date) as date_day, bounds.end_date
    from numbers cross join bounds
)
select
    date_day                          as date,
    year(date_day)                    as year,
    datepart(quarter, date_day)       as quarter,
    month(date_day)                   as month,
    cast(datename(month, date_day) as varchar(10))   as month_name,
    day(date_day)                     as day_of_month,
    cast(datename(weekday, date_day) as varchar(10)) as day_name,
    cast(format(date_day, 'yyyy-MM') as varchar(7)) as year_month
from days
where date_day <= end_date
