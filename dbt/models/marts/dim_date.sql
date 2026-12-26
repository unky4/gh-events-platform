-- One row per calendar day, 2015 → 2027.
select
    d as date_day,
    year(d) as year,
    month(d) as month,
    trunc(d, 'MM') as month_start,
    dayofweek(d) as day_of_week,   -- 1 = Sunday … 7 = Saturday
    dayofweek(d) in (1, 7) as is_weekend
from (select explode(sequence(date'2015-01-01', date'2027-12-31', interval 1 day)) as d)
