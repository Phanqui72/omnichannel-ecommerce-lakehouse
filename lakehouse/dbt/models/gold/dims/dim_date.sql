{#
  dim_date — 1 dòng / ngày, 01/01/2024 → 31/12/2027 (năm 2027 để chứa ngày dự báo / dự phóng tồn kho; has_data = false).
  month_close_date: tháng M chốt số vào ngày 15 tháng M+1 (quy ước hai loại doanh thu).
  is_double_day: ngày đôi (9/9, 10/10, 11/11, 12/12...) — ngày sale lớn trên sàn.
#}
with as_of as (
    select max(data_as_of) as data_as_of from {{ ref('int_order_lines_enriched') }}
),
days as (
    select d as date_day
    from unnest(sequence(date '2024-01-01', date '2027-12-31', interval '1' day)) as t(d)
)
select
    d.date_day,
    year(d.date_day)                                                    as year,
    quarter(d.date_day)                                                 as quarter,
    month(d.date_day)                                                   as month,
    day(d.date_day)                                                     as day_of_month,
    date_trunc('month', d.date_day)                                     as month_start,
    date_trunc('week', d.date_day)                                      as week_start,
    day_of_week(d.date_day)                                             as day_of_week,      -- 1 = thứ Hai
    case day_of_week(d.date_day)
        when 1 then 'Thứ Hai' when 2 then 'Thứ Ba' when 3 then 'Thứ Tư' when 4 then 'Thứ Năm'
        when 5 then 'Thứ Sáu' when 6 then 'Thứ Bảy' else 'Chủ nhật' end as day_name,
    day_of_week(d.date_day) in (6, 7)                                   as is_weekend,
    month(d.date_day) = day(d.date_day)                                 as is_double_day,
    date_add('day', 14, date_add('month', 1, date_trunc('month', d.date_day)))   as month_close_date,
    a.data_as_of >= date_add('day', 14, date_add('month', 1, date_trunc('month', d.date_day))) as is_month_closed,
    d.date_day <= a.data_as_of                                          as has_data
from days d
cross join as_of a
